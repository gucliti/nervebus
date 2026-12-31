package testutil

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// RepoRoot returns the absolute path to the repository root.
func RepoRoot() string {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return filepath.Join("..", "..")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
}

var (
	bridgeBinOnce    sync.Once
	bridgeBinPath    string
	bridgeCleanupDir string
	bridgeBinErr     error
)

// CleanupTestArtifacts removes the cached test bridge binary directory created by
// BridgeBinary. Call it from a package TestMain after m.Run().
func CleanupTestArtifacts() {
	if bridgeCleanupDir != "" {
		_ = os.RemoveAll(bridgeCleanupDir)
		bridgeCleanupDir = ""
	}
}

// BridgeBinary builds cmd/bridge once per test binary into a process-lifetime
// temp dir (never a single test's TempDir) and returns the binary path.
func BridgeBinary(t *testing.T) string {
	t.Helper()
	bridgeBinOnce.Do(func() {
		dir, err := os.MkdirTemp("", "msgbus-test-bridge-*")
		if err != nil {
			bridgeBinErr = err
			return
		}
		bridgeCleanupDir = dir
		bin := filepath.Join(dir, "bus-bridge")
		cmd := exec.CommandContext(context.Background(), "go", "build", "-o", bin, "./cmd/bridge")
		cmd.Dir = RepoRoot()
		if out, err := cmd.CombinedOutput(); err != nil {
			bridgeBinErr = fmt.Errorf("build bridge: %w: %s", err, out)
			return
		}
		bridgeBinPath = bin
	})
	if bridgeBinErr != nil {
		t.Fatalf("%v", bridgeBinErr)
	}
	return bridgeBinPath
}

// WaitHealthy polls GET /healthz every 10ms until 200 OK or a 5s deadline.
func WaitHealthy(t *testing.T, bridgeURL string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, bridgeURL+"/healthz", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("bridge %s did not become healthy", bridgeURL)
}

// StartNATS launches an isolated local JetStream nats-server for testing, on a port the
// server picks itself (-p -1) and reports through its ports file, so no port is ever guessed
// and released. It waits until the server accepts client connections and registers cleanup.
func StartNATS(t *testing.T) string {
	t.Helper()
	natsBin := FindNATSServer(t)
	portsDir := filepath.Join(t.TempDir(), "ports")
	if err := os.Mkdir(portsDir, 0o700); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(context.Background(), natsBin, "-a", "127.0.0.1", "-p", "-1", "-js", "-sd", t.TempDir(), "--ports_file_dir", portsDir)
	cmd.SysProcAttr = ChildAttr()
	if err := cmd.Start(); err != nil {
		t.Fatalf("start nats-server: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	portsFile := filepath.Join(portsDir, fmt.Sprintf("%s_%d.ports", filepath.Base(natsBin), cmd.Process.Pid))
	natsURL := readNATSPorts(t, portsFile)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		nc, err := nats.Connect(natsURL, nats.Timeout(200*time.Millisecond))
		if err == nil {
			nc.Close()
			return natsURL
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("nats-server failed to become ready at %s", natsURL)
	return ""
}

// readNATSPorts waits for the server's ports file and returns its client URL. A file seen
// half-written fails to parse and is read again.
func readNATSPorts(t *testing.T, path string) string {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if raw, err := os.ReadFile(path); err == nil {
			var ports struct {
				NATS []string `json:"nats"`
			}
			if json.Unmarshal(raw, &ports) == nil && len(ports.NATS) > 0 {
				return ports.NATS[0]
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("nats-server wrote no ports file %s", path)
	return ""
}

// BridgeProc is a bus-bridge child process that bound its own port.
type BridgeProc struct {
	Addr string // host:port the bridge reported listening on
	cmd  *exec.Cmd
	done chan struct{}
}

// listenLogRE matches the bridge.listening record in both the text and the JSON log format.
var listenLogRE = regexp.MustCompile(`msg=bridge\.listening\s.*\baddr=(\S+)|"msg":"bridge\.listening".*"addr":"([^"]+)"`)

func listenAddr(m []string) string {
	if m[1] != "" {
		return m[1]
	}
	return m[2]
}

// StartBridge runs the test bridge binary with -addr 127.0.0.1:0 and reads the bound address
// from its startup log, so no port is predicted. Its log is copied to stderr. The process is
// killed and reaped, and the log copier ended, when the test finishes or Stop is called.
func StartBridge(t *testing.T, args ...string) *BridgeProc {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(context.Background(), BridgeBinary(t), append([]string{"-addr", "127.0.0.1:0"}, args...)...)
	cmd.SysProcAttr = ChildAttr()
	cmd.Stdout, cmd.Stderr = os.Stderr, w
	if err := cmd.Start(); err != nil {
		_ = r.Close()
		_ = w.Close()
		t.Fatalf("start bus-bridge: %v", err)
	}
	_ = w.Close() // the child holds the only write end now
	b := &BridgeProc{cmd: cmd, done: make(chan struct{})}
	found := make(chan string, 1)
	go func() {
		defer close(b.done)
		defer func() { _ = r.Close() }()
		sc := bufio.NewScanner(r)
		for sc.Scan() {
			line := sc.Text()
			fmt.Fprintln(os.Stderr, line)
			if m := listenLogRE.FindStringSubmatch(line); m != nil {
				select {
				case found <- listenAddr(m):
				default:
				}
			}
		}
	}()
	t.Cleanup(b.Stop)
	select {
	case b.Addr = <-found:
	case <-time.After(15 * time.Second):
		t.Fatal("bus-bridge did not report its listen address")
	}
	WaitHealthy(t, "http://"+b.Addr)
	return b
}

// Stop kills the bridge, reaps it and waits for its log copier. It is safe to call twice.
func (b *BridgeProc) Stop() {
	if b.cmd == nil {
		return
	}
	_ = b.cmd.Process.Kill()
	_ = b.cmd.Wait()
	<-b.done
	b.cmd = nil
}

// LoadRepoJSON reads the JSON file at rel (relative to the repository root), applies the
// optional replacer to its text and decodes it into out.
func LoadRepoJSON(t *testing.T, rel string, replace *strings.Replacer, out any) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(RepoRoot(), rel))
	if err != nil {
		t.Fatalf("read %s: %v", rel, err)
	}
	text := string(raw)
	if replace != nil {
		text = replace.Replace(text)
	}
	if err := json.Unmarshal([]byte(text), out); err != nil {
		t.Fatalf("parse %s: %v", rel, err)
	}
}
