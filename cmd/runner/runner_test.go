package main

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
)

func TestConfigValidation(t *testing.T) {
	base := Config{
		Team:     "platform-team",
		Consumer: "runner-host1",
		Command:  []string{"true"},
	}
	if err := base.Validate(); err != nil {
		t.Fatalf("expected valid config, got: %v", err)
	}
	for _, bad := range []string{"", "default"} {
		c := base
		c.Consumer = bad
		if err := c.Validate(); err == nil {
			t.Fatalf("expected error for consumer=%q", bad)
		}
	}
	badTimeout := base
	badTimeout.PollWait = 25 * time.Second
	badTimeout.HTTPTimeout = 20 * time.Second
	if err := badTimeout.Validate(); err == nil {
		t.Fatalf("expected error when HTTPTimeout <= PollWait")
	}
	agentCfg := Config{WS: "web_ui", Agent: "pi_frontend", Command: []string{"true"}}
	if err := agentCfg.Validate(); err != nil {
		t.Fatalf("expected valid agent config, got: %v", err)
	}

	base.ArtifactTypes = []string{"openapi_spec"}
	if !base.MatchesFilter(&bus.Envelope{Kind: bus.KindArtifact, ArtifactType: "openapi_spec"}) {
		t.Fatalf("expected matching artifact_type to pass filter")
	}
	if base.MatchesFilter(&bus.Envelope{Kind: bus.KindArtifact, ArtifactType: "other"}) {
		t.Fatalf("expected non-matching artifact_type rejected")
	}
	if !base.MatchesFilter(&bus.Envelope{Kind: bus.KindRequest}) || base.MatchesFilter(&bus.Envelope{Kind: bus.KindResponse}) {
		t.Fatalf("unexpected kind filter behavior")
	}
}

func TestDedupPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dedup.jsonl")
	store, err := OpenDedupStore(path, 3)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	for _, id := range []string{"evt_1", "evt_2", "evt_3", "evt_4"} {
		if err := store.MarkDone(id); err != nil {
			t.Fatalf("mark %s: %v", id, err)
		}
	}
	if store.Has("evt_1") || !store.Has("evt_4") {
		t.Fatalf("expected evt_1 evicted and evt_4 retained")
	}

	reloaded, err := OpenDedupStore(path, 3)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if reloaded.Has("evt_1") || !reloaded.Has("evt_2") || !reloaded.Has("evt_3") || !reloaded.Has("evt_4") {
		t.Fatalf("unexpected reloaded state")
	}
}

type testStack struct {
	bridgeURL string
	natsURL   string
}

var (
	bridgeBinOnce sync.Once
	bridgeBinPath string
	bridgeBinErr  error
)

func buildBridgeBinary(t *testing.T) string {
	t.Helper()
	bridgeBinOnce.Do(func() {
		dir, err := os.MkdirTemp("", "msgbus-runner-test-bridge-*")
		if err != nil {
			bridgeBinErr = err
			return
		}
		bridgeBinPath = filepath.Join(dir, "bus-bridge")
		cmd := exec.Command("go", "build", "-o", bridgeBinPath, "../bridge")
		out, err := cmd.CombinedOutput()
		if err != nil {
			bridgeBinErr = fmt.Errorf("build bridge: %v: %s", err, out)
		}
	})
	if bridgeBinErr != nil {
		t.Fatalf("%v", bridgeBinErr)
	}
	return bridgeBinPath
}

func allocLocalPorts(t *testing.T, count int) []int {
	t.Helper()
	listeners := make([]net.Listener, 0, count)
	ports := make([]int, 0, count)
	for range count {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		listeners = append(listeners, ln)
		ports = append(ports, ln.Addr().(*net.TCPAddr).Port)
	}
	for _, ln := range listeners {
		_ = ln.Close()
	}
	return ports
}

func startStack(t *testing.T, ackWait time.Duration) *testStack {
	t.Helper()
	natsBin := testutil.FindNATSServer(t)
	bridgeBin := buildBridgeBinary(t)
	ports := allocLocalPorts(t, 2)

	natsCmd := exec.Command(natsBin, "-a", "127.0.0.1", "-p", fmt.Sprintf("%d", ports[0]), "-js", "-sd", t.TempDir())
	if err := natsCmd.Start(); err != nil {
		t.Fatalf("start nats: %v", err)
	}
	t.Cleanup(func() { _ = natsCmd.Process.Kill(); _ = natsCmd.Wait() })

	natsURL := fmt.Sprintf("nats://127.0.0.1:%d", ports[0])
	bridgeAddr := fmt.Sprintf("127.0.0.1:%d", ports[1])
	bridgeCmd := exec.Command(
		bridgeBin, "-addr", bridgeAddr, "-nats", natsURL,
		"-auth-file", filepath.Join("..", "..", "auth.example.json"),
		"-inbox-ack-wait", ackWait.String(),
	)
	if err := bridgeCmd.Start(); err != nil {
		t.Fatalf("start bridge: %v", err)
	}
	t.Cleanup(func() { _ = bridgeCmd.Process.Kill(); _ = bridgeCmd.Wait() })

	bridgeURL := "http://" + bridgeAddr
	waitHealthy(t, bridgeURL)
	return &testStack{bridgeURL: bridgeURL, natsURL: natsURL}
}

func waitHealthy(t *testing.T, bridgeURL string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(bridgeURL + "/healthz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("bridge %s did not become healthy", bridgeURL)
}

func postEvent(t *testing.T, bridgeURL, token, body string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, bridgeURL+"/api/events", strings.NewReader(body))
	if err != nil {
		t.Fatalf("new req: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post event: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("post event status = %d, want 202", resp.StatusCode)
	}
}

func pullOnce(t *testing.T, bridgeURL, team, consumer, token string) InboxResponse {
	t.Helper()
	cfg := Config{BridgeURL: bridgeURL, Token: token, Team: team, Consumer: consumer, PollWait: 200 * time.Millisecond}
	client := NewBridgeClient(bridgeURL, token, 3*time.Second)
	res, err := client.Pull(context.Background(), &cfg, 10)
	if err != nil {
		t.Fatalf("pullOnce: %v", err)
	}
	return res
}

func writeScript(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "agent.sh")
	if err := os.WriteFile(p, []byte("#!/usr/bin/env bash\nset -euo pipefail\n"+body+"\n"), 0o700); err != nil {
		t.Fatalf("write script: %v", err)
	}
	return p
}

func waitFileLines(t *testing.T, path string, want int, timeout time.Duration) []string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(path)
		if err == nil {
			if raw := strings.TrimSpace(string(data)); raw != "" {
				if lines := strings.Split(raw, "\n"); len(lines) >= want {
					return lines
				}
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	data, _ := os.ReadFile(path)
	t.Fatalf("timed out waiting for %d lines in %s; got %q", want, path, string(data))
	return nil
}

func testRunnerConfig(t *testing.T, bridgeURL, consumer, script string) Config {
	t.Helper()
	return Config{
		BridgeURL:             bridgeURL,
		Token:                 "tok-platform-agent",
		Team:                  "platform-team",
		Consumer:              consumer,
		Command:               []string{script},
		WakeKinds:             []string{bus.KindArtifact, bus.KindRequest},
		MaxConcurrency:        1,
		MaxRetries:            3,
		DeterministicExitCode: 2,
		PollWait:              400 * time.Millisecond,
		HTTPTimeout:           3 * time.Second,
		RunTimeout:            10 * time.Second,
		HeartbeatInterval:     300 * time.Millisecond,
		DedupFile:             filepath.Join(t.TempDir(), consumer+".jsonl"),
	}
}

func startRunnerBG(t *testing.T, cfg Config) func() {
	t.Helper()
	dedup, err := OpenDedupStore(cfg.DedupFile, cfg.DedupLimit)
	if err != nil {
		t.Fatalf("open dedup: %v", err)
	}
	var logBuf bytes.Buffer
	r, err := NewRunner(cfg, dedup, &logBuf)
	if err != nil {
		t.Fatalf("new runner: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = r.Run(ctx)
	}()
	stop := func() {
		cancel()
		<-done
	}
	t.Cleanup(stop)
	return stop
}

func TestRunnerWakeFilter(t *testing.T) {
	st := startStack(t, 1500*time.Millisecond)
	outFile := filepath.Join(t.TempDir(), "seen.txt")
	script := writeScript(t, fmt.Sprintf(`
payload=$(cat)
if echo "$payload" | grep -q "ack_token"; then exit 9; fi
echo "$MSGBUS_EVENT_ID" >> %q
`, outFile))

	cfg := testRunnerConfig(t, st.bridgeURL, "runner-wake", script)
	cfg.MaxConcurrency = 2
	stop := startRunnerBG(t, cfg)

	postEvent(t, st.bridgeURL, "tok-frontend-agent",
		`{"id":"evt_skip_resp","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"response","corr_id":"c1","summary":"receipt"}`)
	postEvent(t, st.bridgeURL, "tok-frontend-agent",
		`{"id":"evt_wake_req","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","summary":"hello"}`)

	lines := waitFileLines(t, outFile, 1, 5*time.Second)
	if len(lines) != 1 || lines[0] != "evt_wake_req" {
		t.Fatalf("unexpected executed events: %v", lines)
	}
	// Wait past ackWait (1.5s) to prove skipped response was acked and never redelivered.
	time.Sleep(1800 * time.Millisecond)
	stop()

	if left := pullOnce(t, st.bridgeURL, "platform-team", "runner-wake", "tok-platform-agent"); len(left.Messages) != 0 {
		t.Fatalf("expected 0 messages left, got %d", len(left.Messages))
	}
}

func TestRunnerBackpressure(t *testing.T) {
	st := startStack(t, 2*time.Second)
	gateFile := filepath.Join(t.TempDir(), "gate")
	outFile := filepath.Join(t.TempDir(), "bp.txt")
	script := writeScript(t, fmt.Sprintf(`
echo "start:$MSGBUS_EVENT_ID" >> %q
while [ ! -f %q ]; do sleep 0.05; done
echo "done:$MSGBUS_EVENT_ID" >> %q
`, outFile, gateFile, outFile))

	stop := startRunnerBG(t, testRunnerConfig(t, st.bridgeURL, "runner-bp", script))
	for i := 1; i <= 3; i++ {
		postEvent(t, st.bridgeURL, "tok-frontend-agent",
			fmt.Sprintf(`{"id":"evt_bp_%d","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","summary":"job %d"}`, i, i))
	}

	waitFileLines(t, outFile, 1, 5*time.Second)
	time.Sleep(300 * time.Millisecond)
	mid, _ := os.ReadFile(outFile)
	if strings.Count(string(mid), "start:") != 1 {
		t.Fatalf("expected 1 in-flight job under MaxConcurrency=1, got:\n%s", string(mid))
	}
	if err := os.WriteFile(gateFile, []byte("go"), 0o600); err != nil {
		t.Fatalf("write gate: %v", err)
	}
	waitFileLines(t, outFile, 6, 5*time.Second)
	stop()
}

func TestRunnerWPIHeartbeat(t *testing.T) {
	st := startStack(t, 1200*time.Millisecond)
	outFile := filepath.Join(t.TempDir(), "wpi.txt")
	script := writeScript(t, fmt.Sprintf("echo \"$MSGBUS_EVENT_ID\" >> %q\nsleep 2.0", outFile))

	cfg := testRunnerConfig(t, st.bridgeURL, "runner-wpi", script)
	cfg.MaxConcurrency = 2
	stop := startRunnerBG(t, cfg)

	postEvent(t, st.bridgeURL, "tok-frontend-agent",
		`{"id":"evt_long_turn","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","summary":"long task"}`)
	waitFileLines(t, outFile, 1, 3*time.Second)
	time.Sleep(2400 * time.Millisecond)
	stop()

	raw, _ := os.ReadFile(outFile)
	if got := strings.Count(string(raw), "evt_long_turn"); got != 1 {
		t.Fatalf("expected +WPI to prevent redelivery (1 execution), got %d", got)
	}
}

func TestRunnerCrashDedup(t *testing.T) {
	st := startStack(t, 1200*time.Millisecond)
	crashOut := filepath.Join(t.TempDir(), "crash.txt")
	crashScript := writeScript(t, fmt.Sprintf("echo started >> %q\nsleep 5", crashOut))
	stopCrash := startRunnerBG(t, testRunnerConfig(t, st.bridgeURL, "runner-crash", crashScript))

	postEvent(t, st.bridgeURL, "tok-frontend-agent",
		`{"id":"evt_crash_rec","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","summary":"crash recovery"}`)
	waitFileLines(t, crashOut, 1, 3*time.Second)
	stopCrash()

	time.Sleep(1500 * time.Millisecond)
	res := pullOnce(t, st.bridgeURL, "platform-team", "runner-crash", "tok-platform-agent")
	if len(res.Messages) != 1 || res.Messages[0].NumDelivered != 2 {
		t.Fatalf("expected num_delivered=2 after crash, got %+v", res.Messages)
	}

	// Simulate restart with persisted dedup entry: message must be acked without running child.
	dedupPath := filepath.Join(t.TempDir(), "restart-dedup.jsonl")
	preStore, err := OpenDedupStore(dedupPath, 100)
	if err != nil {
		t.Fatalf("open preStore: %v", err)
	}
	if err := preStore.MarkDone("evt_crash_rec"); err != nil {
		t.Fatalf("mark preStore: %v", err)
	}
	neverFile := filepath.Join(t.TempDir(), "never.txt")
	cfg := testRunnerConfig(t, st.bridgeURL, "runner-crash", writeScript(t, fmt.Sprintf("echo ran >> %q", neverFile)))
	cfg.DedupFile = dedupPath
	stopDedup := startRunnerBG(t, cfg)
	time.Sleep(1800 * time.Millisecond)
	stopDedup()

	if _, err := os.Stat(neverFile); !os.IsNotExist(err) {
		t.Fatalf("expected deduped event not to invoke child script")
	}
	if left := pullOnce(t, st.bridgeURL, "platform-team", "runner-crash", "tok-platform-agent"); len(left.Messages) != 0 {
		t.Fatalf("expected dedup hit to ack message, got %d remaining", len(left.Messages))
	}
}

func TestRunnerFailureModes(t *testing.T) {
	cases := []struct {
		name     string
		consumer string
		eventID  string
		exitCode int
		wantRuns int
	}{
		{"deterministic_exit_2", "runner-det", "evt_det_fail", 2, 1},
		{"transient_exit_1", "runner-tr", "evt_tr_fail", 1, 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := startStack(t, 2*time.Second)
			outFile := filepath.Join(t.TempDir(), tc.consumer+".txt")
			script := writeScript(t, fmt.Sprintf("echo \"$MSGBUS_EVENT_ID\" >> %q\nexit %d", outFile, tc.exitCode))
			stop := startRunnerBG(t, testRunnerConfig(t, st.bridgeURL, tc.consumer, script))

			postEvent(t, st.bridgeURL, "tok-frontend-agent",
				fmt.Sprintf(`{"id":%q,"team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","summary":"fail"}`, tc.eventID))
			waitFileLines(t, outFile, tc.wantRuns, 6*time.Second)
			time.Sleep(600 * time.Millisecond)
			stop()

			data, _ := os.ReadFile(outFile)
			if got := strings.Count(string(data), tc.eventID); got != tc.wantRuns {
				t.Fatalf("expected %d runs, got %d", tc.wantRuns, got)
			}
			if left := pullOnce(t, st.bridgeURL, "platform-team", tc.consumer, "tok-platform-agent"); len(left.Messages) != 0 {
				t.Fatalf("expected 0 left after ack, got %d", len(left.Messages))
			}
		})
	}
}

func TestRunnerCrossTeamReceipt(t *testing.T) {
	st := startStack(t, 2*time.Second)

	// Team B runner wakes on cross-team request and sends a cross-team response back to frontend-squad
	// without knowing Team A's internal workspace or agent names (Option A black-box decoupling).
	teamBScript := writeScript(t, fmt.Sprintf(`
curl -fsS -X POST %q \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer tok-platform-agent" \
  -d "{\"team\":\"platform-team\",\"to_team\":\"frontend-squad\",\"ws\":\"core_api\",\"from\":\"pi_api\",\"kind\":\"response\",\"corr_id\":\"$MSGBUS_CORR_ID\",\"summary\":\"done\"}" >/dev/null
`, st.bridgeURL+"/api/events"))
	stopB := startRunnerBG(t, testRunnerConfig(t, st.bridgeURL, "runner-team-b", teamBScript))

	// Team A runner opts into response wakeups to dispatch receipts inside Team A by corr_id.
	receiptOut := filepath.Join(t.TempDir(), "receipts.txt")
	teamAScript := writeScript(t, fmt.Sprintf(`echo "$MSGBUS_KIND:$MSGBUS_CORR_ID" >> %q`, receiptOut))
	cfgA := testRunnerConfig(t, st.bridgeURL, "runner-team-a", teamAScript)
	cfgA.Token = "tok-frontend-agent"
	cfgA.Team = "frontend-squad"
	cfgA.WakeKinds = []string{bus.KindArtifact, bus.KindRequest, bus.KindResponse}
	stopA := startRunnerBG(t, cfgA)

	postEvent(t, st.bridgeURL, "tok-frontend-agent",
		`{"id":"evt_xreq_1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","corr_id":"c_xteam_99","summary":"please build"}`)

	lines := waitFileLines(t, receiptOut, 1, 5*time.Second)
	stopA()
	stopB()
	if len(lines) != 1 || lines[0] != "response:c_xteam_99" {
		t.Fatalf("expected cross-team receipt response:c_xteam_99, got %v", lines)
	}
}
