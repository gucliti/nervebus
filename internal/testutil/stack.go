package testutil

import (
	"fmt"
	"net"
	"os/exec"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// FreePort allocates an ephemeral loopback TCP port for integration tests.
func FreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("alloc free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

// StartNATS launches an isolated local JetStream nats-server for testing,
// waits until it accepts client connections, and registers cleanup on t.
func StartNATS(t *testing.T) string {
	t.Helper()
	natsBin := FindNATSServer(t)
	port := FreePort(t)
	natsURL := fmt.Sprintf("nats://127.0.0.1:%d", port)
	cmd := exec.Command(natsBin, "-a", "127.0.0.1", "-p", fmt.Sprintf("%d", port), "-js", "-sd", t.TempDir())
	if err := cmd.Start(); err != nil {
		t.Fatalf("start nats-server: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		nc, err := nats.Connect(natsURL, nats.Timeout(200*time.Millisecond))
		if err == nil {
			nc.Close()
			return natsURL
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("nats-server failed to become ready at %s", natsURL)
	return ""
}
