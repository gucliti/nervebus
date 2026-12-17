package testutil

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// FindNATSServer locates nats-server for integration tests in priority order:
// NATS_SERVER_BIN env var -> repo-local ../../bin/nats-server -> PATH.
// Skips the test when unavailable locally, or fails loudly when CI=true.
func FindNATSServer(t *testing.T) string {
	t.Helper()
	if envBin := os.Getenv("NATS_SERVER_BIN"); envBin != "" {
		if _, err := os.Stat(envBin); err == nil {
			return envBin
		}
		t.Fatalf("NATS_SERVER_BIN=%q not found", envBin)
	}
	localBin := filepath.Join("..", "..", "bin", "nats-server")
	if _, err := os.Stat(localBin); err == nil {
		return localBin
	}
	if pathBin, err := exec.LookPath("nats-server"); err == nil {
		return pathBin
	}
	if os.Getenv("CI") == "true" {
		t.Fatalf("nats-server not found in CI (install nats-server on PATH or set NATS_SERVER_BIN)")
	}
	t.Skip("skipping integration test: nats-server not found (install on PATH, place in ./bin/nats-server, or set NATS_SERVER_BIN)")
	return ""
}
