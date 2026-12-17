package testutil

import (
	"os"
	"path/filepath"
	"testing"
)

func TestFindNATSServerEnv(t *testing.T) {
	fake := filepath.Join(t.TempDir(), "nats-server")
	if err := os.WriteFile(fake, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatalf("write fake binary: %v", err)
	}
	t.Setenv("NATS_SERVER_BIN", fake)
	if got := FindNATSServer(t); got != fake {
		t.Fatalf("FindNATSServer() = %q, want %q", got, fake)
	}
}
