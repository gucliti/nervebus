package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/client"
)

// TestProtocolWarning: an endpoint without protocol_version (presence) is never checked, while
// a reported 0 still means "assume v1" and a different version still warns.
func TestProtocolWarning(t *testing.T) {
	if got := protocolWarning(noProtocolVersion); got != "" {
		t.Fatalf("no-version endpoint must not warn, got %q", got)
	}
	if got := protocolWarning(0); got != "" {
		t.Fatalf("omitted version assumes v1 and must not warn, got %q", got)
	}
	if got := protocolWarning(2); !strings.Contains(got, "bridge=2") {
		t.Fatalf("mismatched version must warn, got %q", got)
	}
}

func TestPresenceSkipsProtocolCheck(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"server_ts":"t","ttl_seconds":180,"agents":[]}`))
	}))
	defer srv.Close()
	cli := client.New(srv.URL, "tok", 2*time.Second)
	pv, err := fetchPresence(context.Background(), cli)
	if err != nil || pv != noProtocolVersion {
		t.Fatalf("fetchPresence = %d, %v; want %d, nil", pv, err, noProtocolVersion)
	}
}
