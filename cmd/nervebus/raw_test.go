package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/client"
)

func captureStdout(t *testing.T, fn func() error) string {
	t.Helper()
	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe stdout: %v", err)
	}
	os.Stdout = w
	defer func() { os.Stdout = old }()

	runErr := fn()
	_ = w.Close()
	out, _ := io.ReadAll(r)
	_ = r.Close()
	if runErr != nil {
		t.Fatalf("command failed: %v", runErr)
	}
	return string(out)
}

// TestRawPassthroughAck verifies health/whoami/send preserve future bridge fields via json.Indent.
func TestRawPassthroughAck(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/healthz":
			_, _ = w.Write([]byte(`{"ok":true,"protocol_version":1,"last_seq":42,"future_health_ext":"v2"}`))
		case "/api/whoami":
			_, _ = w.Write([]byte(`{"auth_enabled":true,"protocol_version":1,"capabilities":["presence_v1"],"role":"agent","name":"pi_a","team":"team-a","allowed_workspaces":["ws_a"],"default_ws":"ws_a","future_whoami_ext":99}`))
		case "/api/presence":
			if r.Header.Get("Authorization") != "Bearer tok" {
				http.Error(w, "no token", http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"server_ts":"2026-01-01T00:00:00Z","ttl_seconds":180,"agents":[{"team":"team-a","ws":"ws_a","agent":"pi_a","state":"idle","ts":"2026-01-01T00:00:00Z"}],"future_presence_ext":1}`))
		case "/api/events":
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"id":"evt_1","subject":"s","seq":7,"duplicate":false,"future_pub_ext":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	cli := client.New(srv.URL, "tok", 5*time.Second)
	who, err := cli.WhoAmI(ctx)
	if err != nil || len(who.Capabilities) != 1 || who.Capabilities[0] != "presence_v1" {
		t.Fatalf("unexpected whoami decode: %+v err=%v", who, err)
	}

	for _, tc := range []struct {
		name string
		run  func() error
		want []string
	}{
		{"health", func() error { return cmdHealth(ctx, []string{"-url", srv.URL}) }, []string{`"future_health_ext": "v2"`, `"last_seq": 42`}},
		{"whoami", func() error { return cmdWhoAmI(ctx, []string{"-url", srv.URL, "-token", "tok"}) }, []string{`"capabilities"`, `"presence_v1"`, `"future_whoami_ext": 99`}},
		{"presence", func() error { return cmdPresence(ctx, []string{"-url", srv.URL, "-token", "tok"}) }, []string{`"ttl_seconds": 180`, `"agent": "pi_a"`, `"future_presence_ext": 1`}},
		{"send", func() error {
			return cmdSend(ctx, []string{"-url", srv.URL, "-token", "tok", "-team", "team-a", "-ws", "ws_a", "-agent", "pi_a", "-to-team", "team-b", "-delivery", "queue", "hi"})
		}, []string{`"future_pub_ext": true`}},
	} {
		out := captureStdout(t, tc.run)
		if !json.Valid([]byte(out)) {
			t.Fatalf("%s output not valid JSON: %s", tc.name, out)
		}
		for _, w := range tc.want {
			if !strings.Contains(out, w) {
				t.Fatalf("%s missing %q in:\n%s", tc.name, w, out)
			}
		}
	}
}
