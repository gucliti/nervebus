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

// TestRawPassthroughAck verifies health/whoami/send/inbox/ack preserve future bridge fields via json.Indent.
func TestRawPassthroughAck(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/healthz":
			_, _ = w.Write([]byte(`{"ok":true,"protocol_version":1,"last_seq":42,"future_health_ext":"v2"}`))
		case "/api/whoami":
			_, _ = w.Write([]byte(`{"auth_enabled":true,"protocol_version":1,"capabilities":["presence_v1"],"role":"agent","name":"pi_a","team":"team-a","allowed_workspaces":["ws_a"],"default_ws":"ws_a","future_whoami_ext":99}`))
		case "/api/events":
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"id":"evt_1","subject":"s","seq":7,"duplicate":false,"future_pub_ext":true}`))
		case "/api/inbox":
			_, _ = w.Write([]byte(`{"consumer":"inb_6_team-a_default","max_deliver":5,"messages":[],"future_inbox_ext":"keep"}`))
		case "/api/inbox/ack":
			_, _ = w.Write([]byte(`{"ok":true,"action":"ack","consumer":"inb_6_team-a_default","future_ack_ext":"preserved"}`))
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
	ackRes, err := cli.Ack(ctx, "tok_1", "ack")
	if err != nil || !ackRes.OK || ackRes.Consumer != "inb_6_team-a_default" {
		t.Fatalf("unexpected ack decode: %+v err=%v", ackRes, err)
	}

	for _, tc := range []struct {
		name string
		run  func() error
		want []string
	}{
		{"health", func() error { return cmdHealth(ctx, []string{"-url", srv.URL}) }, []string{`"future_health_ext": "v2"`, `"last_seq": 42`}},
		{"whoami", func() error { return cmdWhoAmI(ctx, []string{"-url", srv.URL, "-token", "tok"}) }, []string{`"capabilities"`, `"presence_v1"`, `"future_whoami_ext": 99`}},
		{"send", func() error {
			return cmdSend(ctx, []string{"-url", srv.URL, "-token", "tok", "-team", "team-a", "-ws", "ws_a", "-agent", "pi_a", "-to-team", "team-b", "hi"})
		}, []string{`"future_pub_ext": true`}},
		{"inbox", func() error {
			return cmdInbox(ctx, []string{"-url", srv.URL, "-token", "tok", "-team", "team-a"})
		}, []string{`"future_inbox_ext": "keep"`}},
		{"ack", func() error {
			return cmdAck(ctx, []string{"-url", srv.URL, "-token", "tok", "tok_ack", "ack"})
		}, []string{`"consumer": "inb_6_team-a_default"`, `"future_ack_ext": "preserved"`}},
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
