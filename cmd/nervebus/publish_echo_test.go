package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gucliti/nervebus/internal/bus"
)

func decodeObject(t *testing.T, out string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(out), &m); err != nil {
		t.Fatalf("output is not a JSON object: %v\n%s", err, out)
	}
	return m
}

// send prints the bridge response first, in its own order, then the metadata it sent.
func TestSendEcho(t *testing.T) {
	srv := newReplyCaptureServer(t, new(bus.Envelope))
	clearReplyEnv(t)
	run := func(target []string, extra ...string) string {
		args := append(append([]string{"-url", srv.URL, "-token-file", ""}, target...), extra...)
		return captureStdout(t, func() error { return cmdSendFrom(context.Background(), args, strings.NewReader("")) })
	}
	direct := []string{"-delivery", "direct", "-to-team", "team-b", "-to-ws", "wb", "-to", "pb"}
	full := run(direct, "-trace", "tr_1", "-corr", "c_1", "-parent-id", "evt_p", "-hop", "2", "-max-hops", "5", "-no-reply", "-reply-to-team", "team-a", "-reply-to-mode", "queue", "hello")
	if i, j, k := strings.Index(full, `"id"`), strings.Index(full, `"seq"`), strings.Index(full, `"kind"`); !(i < j && j < k) {
		t.Fatalf("bridge fields must keep their place before the echo:\n%s", full)
	}
	m := decodeObject(t, full)
	want := map[string]any{"id": "evt_reply", "seq": float64(9), "kind": "request", "delivery": "direct", "to_team": "team-b", "to_ws": "wb", "to": "pb",
		"trace_id": "tr_1", "corr_id": "c_1", "parent_id": "evt_p", "hop": float64(2), "max_hops": float64(5), "no_reply": true}
	for k, v := range want {
		if m[k] != v {
			t.Errorf("%s = %v, want %v", k, m[k], v)
		}
	}
	if rt, _ := m["reply_to"].(map[string]any); rt["team"] != "team-a" || rt["mode"] != "queue" {
		t.Errorf("reply_to = %v", m["reply_to"])
	}

	plain := decodeObject(t, run([]string{"-delivery", "queue", "-to-team", "team-b"}, "hi"))
	for _, k := range []string{"hop", "max_hops", "no_reply", "reply_to", "parent_id", "to_ws", "to"} {
		if _, has := plain[k]; has {
			t.Errorf("unset %s must not be echoed: %v", k, plain)
		}
	}
	if plain["delivery"] != "queue" || plain["kind"] != "request" {
		t.Errorf("plain send echo = %v", plain)
	}
}

func TestReplyEcho(t *testing.T) {
	srv := newReplyCaptureServer(t, new(bus.Envelope))
	clearReplyEnv(t)
	out := captureStdout(t, func() error {
		return cmdReplyFrom(context.Background(), []string{"-url", srv.URL, "-token-file", "", "-stdin", "-trace", "", "-corr", "", "STATUS: INFO - ok"}, strings.NewReader(replyStdinWait(t, 1)))
	})
	m := decodeObject(t, out)
	want := map[string]any{"id": "evt_reply", "kind": "response", "delivery": "direct", "to_team": "team-x", "to_ws": "ws-x", "to": "agent-x",
		"trace_id": "trc_in", "corr_id": "corr_in", "parent_id": "evt_in", "hop": float64(3)}
	for k, v := range want {
		if m[k] != v {
			t.Errorf("%s = %v, want %v", k, m[k], v)
		}
	}
}

// A key the bridge already returned is never duplicated or overwritten, and extra bridge
// fields survive.
func TestEchoKeepsBridgeFields(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/whoami":
			_, _ = w.Write([]byte(`{"role":"agent","name":"me","team":"me-team","allowed_workspaces":["mw"],"default_ws":"mw"}`))
		default:
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"id":"e","subject":"s","seq":1,"kind":"from-bridge","future_field":[1,2]}`))
		}
	}))
	defer srv.Close()
	clearReplyEnv(t)
	out := captureStdout(t, func() error {
		return cmdSendFrom(context.Background(), []string{"-url", srv.URL, "-token-file", "", "-delivery", "queue", "-to-team", "team-b", "hi"}, strings.NewReader(""))
	})
	if strings.Count(out, `"kind"`) != 1 {
		t.Fatalf("kind must appear once:\n%s", out)
	}
	m := decodeObject(t, out)
	if m["kind"] != "from-bridge" || m["future_field"] == nil || m["delivery"] != "queue" {
		t.Fatalf("bridge fields must win and survive: %v", m)
	}
}

func TestEchoPassThrough(t *testing.T) {
	for _, raw := range []string{`[1,2]`, `"text"`, `not json`, `{}`} {
		got := string(withPublishedEcho(json.RawMessage(raw), &bus.Envelope{Kind: "request"}))
		if raw == `{}` {
			if got != `{"kind":"request"}` {
				t.Errorf("empty object: %s", got)
			}
		} else if got != raw {
			t.Errorf("%s must pass through untouched, got %s", raw, got)
		}
	}
}
