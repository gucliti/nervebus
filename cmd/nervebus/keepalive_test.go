package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/client"
)

// fakeHeartbeatBridge answers /api/events and queues every decoded request on seen. With
// refuse set it answers 400 with that text to a heartbeat that carries no state: the text
// of a bridge that predates keepalive heartbeats, or any other 400.
func fakeHeartbeatBridge(t *testing.T, refuse string) (*httptest.Server, chan map[string]any) {
	t.Helper()
	seen := make(chan map[string]any, 16)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var m map[string]any
		_ = json.NewDecoder(r.Body).Decode(&m)
		seen <- m
		w.Header().Set("Content-Type", "application/json")
		if refuse != "" && m["state"] == nil {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":` + strconv.Quote(refuse) + `}`))
			return
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"id":"evt_x","subject":"presence.ws.agent","seq":0}`))
	}))
	t.Cleanup(ts.Close)
	return ts, seen
}

// drained returns what the fake bridge has received so far.
func drained(seen chan map[string]any) []map[string]any {
	var out []map[string]any
	for {
		select {
		case m := <-seen:
			out = append(out, m)
		default:
			return out
		}
	}
}

// The wait heartbeat is a keepalive: it carries no state and no summary, so it cannot
// overwrite a state the agent set explicitly.
func TestWaitHeartbeatIsKeepalive(t *testing.T) {
	ts, seen := fakeHeartbeatBridge(t, "")
	cli := client.New(ts.URL, "", 2*time.Second)
	q := waitTarget{AgentTeam: "team-a", WS: "ws", Agent: "agent"}
	var out strings.Builder
	if !sendWaitHeartbeat(context.Background(), cli, q, &out) || out.Len() != 0 {
		t.Fatalf("keepalive must succeed silently: %q", out.String())
	}
	got := drained(seen)
	if len(got) != 1 {
		t.Fatalf("want 1 request, got %d", len(got))
	}
	if got[0]["event_type"] != "heartbeat" {
		t.Fatalf("event_type = %v", got[0]["event_type"])
	}
	if _, has := got[0]["state"]; has {
		t.Fatalf("keepalive must omit state: %v", got[0])
	}
	if _, has := got[0]["summary"]; has {
		t.Fatalf("keepalive must omit summary: %v", got[0])
	}
}

// Against a bridge that refuses a state-less heartbeat with the old validation text, wait
// falls back once to idle heartbeats for the rest of the invocation and prints no warning.
// A 400 for any other reason is not that case: no fallback, and the loop stops.
func TestWaitKeepaliveFallback(t *testing.T) {
	ts, seen := fakeHeartbeatBridge(t, `event_type=heartbeat requires state idle or working, got ""`)
	cli := client.New(ts.URL, "", 2*time.Second)
	q := waitTarget{AgentTeam: "team-a", WS: "ws", Agent: "agent"}
	var out strings.Builder
	ok, err := waitHeartbeatAttempt(context.Background(), cli, &q, &out, true)
	if !ok || err != nil || out.Len() != 0 || !q.legacyHeartbeat {
		t.Fatalf("fallback must succeed silently and be remembered: ok=%v err=%v out=%q legacy=%v", ok, err, out.String(), q.legacyHeartbeat)
	}
	got := drained(seen)
	if len(got) != 2 || got[1]["state"] != "idle" || got[1]["summary"] != "wait idle heartbeat" {
		t.Fatalf("want keepalive then legacy idle heartbeat, got %v", got)
	}
	if ok, err := waitHeartbeatAttempt(context.Background(), cli, &q, &out, true); !ok || err != nil {
		t.Fatalf("second heartbeat: ok=%v err=%v", ok, err)
	}
	if got := drained(seen); len(got) != 1 || got[0]["state"] != "idle" {
		t.Fatalf("second heartbeat must not retry the keepalive: %v", got)
	}

	other, _ := fakeHeartbeatBridge(t, "something else")
	q = waitTarget{AgentTeam: "team-a", WS: "ws", Agent: "agent"}
	if ok, _ := waitHeartbeatAttempt(context.Background(), client.New(other.URL, "", 2*time.Second), &q, &out, true); ok || q.legacyHeartbeat {
		t.Fatalf("an unrelated 400 must stop the loop without fallback (ok=%v legacy=%v)", ok, q.legacyHeartbeat)
	}
}
