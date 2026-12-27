package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
)

func doPresenceHTTP(t *testing.T, method, url, token string, env map[string]any) (int, map[string]any) {
	t.Helper()
	raw := ""
	if env != nil {
		b, err := json.Marshal(env)
		if err != nil {
			t.Fatalf("marshal event: %v", err)
		}
		raw = string(b)
	}
	resp := doJSONReq(t, method, url, token, raw)
	defer resp.Body.Close()
	var body map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&body)
	return resp.StatusCode, body
}

func TestPresenceRoutingAndAuth(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	nc, js, stream, err := bus.ConnectAndEnsureStream(ctx, testutil.StartNATS(t), "bridge-presence-test")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer nc.Close()

	auth := newAuthStore(map[string]Principal{
		"tok_op":     {Token: "tok_op", Name: "human_op", Role: RoleOperator, AllowedWorkspaces: []string{"*"}},
		"tok_team_a": {Token: "tok_team_a", Name: "pi_a", Team: "team-a", Role: RoleAgent, AllowedWorkspaces: []string{"ws_a"}},
		"tok_team_b": {Token: "tok_team_b", Name: "pi_b", Team: "team-b", Role: RoleAgent, AllowedWorkspaces: []string{"ws_b"}},
		"tok_a2":     {Token: "tok_a2", Name: "pi_a2", Team: "team-a", Role: RoleAgent, AllowedWorkspaces: []string{"ws_a2"}},
	})
	srv := &Server{nc: nc, js: js, stream: stream, auth: auth, shutdownCtx: ctx, presence: presenceState{leases: newPresenceLeaseRegistry(time.Now)}}
	ts := httptest.NewServer(srv.newHandler([]string{"*"}))
	defer ts.Close()

	if code, _ := doPresenceHTTP(t, http.MethodGet, ts.URL+"/api/presence", "", nil); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated /api/presence, got %d", code)
	}

	// Heartbeats are lease renewals only: synthetic Seq 0 and non-stream subject.
	for _, tc := range []struct {
		name, tok, wantSubj string
		env                 map[string]any
	}{
		{"structured", "tok_team_a", "presence.ws_a.pi_a", map[string]any{"id": "evt_hb_a1", "team": "team-a", "ws": "ws_a", "from": "pi_a", "kind": "event", "event_type": "heartbeat", "state": "idle", "summary": "runner idle heartbeat"}},
		{"legacy", "tok_team_b", "presence.ws_b.pi_b", map[string]any{"id": "evt_hb_b1", "team": "team-b", "ws": "ws_b", "from": "pi_b", "kind": "event", "state": "working", "summary": "runner working heartbeat"}},
		{"ws_a2", "tok_a2", "presence.ws_a2.pi_a2", map[string]any{"id": "evt_hb_a2", "team": "team-a", "ws": "ws_a2", "from": "pi_a2", "kind": "event", "event_type": "heartbeat", "state": "idle", "summary": "runner idle heartbeat"}},
	} {
		code, body := doPresenceHTTP(t, http.MethodPost, ts.URL+"/api/events", tc.tok, tc.env)
		if code != http.StatusAccepted || body["subject"] != tc.wantSubj || body["seq"].(float64) != 0 {
			t.Fatalf("%s heartbeat failed: status=%d body=%v", tc.name, code, body)
		}
	}
	if mainInfo, err := stream.Info(ctx); err != nil || mainInfo.State.Msgs != 0 {
		t.Fatalf("heartbeats must not publish to AGENTS_STREAM, got info=%v err=%v", mainInfo, err)
	}
	if _, err := js.Stream(ctx, "AGENTS_PRESENCE"); err == nil {
		t.Fatal("bridge must not create AGENTS_PRESENCE")
	}

	// Presence scoping across operator vs workspace-scoped agent tokens.
	for _, tc := range []struct {
		name, tok string
		wantCount int
	}{
		{"operator", "tok_op", 3},
		{"agent_ws_a", "tok_team_a", 1},
	} {
		code, body := doPresenceHTTP(t, http.MethodGet, ts.URL+"/api/presence", tc.tok, nil)
		agents, _ := body["agents"].([]any)
		if code != http.StatusOK || len(agents) != tc.wantCount {
			t.Fatalf("%s /api/presence: status=%d count=%d want=%d body=%v", tc.name, code, len(agents), tc.wantCount, body)
		}
		if ttl, _ := body["ttl_seconds"].(float64); ttl != 180 {
			t.Fatalf("%s expected ttl_seconds=180, got %v", tc.name, body["ttl_seconds"])
		}
	}

	// Leave publishes to AGENTS_STREAM and removes the lease immediately.
	code, body := doPresenceHTTP(t, http.MethodPost, ts.URL+"/api/events", "tok_team_a", map[string]any{
		"id": "evt_leave_a1", "team": "team-a", "ws": "ws_a", "from": "pi_a",
		"kind": "event", "event_type": "leave", "state": "offline", "summary": "bye",
	})
	if code != http.StatusAccepted || body["subject"] == "presence.ws_a.pi_a" {
		t.Fatalf("leave should route to AGENTS_STREAM, got status=%d body=%v", code, body)
	}
	if mainInfo, err := stream.Info(ctx); err != nil || mainInfo.State.Msgs != 1 {
		t.Fatalf("expected 1 leave event in AGENTS_STREAM, got %v err=%v", mainInfo, err)
	}
	if code, body = doPresenceHTTP(t, http.MethodGet, ts.URL+"/api/presence", "tok_op", nil); code != http.StatusOK || len(body["agents"].([]any)) != 2 {
		t.Fatalf("expected 2 agents after pi_a leave, got %d (%v)", code, body)
	}

	if hCode, hBody := doPresenceHTTP(t, http.MethodGet, ts.URL+"/healthz", "", nil); hCode != http.StatusOK {
		t.Fatalf("unexpected /healthz: status=%d body=%v", hCode, hBody)
	} else if _, has := hBody["presence_stream"]; has {
		t.Fatalf("/healthz must not report presence_stream: %v", hBody)
	}

	// A stale client clock must not determine presence TS: lease seen time is server time.
	code, _ = doPresenceHTTP(t, http.MethodPost, ts.URL+"/api/events", "tok_team_b", map[string]any{
		"id": "evt_hb_skew", "ts": "2020-01-01T00:00:00.000Z", "team": "team-b", "ws": "ws_b",
		"from": "pi_b", "kind": "event", "event_type": "heartbeat", "state": "idle", "summary": "clock skew test",
	})
	if code != http.StatusAccepted {
		t.Fatalf("skew heartbeat failed: %d", code)
	}
	_, body = doPresenceHTTP(t, http.MethodGet, ts.URL+"/api/presence", "tok_team_b", nil)
	skewEntry := body["agents"].([]any)[0].(map[string]any)
	if parsed, err := time.Parse("2006-01-02T15:04:05.000Z", skewEntry["ts"].(string)); err != nil || time.Since(parsed) > 10*time.Second {
		t.Fatalf("expected server-seen timestamp, got %q (err=%v)", skewEntry["ts"], err)
	}
}
