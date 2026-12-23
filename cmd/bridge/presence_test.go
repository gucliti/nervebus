package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
	"github.com/nats-io/nats.go/jetstream"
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

func assertPresenceRecovery(t *testing.T, ctx context.Context, js jetstream.JetStream, srv *Server, baseURL string) {
	t.Helper()
	if err := js.DeleteStream(ctx, bus.PresenceStreamName); err != nil {
		t.Fatalf("delete presence stream: %v", err)
	}
	srv.presence.snapshotCache().Invalidate()
	code, body := doPresenceHTTP(t, http.MethodGet, baseURL+"/api/presence", "tok_op", nil)
	if code != http.StatusOK {
		t.Fatalf("expected auto-recreate 200 on /api/presence after DeleteStream, got %d (%v)", code, body)
	}
	if emptyAgents, _ := body["agents"].([]any); len(emptyAgents) != 0 {
		t.Fatalf("expected 0 agents after stream recreate, got %d", len(emptyAgents))
	}

	if err := js.DeleteStream(ctx, bus.PresenceStreamName); err != nil {
		t.Fatalf("delete presence stream #2: %v", err)
	}
	code, _ = doPresenceHTTP(t, http.MethodPost, baseURL+"/api/events", "tok_team_b", map[string]any{
		"id": "evt_hb_b2", "team": "team-b", "ws": "ws_b", "from": "pi_b",
		"kind": "event", "event_type": "heartbeat", "state": "idle", "summary": "recovered",
	})
	if code != http.StatusAccepted {
		t.Fatalf("recovery heartbeat after DeleteStream failed: %d", code)
	}
	code, body = doPresenceHTTP(t, http.MethodGet, baseURL+"/api/presence", "tok_op", nil)
	if recAgents, _ := body["agents"].([]any); code != http.StatusOK || len(recAgents) != 1 {
		t.Fatalf("expected 200 and 1 recovered agent, got %d (%v)", code, body)
	}

	if err := js.DeleteStream(ctx, bus.PresenceStreamName); err != nil {
		t.Fatalf("delete presence stream #3: %v", err)
	}
	if hCode, hBody := doPresenceHTTP(t, http.MethodGet, baseURL+"/healthz", "", nil); hCode != http.StatusOK || hBody["presence_stream"] != "ok" {
		t.Fatalf("expected /healthz to auto-recreate presence stream, got %d (%v)", hCode, hBody)
	}
}

func TestPresenceRoutingAndAuth(t *testing.T) {
	t.Parallel()
	natsURL := testutil.StartNATS(t)
	ctx := context.Background()
	nc, js, stream, err := bus.ConnectAndEnsureStream(ctx, natsURL, "bridge-presence-test")
	if err != nil {
		t.Fatalf("connect stream: %v", err)
	}
	defer nc.Close()

	presenceStream, err := bus.EnsurePresenceStream(ctx, js)
	if err != nil {
		t.Fatalf("ensure presence stream: %v", err)
	}
	pInfo, err := presenceStream.Info(ctx)
	if err != nil || pInfo.Config.Storage != jetstream.MemoryStorage || pInfo.Config.MaxMsgsPerSubject != 1 || pInfo.Config.MaxAge != 180*time.Second {
		t.Fatalf("unexpected presence stream config: %+v err=%v", pInfo.Config, err)
	}

	auth := newAuthStore(map[string]Principal{
		"tok_op":     {Token: "tok_op", Name: "human_op", Role: RoleOperator, AllowedWorkspaces: []string{"*"}},
		"tok_team_a": {Token: "tok_team_a", Name: "pi_a", Team: "team-a", Role: RoleAgent, AllowedWorkspaces: []string{"ws_a"}},
		"tok_team_b": {Token: "tok_team_b", Name: "pi_b", Team: "team-b", Role: RoleAgent, AllowedWorkspaces: []string{"ws_b"}},
		"tok_a2":     {Token: "tok_a2", Name: "pi_a2", Team: "team-a", Role: RoleAgent, AllowedWorkspaces: []string{"ws_a2"}},
	})
	srv := &Server{nc: nc, js: js, stream: stream, auth: auth, shutdownCtx: ctx, presence: presenceState{stream: presenceStream}}
	ts := httptest.NewServer(srv.newHandler([]string{"*"}))
	defer ts.Close()

	// Unauthenticated request gets 401.
	if code, _ := doPresenceHTTP(t, http.MethodGet, ts.URL+"/api/presence", "", nil); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated /api/presence, got %d", code)
	}

	// Structured heartbeat and legacy summary heartbeat both route to AGENTS_PRESENCE only.
	for _, tc := range []struct {
		name, tok, wantSubj string
		env                 map[string]any
	}{
		{"structured", "tok_team_a", "presence.ws_a.pi_a", map[string]any{"id": "evt_hb_a1", "team": "team-a", "ws": "ws_a", "from": "pi_a", "kind": "event", "event_type": "heartbeat", "state": "idle", "summary": "runner idle heartbeat"}},
		{"legacy", "tok_team_b", "presence.ws_b.pi_b", map[string]any{"id": "evt_hb_b1", "team": "team-b", "ws": "ws_b", "from": "pi_b", "kind": "event", "state": "working", "summary": "runner working heartbeat"}},
		{"ws_a2", "tok_a2", "presence.ws_a2.pi_a2", map[string]any{"id": "evt_hb_a2", "team": "team-a", "ws": "ws_a2", "from": "pi_a2", "kind": "event", "event_type": "heartbeat", "state": "idle", "summary": "runner idle heartbeat"}},
	} {
		if code, body := doPresenceHTTP(t, http.MethodPost, ts.URL+"/api/events", tc.tok, tc.env); code != http.StatusAccepted || body["subject"] != tc.wantSubj {
			t.Fatalf("%s heartbeat failed: status=%d body=%v", tc.name, code, body)
		}
	}
	if mainInfo, err := stream.Info(ctx); err != nil || mainInfo.State.Msgs != 0 {
		t.Fatalf("expected 0 heartbeats in AGENTS_STREAM, got info=%v err=%v", mainInfo, err)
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

	for c := range presenceStream.ListConsumers(ctx).Info() {
		if c.Config.Durable != "" {
			t.Fatalf("unexpected durable consumer %q on AGENTS_PRESENCE", c.Config.Durable)
		}
	}

	// Leave goes to AGENTS_STREAM and purges the agent from AGENTS_PRESENCE.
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
		t.Fatalf("expected 2 agents after pi_a leave purge, got %d (%v)", code, body)
	}

	if hCode, hBody := doPresenceHTTP(t, http.MethodGet, ts.URL+"/healthz", "", nil); hCode != http.StatusOK || hBody["presence_stream"] != "ok" {
		t.Fatalf("unexpected /healthz: status=%d body=%v", hCode, hBody)
	}

	// Bogus stale client clock (2020) uses JetStream server receive timestamp instead.
	code, _ = doPresenceHTTP(t, http.MethodPost, ts.URL+"/api/events", "tok_team_b", map[string]any{
		"id": "evt_hb_skew", "ts": "2020-01-01T00:00:00.000Z", "team": "team-b", "ws": "ws_b",
		"from": "pi_b", "kind": "event", "event_type": "heartbeat", "state": "idle", "summary": "clock skew test",
	})
	if code != http.StatusAccepted {
		t.Fatalf("skew heartbeat failed: %d", code)
	}
	srv.presence.snapshotCache().Invalidate()
	_, body = doPresenceHTTP(t, http.MethodGet, ts.URL+"/api/presence", "tok_team_b", nil)
	skewEntry := body["agents"].([]any)[0].(map[string]any)
	if parsed, err := time.Parse("2006-01-02T15:04:05.000Z", skewEntry["ts"].(string)); err != nil || time.Since(parsed) > 10*time.Second {
		t.Fatalf("expected server receive timestamp, got %q (err=%v)", skewEntry["ts"], err)
	}

	assertPresenceRecovery(t, ctx, js, srv, ts.URL)

	// Generation guard prevents an in-flight scan from repopulating an invalidated cache.
	cache := srv.presence.snapshotCache()
	cache.Invalidate()
	_, staleGen, _ := cache.Get()
	cache.Invalidate()
	cache.StoreIfCurrent(staleGen, []api.PresenceEntry{{Team: "team-x", WS: "ws_x", Agent: "stale"}})
	if _, _, hit := cache.Get(); hit {
		t.Fatal("stale generation scan must not populate invalidated presence cache")
	}
}
