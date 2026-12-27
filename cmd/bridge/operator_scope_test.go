package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/authfile"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
)

func TestAllowedTeamsValidation(t *testing.T) {
	t.Parallel()
	// allowed_teams is operator-only; an agent token declaring it is rejected at load.
	ok := []Principal{
		{Token: "t1", Role: RoleOperator, Name: "ops", AllowedTeams: []string{"platform-team"}},
		{Token: "t2", Role: RoleAgent, Name: "agent-t2", Team: "platform-team", AllowedWorkspaces: []string{"w1"}},
	}
	for _, p := range ok {
		if err := (*authfile.Entry)(&p).Validate(); err != nil {
			t.Fatalf("expected valid principal %+v, got %v", p, err)
		}
	}
	for _, p := range []Principal{
		{Token: "t3", Role: RoleAgent, Team: "platform-team", AllowedTeams: []string{"frontend-squad"}},
		{Token: "t4", Role: RoleOperator, Name: "ops", AllowedTeams: []string{"bad team!"}},
	} {
		if err := (*authfile.Entry)(&p).Validate(); err == nil {
			t.Fatalf("expected invalid principal %+v", p)
		}
	}
}

func TestOperatorReviewScope(t *testing.T) {
	t.Parallel()
	ts, _ := startBridgeTestServer(t, testBridgeOpts{})
	// tok-board-operator is the UNSCOPED operator (no allowed_teams).
	// tok-multi-ops is the SCOPED operator (team=frontend-squad + allowed_teams=[platform-team]).
	unscopedTok := "tok-board-operator"

	// Draft in third-team: outside tok-multi-ops's allowed teams (frontend-squad,
	// platform-team) so approve/reject must be 403 for it.
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", unscopedTok,
		`{"id":"evt_scope_1","team":"third-team","to_team":"platform-team","ws":"w3","from":"a3","kind":"artifact","state":"pending_review","summary":"third team draft","delivery":"queue"}`,
		http.StatusAccepted)

	resp := doJSONReq(t, http.MethodPost, ts.URL+"/api/reviews/evt_scope_1/approve", "tok-multi-ops", `{}`)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for out-of-scope operator approve, got %d", resp.StatusCode)
	}
	resp = doJSONReq(t, http.MethodPost, ts.URL+"/api/reviews/evt_scope_1/reject", "tok-multi-ops", `{"feedback":"no"}`)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for out-of-scope operator reject, got %d", resp.StatusCode)
	}

	// Unscoped operator can still approve.
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_scope_1/approve", unscopedTok, `{}`, http.StatusAccepted)

	// Scoped operator's review list must not include third-team drafts.
	body := expectJSON(t, http.MethodGet, ts.URL+"/api/reviews", "tok-multi-ops", http.StatusOK)
	var list api.ReviewsResponse
	if err := json.Unmarshal(body, &list); err != nil {
		t.Fatalf("unmarshal reviews: %v", err)
	}
	for _, r := range list.Reviews {
		if r.Draft.Team == "third-team" {
			t.Fatalf("scoped operator must not see third-team reviews, got %+v", r)
		}
	}
}

// TestOperatorHTTPScope pins the allowed_teams scope across every remaining HTTP
// surface at once: publish, stream, presence, reviews list + approve/reject.
// platform-team (allowed); third-team must be refused or filtered everywhere.
func TestOperatorHTTPScope(t *testing.T) {
	t.Parallel()
	ts, _ := startBridgeTestServer(t, testBridgeOpts{})
	// tok-board-operator is the UNSCOPED operator (no allowed_teams).
	// tok-multi-ops is the SCOPED operator (team=frontend-squad + allowed_teams=[platform-team]).
	unscopedTok := "tok-board-operator"
	scoped := "tok-multi-ops"

	// --- publish ---
	// Out of scope: publishing as third-team is 403.
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", scoped,
		`{"id":"evt_scope_pub_bad","team":"third-team","ws":"w3","from":"a3","kind":"event","state":"idle"}`, http.StatusForbidden)
	// In scope: publishing as platform-team is accepted.
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", scoped,
		`{"id":"evt_scope_pub_ok","team":"platform-team","ws":"core_api","from":"a1","kind":"event","state":"idle"}`, http.StatusAccepted)

	// Operator (unscoped) publishes one event per team so reads can be probed.
	for _, team := range []string{"frontend-squad", "platform-team", "third-team"} {
		expectStatus(t, http.MethodPost, ts.URL+"/api/events", unscopedTok,
			`{"id":"evt_scope_`+team+`","team":"`+team+`","ws":"w_`+team+`","from":"a_`+team+`","kind":"event","state":"idle"}`,
			http.StatusAccepted)
	}
	// Heartbeats for in-memory presence.
	for _, team := range []string{"frontend-squad", "platform-team", "third-team"} {
		expectStatus(t, http.MethodPost, ts.URL+"/api/events", unscopedTok,
			`{"id":"evt_hb_`+team+`","team":"`+team+`","ws":"w_`+team+`","from":"a_`+team+`","kind":"event","event_type":"heartbeat","state":"idle"}`,
			http.StatusAccepted)
	}

	// --- stream ---
	stream := testutil.ReadSSEPath(t, ts.URL, "/api/stream?since_seq=0", scoped, 400*time.Millisecond)
	if !strings.Contains(stream, `"id":"evt_scope_platform-team"`) || !strings.Contains(stream, `"id":"evt_scope_frontend-squad"`) {
		t.Fatalf("scoped stream missing in-scope events, got:\n%s", stream)
	}
	if strings.Contains(stream, `"id":"evt_scope_third-team"`) {
		t.Fatalf("scoped stream must not contain third-team event, got:\n%s", stream)
	}

	// --- presence ---
	code, body := doPresenceHTTP(t, http.MethodGet, ts.URL+"/api/presence", scoped, nil)
	if code != http.StatusOK {
		t.Fatalf("scoped /api/presence status=%d body=%v", code, body)
	}
	agents, _ := body["agents"].([]any)
	seen := map[string]bool{}
	for _, a := range agents {
		m, _ := a.(map[string]any)
		if team, _ := m["team"].(string); team != "" {
			seen[team] = true
		}
	}
	if seen["third-team"] {
		t.Fatalf("scoped /api/presence must not include third-team, got %v", seen)
	}
	if !seen["platform-team"] || !seen["frontend-squad"] {
		t.Fatalf("scoped /api/presence missing in-scope teams, got %v", seen)
	}

	// --- reviews approve/reject ---
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", unscopedTok,
		`{"id":"evt_scope_draft","team":"third-team","to_team":"platform-team","ws":"w3","from":"a3","kind":"artifact","state":"pending_review","summary":"third draft","delivery":"queue"}`,
		http.StatusAccepted)
	resp := doJSONReq(t, http.MethodPost, ts.URL+"/api/reviews/evt_scope_draft/approve", scoped, `{}`)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 approve outside scope, got %d", resp.StatusCode)
	}
}

// TestPresenceMultiTeamScope: real HTTP /api/presence proves the allowed_teams
// scope hides third-team entries while keeping own+allowed teams.
func TestPresenceMultiTeamScope(t *testing.T) {
	t.Parallel()
	ts, _ := startBridgeTestServer(t, testBridgeOpts{})

	// tok-board-operator is the UNSCOPED operator (no allowed_teams).
	// tok-multi-ops is the SCOPED operator (team=frontend-squad + allowed_teams=[platform-team]).
	unscopedTok := "tok-board-operator"
	for _, team := range []string{"frontend-squad", "platform-team", "third-team"} {
		expectStatus(t, http.MethodPost, ts.URL+"/api/events", unscopedTok,
			`{"id":"evt_p_hb_`+team+`","team":"`+team+`","ws":"w_`+team+`","from":"a_`+team+`","kind":"event","event_type":"heartbeat","state":"idle"}`,
			http.StatusAccepted)
	}

	// Unscoped operator sees all three.
	code, body := doPresenceHTTP(t, http.MethodGet, ts.URL+"/api/presence", unscopedTok, nil)
	if code != http.StatusOK {
		t.Fatalf("unscoped presence status=%d", code)
	}
	if got := len(body["agents"].([]any)); got != 3 {
		t.Fatalf("unscoped presence want 3 agents, got %d (%v)", got, body)
	}

	// Scoped operator sees frontend-squad + platform-team only.
	code, body = doPresenceHTTP(t, http.MethodGet, ts.URL+"/api/presence", "tok-multi-ops", nil)
	if code != http.StatusOK {
		t.Fatalf("scoped presence status=%d", code)
	}
	for _, a := range body["agents"].([]any) {
		m, _ := a.(map[string]any)
		if m["team"] == "third-team" {
			t.Fatalf("scoped presence leaked third-team entry: %v", m)
		}
	}
	if got := len(body["agents"].([]any)); got != 2 {
		t.Fatalf("scoped presence want 2 agents (frontend-squad+platform-team), got %d (%v)", got, body)
	}
}

func TestOperatorWorkspaceScope(t *testing.T) {
	t.Parallel()
	auth := newAuthStore(map[string]Principal{
		"tok-ws-ops": {Token: "tok-ws-ops", Name: "ws_ops", Role: RoleOperator, AllowedWorkspaces: []string{"ws_a"}},
	})
	natsURL := startLocalNATS(t)
	nc, js, stream, err := bus.ConnectAndEnsureStream(context.Background(), natsURL, "op-ws-scope")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)
	srv := &Server{nc: nc, js: js, stream: stream, auth: auth, shutdownCtx: context.Background(), }
	ts := httptest.NewServer(srv.newHandler(nil))
	t.Cleanup(ts.Close)

	// Publishing into allowed ws_a succeeds; ws_b is forbidden.
	if err := auth.AuthorizePublish(&Principal{Name: "ws_ops", Role: RoleOperator, AllowedWorkspaces: []string{"ws_a"}}, &bus.Envelope{WS: "ws_a", From: "ws_ops", Kind: bus.KindEvent, State: bus.StateIdle}); err != nil {
		t.Fatalf("expected ws_a allowed, got %v", err)
	}
	if err := auth.AuthorizePublish(&Principal{Name: "ws_ops", Role: RoleOperator, AllowedWorkspaces: []string{"ws_a"}}, &bus.Envelope{WS: "ws_b", From: "ws_ops", Kind: bus.KindEvent, State: bus.StateIdle}); err == nil {
		t.Fatal("expected ws_b publish forbidden for ws_a-scoped operator")
	}

	// Presence snapshot hides ws_b from ws_a-scoped operator even when allowed_teams is empty.
	for _, ws := range []string{"ws_a", "ws_b"} {
		srv.presenceLeases().RenewTeamState(ws, ws, "a_"+ws, 0, bus.StateIdle, "alive")
	}
	code, body := doPresenceHTTP(t, http.MethodGet, ts.URL+"/api/presence", "tok-ws-ops", nil)
	if code != http.StatusOK {
		t.Fatalf("presence status=%d", code)
	}
	agents := body["agents"].([]any)
	if len(agents) != 1 || agents[0].(map[string]any)["ws"] != "ws_a" {
		t.Fatalf("expected only ws_a agent in presence, got %v", agents)
	}

	// StreamWSFilterSet scopes /api/stream and /api/reviews consistently when allowed_teams is empty.
	wsFilter := auth.StreamWSFilterSet(&Principal{Name: "ws_ops", Role: RoleOperator, AllowedWorkspaces: []string{"ws_a"}})
	if !envMatchesViewerScope(&bus.Envelope{Team: "t1", WS: "ws_a"}, nil, wsFilter) {
		t.Fatal("expected ws_a visible to ws_a-scoped operator")
	}
	if envMatchesViewerScope(&bus.Envelope{Team: "t2", WS: "ws_b"}, nil, wsFilter) {
		t.Fatal("expected ws_b hidden from ws_a-scoped operator")
	}
	if !envMatchesViewerScope(&bus.Envelope{Team: "t2", WS: "ws_b", ToTeam: "t1", ToWS: "ws_a", Kind: bus.KindRequest, Delivery: bus.DeliveryQueue}, map[string]bool{"t1": true}, wsFilter) {
		t.Fatal("expected delivered cross-team request to ws_a visible")
	}
	if envMatchesViewerScope(&bus.Envelope{Team: "t2", WS: "ws_b", ToTeam: "t1", ToWS: "ws_b", Kind: bus.KindRequest, Delivery: bus.DeliveryQueue}, map[string]bool{"t1": true}, wsFilter) {
		t.Fatal("expected delivered cross-team request to ws_b hidden")
	}
	if envMatchesViewerScope(&bus.Envelope{Team: "t2", WS: "ws_b", ToTeam: "t1", ToWS: "ws_a", Kind: bus.KindArtifact, State: bus.StatePendingReview, Delivery: bus.DeliveryQueue}, map[string]bool{"t1": true}, wsFilter) {
		t.Fatal("expected pending_review draft hidden from non-sender team")
	}
	// Monotonicity: empty allowed_teams must NOT hide a cross-team delivery to ws_a.
	if !envMatchesViewerScope(&bus.Envelope{Team: "t2", WS: "ws_b", ToTeam: "t1", ToWS: "ws_a", Kind: bus.KindRequest, Delivery: bus.DeliveryQueue}, nil, wsFilter) {
		t.Fatal("expected empty allowed_teams to keep ws_a cross-team delivery visible")
	}
	// HTTP /api/reviews enforces allowed_workspaces (hides ws_b draft, returns 403 on approve).
	reviewKV, err := bus.EnsureReviewKV(context.Background(), js)
	if err != nil {
		t.Fatalf("review kv: %v", err)
	}
	srv.reviewKV = reviewKV
	for _, d := range []*bus.Envelope{
		{ID: "d_ws_a", Team: "t1", ToTeam: "t2", WS: "ws_a", From: "a", Kind: bus.KindArtifact, State: bus.StatePendingReview, Summary: "a", Delivery: bus.DeliveryQueue},
		{ID: "d_ws_b", Team: "t1", ToTeam: "t2", WS: "ws_b", From: "b", Kind: bus.KindArtifact, State: bus.StatePendingReview, Summary: "b", Delivery: bus.DeliveryQueue},
	} {
		d.FillDefaults(time.Now())
		if _, err := srv.storeReviewDraft(context.Background(), d); err != nil {
			t.Fatalf("store %s: %v", d.ID, err)
		}
	}
	code, revBody := doPresenceHTTP(t, http.MethodGet, ts.URL+"/api/reviews", "tok-ws-ops", nil)
	if code != http.StatusOK || len(revBody["reviews"].([]any)) != 1 || revBody["reviews"].([]any)[0].(map[string]any)["draft_id"] != "d_ws_a" {
		t.Fatalf("expected only d_ws_a in /api/reviews, got status=%d body=%v", code, revBody)
	}
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/d_ws_b/approve", "tok-ws-ops", `{}`, http.StatusForbidden)

	// End-to-end HTTP /api/stream enforces allowed_workspaces and preserves ws_a cross-team delivery.
	for _, ev := range []*bus.Envelope{
		{ID: "sse_ws_a", Team: "t1", WS: "ws_a", From: "a", Kind: bus.KindEvent, State: bus.StateIdle, Summary: "in"},
		{ID: "sse_ws_b", Team: "t2", WS: "ws_b", From: "b", Kind: bus.KindEvent, State: bus.StateIdle, Summary: "out"},
		{ID: "sse_x_to_a", Team: "t2", WS: "ws_b", ToTeam: "t1", ToWS: "ws_a", To: "agent_a", From: "b", Kind: bus.KindRequest, Summary: "xteam", Delivery: bus.DeliveryDirect},
	} {
		if _, _, err := bus.PublishEnvelope(context.Background(), js, ev); err != nil {
			t.Fatalf("publish %s: %v", ev.ID, err)
		}
	}
	sctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	sreq, _ := http.NewRequestWithContext(sctx, http.MethodGet, ts.URL+"/api/stream?since_seq=0", nil)
	sreq.Header.Set("Authorization", "Bearer tok-ws-ops")
	sresp, err := http.DefaultClient.Do(sreq)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	defer sresp.Body.Close()
	buf := make([]byte, 8192)
	var sseOut strings.Builder
	for {
		n, rerr := sresp.Body.Read(buf)
		if n > 0 {
			sseOut.Write(buf[:n])
		}
		if rerr != nil {
			break
		}
	}
	gotSSE := sseOut.String()
	if !strings.Contains(gotSSE, `"sse_ws_a"`) || !strings.Contains(gotSSE, `"sse_x_to_a"`) || strings.Contains(gotSSE, `"sse_ws_b"`) {
		t.Fatalf("unexpected HTTP /api/stream scope output:\n%s", gotSSE)
	}
}
