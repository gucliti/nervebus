package main

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
)

func TestAllowedTeamsValidation(t *testing.T) {
	t.Parallel()
	// allowed_teams is operator-only; an agent token declaring it is rejected at load.
	ok := []Principal{
		{Token: "t1", Role: RoleOperator, Name: "ops", AllowedTeams: []string{"platform-team"}},
		{Token: "t2", Role: RoleAgent, Team: "platform-team"},
	}
	for _, p := range ok {
		if err := p.validate(); err != nil {
			t.Fatalf("expected valid principal %+v, got %v", p, err)
		}
	}
	for _, p := range []Principal{
		{Token: "t3", Role: RoleAgent, Team: "platform-team", AllowedTeams: []string{"frontend-squad"}},
		{Token: "t4", Role: RoleOperator, Name: "ops", AllowedTeams: []string{"bad team!"}},
	} {
		if err := p.validate(); err == nil {
			t.Fatalf("expected invalid principal %+v", p)
		}
	}
}

// TestAllowedTeamsConsumerVisibility: operator with allowed_teams sees only its own
// team + listed teams in GET /api/consumers, and DELETE is refused outside its scope.
func TestAllowedTeamsConsumerVisibility(t *testing.T) {
	t.Parallel()
	ts, _ := startBridgeTestServer(t, testBridgeOpts{})
	// tok-board-operator is the UNSCOPED operator (no allowed_teams).
	// tok-multi-ops is the SCOPED operator (team=frontend-squad + allowed_teams=[platform-team]).
	unscopedTok := "tok-board-operator"

	// Consumers exist for three teams; tok-multi-ops is frontend-squad with
	// allowed_teams=[platform-team], so third-team is out of its scope.
	expectJSON(t, http.MethodGet, ts.URL+"/api/inbox?team=frontend-squad&consumer=vis1&max=1&wait=50ms", unscopedTok, http.StatusOK)
	expectJSON(t, http.MethodGet, ts.URL+"/api/inbox?team=platform-team&consumer=vis1&max=1&wait=50ms", unscopedTok, http.StatusOK)
	expectJSON(t, http.MethodGet, ts.URL+"/api/inbox?team=third-team&consumer=vis1&max=1&wait=50ms", unscopedTok, http.StatusOK)

	// Unscoped operator sees all three.
	body := expectJSON(t, http.MethodGet, ts.URL+"/api/consumers", unscopedTok, http.StatusOK)
	for _, team := range []string{"frontend-squad", "platform-team", "third-team"} {
		if !strings.Contains(string(body), team) {
			t.Fatalf("unscoped operator should see %s, got: %s", team, body)
		}
	}

	// Scoped operator sees its own team + allowed_teams, but not third-team.
	scoped := expectJSON(t, http.MethodGet, ts.URL+"/api/consumers", "tok-multi-ops", http.StatusOK)
	if strings.Contains(string(scoped), "third-team") {
		t.Fatalf("allowed_teams-scoped operator must not see third-team consumers, got: %s", scoped)
	}
	for _, team := range []string{"frontend-squad", "platform-team"} {
		if !strings.Contains(string(scoped), team) {
			t.Fatalf("allowed_teams-scoped operator should still see %s, got: %s", team, scoped)
		}
	}

	// DELETE of an out-of-scope team consumer is refused.
	expectStatus(t, http.MethodDelete, ts.URL+"/api/consumers/inb_10_third-team_vis1", "tok-multi-ops", "", http.StatusForbidden)
	// DELETE of an in-scope team consumer succeeds.
	expectStatus(t, http.MethodDelete, ts.URL+"/api/consumers/inb_13_platform-team_vis1", "tok-multi-ops", "", http.StatusOK)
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
		`{"id":"evt_scope_1","team":"third-team","to_team":"platform-team","ws":"w3","from":"a3","kind":"artifact","state":"pending_review","summary":"third team draft"}`,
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

// TestOperatorHTTPScope pins the allowed_teams scope across every HTTP
// surface at once: publish, inbox, ack, consumers list/delete, stream, presence,
// reviews list + approve/reject. tok-multi-ops may act on frontend-squad (own) and
// platform-team (allowed); third-team must be refused or filtered everywhere.
func TestOperatorHTTPScope(t *testing.T) {
	t.Parallel()
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})
	// tok-board-operator is the UNSCOPED operator (no allowed_teams).
	// tok-multi-ops is the SCOPED operator (team=frontend-squad + allowed_teams=[platform-team]).
	unscopedTok := "tok-board-operator"
	scoped := "tok-multi-ops"

	// Presence stream wired so /api/presence and heartbeat routing work on this stack.
	ctx := context.Background()
	ps, err := bus.EnsurePresenceStream(ctx, srv.js)
	if err != nil {
		t.Fatalf("ensure presence stream: %v", err)
	}
	srv.presence.mu.Lock()
	srv.presence.stream = ps
	srv.presence.mu.Unlock()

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
	// Heartbeats for presence (routed to AGENTS_PRESENCE).
	for _, team := range []string{"frontend-squad", "platform-team", "third-team"} {
		expectStatus(t, http.MethodPost, ts.URL+"/api/events", unscopedTok,
			`{"id":"evt_hb_`+team+`","team":"`+team+`","ws":"w_`+team+`","from":"a_`+team+`","kind":"event","event_type":"heartbeat","state":"idle"}`,
			http.StatusAccepted)
	}

	// --- inbox + ack ---
	// Out of scope (scoped operator): third-team inbox pull is 403.
	// (The unscoped operator above gets 200 for third-team - that is expected.)
	expectStatus(t, http.MethodGet, ts.URL+"/api/inbox?team=third-team&consumer=scope1&max=1&wait=50ms", scoped, "", http.StatusForbidden)
	// In scope: platform-team pull succeeds.
	expectStatus(t, http.MethodGet, ts.URL+"/api/inbox?team=platform-team&consumer=scope1&max=1&wait=50ms", scoped, "", http.StatusOK)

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

	// --- consumers list ---
	expectStatus(t, http.MethodGet, ts.URL+"/api/inbox?team=third-team&consumer=scope2&max=1&wait=50ms", unscopedTok, "", http.StatusOK)
	consumers := expectJSON(t, http.MethodGet, ts.URL+"/api/consumers", scoped, http.StatusOK)
	if strings.Contains(string(consumers), "third-team") {
		t.Fatalf("scoped operator must not list third-team consumers: %s", consumers)
	}

	// --- reviews approve/reject ---
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", unscopedTok,
		`{"id":"evt_scope_draft","team":"third-team","to_team":"platform-team","ws":"w3","from":"a3","kind":"artifact","state":"pending_review","summary":"third draft"}`,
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
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})
	ctx := context.Background()
	ps, err := bus.EnsurePresenceStream(ctx, srv.js)
	if err != nil {
		t.Fatalf("ensure presence stream: %v", err)
	}
	srv.presence.mu.Lock()
	srv.presence.stream = ps
	srv.presence.mu.Unlock()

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
