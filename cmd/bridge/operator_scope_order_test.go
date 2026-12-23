package main

import (
	"net/http"
	"testing"
)

func TestOperatorWorkspaceScopeUnit(t *testing.T) {
	t.Parallel()
	p := &Principal{
		Token:             "t",
		Role:              RoleOperator,
		Name:              "ops",
		AllowedTeams:      []string{"platform-team"},
		AllowedWorkspaces: []string{"core_api"},
	}
	a := newAuthStore(map[string]Principal{"t": *p})

	if err := a.AuthorizeInbox(p, "", "core_api"); err != nil {
		t.Fatalf("expected allowed workspace, got %v", err)
	}
	if err := a.AuthorizeInbox(p, "", "web_ui"); err == nil {
		t.Fatal("expected forbidden for workspace outside allowed_workspaces")
	}
	if err := a.AuthorizeInbox(p, "platform-team", ""); err != nil {
		t.Fatalf("expected allowed team, got %v", err)
	}

	s := &Server{auth: a}
	if !s.canViewConsumer(p, "ws", "core_api") {
		t.Fatal("expected allowed workspace consumer visible")
	}
	if s.canViewConsumer(p, "ws", "web_ui") {
		t.Fatal("expected out-of-scope workspace consumer hidden")
	}
	if !s.canViewConsumer(p, "team", "platform-team") {
		t.Fatal("expected allowed team consumer visible")
	}
	if s.canViewConsumer(p, "team", "third-team") {
		t.Fatal("expected out-of-scope team consumer hidden")
	}
}

func TestReviewScopeOrder(t *testing.T) {
	t.Parallel()
	ts, _ := startBridgeTestServer(t, testBridgeOpts{})

	// Draft in third-team, outside tok-multi-ops scope (frontend-squad + platform-team).
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-board-operator",
		`{"id":"evt_scope_draft_1","team":"third-team","to_team":"platform-team","ws":"w3","from":"a3","kind":"artifact","state":"pending_review","summary":"third team draft"}`,
		http.StatusAccepted)

	// Unscoped operator decides it (now status is decided, not pending).
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_scope_draft_1/approve", "tok-board-operator", `{}`, http.StatusAccepted)

	// Scoped operator retrying must get 403 (out of scope) BEFORE any 409 conflict,
	// so the status of an out-of-scope draft is not leaked.
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_scope_draft_1/approve", "tok-multi-ops", `{}`, http.StatusForbidden)
}
