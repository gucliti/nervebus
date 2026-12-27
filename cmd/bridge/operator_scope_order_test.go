package main

import (
	"net/http"
	"testing"
)

func TestReviewScopeOrder(t *testing.T) {
	t.Parallel()
	ts, _ := startBridgeTestServer(t, testBridgeOpts{})

	// Draft in third-team, outside tok-multi-ops scope (frontend-squad + platform-team).
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-board-operator",
		`{"id":"evt_scope_draft_1","team":"third-team","to_team":"platform-team","ws":"w3","from":"a3","kind":"artifact","state":"pending_review","summary":"third team draft","delivery":"queue"}`,
		http.StatusAccepted)

	// Unscoped operator decides it (now status is decided, not pending).
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_scope_draft_1/approve", "tok-board-operator", `{}`, http.StatusAccepted)

	// Scoped operator retrying must get 403 (out of scope) BEFORE any 409 conflict,
	// so the status of an out-of-scope draft is not leaked.
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_scope_draft_1/approve", "tok-multi-ops", `{}`, http.StatusForbidden)
}
