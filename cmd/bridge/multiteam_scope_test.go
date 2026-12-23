package main

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/testutil"
)

func TestStreamTeamFilterSet(t *testing.T) {
	t.Parallel()
	auth, err := LoadAuthFile("../../auth.example.json")
	if err != nil {
		t.Fatalf("load auth: %v", err)
	}
	agent := &Principal{Token: "tok-frontend-agent", Team: "frontend-squad", Role: RoleAgent}
	ops := &Principal{Token: "tok-board-operator", Name: "human_ops", Team: "frontend-squad", Role: RoleOperator}
	multi := &Principal{Token: "tok-multi-ops", Name: "multi_ops", Team: "frontend-squad", AllowedTeams: []string{"platform-team"}, Role: RoleOperator}

	// Agent is always scoped to its own team.
	if set := auth.StreamTeamFilterSet(agent); len(set) != 1 || !set["frontend-squad"] {
		t.Fatalf("agent scope = %v, want only frontend-squad", set)
	}
	// Operator without allowed_teams is unscoped.
	if set := auth.StreamTeamFilterSet(ops); set != nil {
		t.Fatalf("plain operator scope = %v, want nil (unscoped)", set)
	}
	// Operator with allowed_teams is scoped to own team + listed teams.
	if set := auth.StreamTeamFilterSet(multi); len(set) != 2 || !set["frontend-squad"] || !set["platform-team"] {
		t.Fatalf("multi operator scope = %v, want frontend-squad + platform-team", set)
	}
	// Disabled store is unscoped for everyone.
	disabled := NewDisabledAuth()
	if set := disabled.StreamTeamFilterSet(agent); set != nil {
		t.Fatalf("disabled store scope = %v, want nil", set)
	}
}

func TestSSEMultiTeamScope(t *testing.T) {
	t.Parallel()
	ts, _ := startBridgeTestServer(t, testBridgeOpts{})
	const opTok = "tok-board-operator"

	// Three teams emit one event each.
	for _, team := range []string{"frontend-squad", "platform-team", "third-team"} {
		body := `{"id":"evt_mt_` + team + `","team":"` + team + `","ws":"w","from":"a","kind":"event","state":"idle"}`
		expectStatus(t, http.MethodPost, ts.URL+"/api/events", opTok, body, http.StatusAccepted)
	}

	// Plain operator (unscoped) sees all three.
	all := testutil.ReadSSEPath(t, ts.URL, "/api/stream?since_seq=0", opTok, 400*time.Millisecond)
	for _, team := range []string{"frontend-squad", "platform-team", "third-team"} {
		if !strings.Contains(all, `"id":"evt_mt_`+team+`"`) {
			t.Fatalf("unscoped operator missing %s, got:\n%s", team, all)
		}
	}

	// Multi-team operator (frontend-squad + platform-team) sees those two, NOT third-team.
	scoped := testutil.ReadSSEPath(t, ts.URL, "/api/stream?since_seq=0", "tok-multi-ops", 400*time.Millisecond)
	if !strings.Contains(scoped, `"id":"evt_mt_frontend-squad"`) || !strings.Contains(scoped, `"id":"evt_mt_platform-team"`) {
		t.Fatalf("multi-ops missing allowed teams, got:\n%s", scoped)
	}
	if strings.Contains(scoped, `"id":"evt_mt_third-team"`) {
		t.Fatalf("multi-ops must not see third-team, got:\n%s", scoped)
	}
}
