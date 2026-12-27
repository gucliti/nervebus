package main

import (
	"bufio"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
)

// TestObserverRouteTable walks every registered route with every method: an observer token
// reaches only the read-only routes with GET, and everything else (every write, every hub
// route) is refused with 403, or 405 where the method is not registered at all.
func TestObserverRouteTable(t *testing.T) {
	t.Parallel()
	srv, h := newSweepServer(t)
	methods := []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete}
	for _, rt := range srv.routes() {
		if rt.policy == policyPublic || rt.policy == policyEnroll {
			continue
		}
		readOnly := rt.policy == policyRead || rt.policy == policyMetrics || rt.policy == policyAny
		for _, m := range methods {
			path := rt.probePath
			if rt.pattern == "GET /api/stream" {
				path = "/api/stream?since_seq=bad" // answers 400 once past auth, never opens the tail
			}
			code := sendSweepReq(h, m, path, "tok_obs").Code
			switch {
			case m == rt.method && readOnly:
				if code == http.StatusUnauthorized || code == http.StatusForbidden {
					t.Errorf("%s %s: observer refused with %d, want a read route", m, rt.pattern, code)
				}
			case m == rt.method:
				if code != http.StatusForbidden {
					t.Errorf("%s %s: observer got %d, want 403", m, rt.pattern, code)
				}
			default:
				if code != http.StatusForbidden && code != http.StatusMethodNotAllowed {
					t.Errorf("%s %s: observer got %d, want 403 or 405", m, rt.pattern, code)
				}
			}
			if m != http.MethodGet && code >= 200 && code < 300 {
				t.Errorf("%s %s: observer got success %d on a write method", m, rt.pattern, code)
			}
		}
		// A read policy on a write method would silently open it to observers.
		if readOnly && rt.method != http.MethodGet {
			t.Errorf("%s: read-only policy on a %s route", rt.pattern, rt.method)
		}
	}
}

func TestObserverFilterSets(t *testing.T) {
	t.Parallel()
	a := newAuthStore(map[string]Principal{})
	obs := func(teams, ws []string) *Principal {
		return &Principal{Token: "o", Name: "w", Role: RoleObserver, AllowedTeams: teams, AllowedWorkspaces: ws}
	}
	if got := a.StreamTeamFilterSet(obs([]string{"t1", "t2"}, []string{"w"})); len(got) != 2 || !got["t1"] || !got["t2"] {
		t.Fatalf("team set = %v", got)
	}
	if got := a.StreamTeamFilterSet(obs([]string{"*"}, []string{"w"})); got != nil {
		t.Fatalf(`"*" must be unscoped, got %v`, got)
	}
	// An observer's own (empty) team is never added, so an empty team name matches nothing.
	if teamAllowed(a.StreamTeamFilterSet(obs([]string{"t1"}, []string{"w"})), "") {
		t.Fatal("observer must not see team-less records")
	}
	if got := a.StreamWSFilterSet(obs([]string{"t1"}, []string{"w1", "w2"})); len(got) != 2 || !got["w1"] {
		t.Fatalf("workspace set = %v", got)
	}
	if got := a.StreamWSFilterSet(obs([]string{"t1"}, []string{"*"})); got != nil {
		t.Fatalf(`"*" workspace must be unscoped, got %v`, got)
	}
	// An empty list can never widen access for a non-operator, even if validation were bypassed.
	if got := a.StreamWSFilterSet(obs([]string{"t1"}, nil)); got == nil || len(got) != 0 {
		t.Fatalf("empty observer workspace list must see nothing, got %v", got)
	}
	if got := a.StreamTeamFilterSet(obs(nil, []string{"w"})); got == nil || len(got) != 0 {
		t.Fatalf("empty observer team list must see nothing, got %v", got)
	}
	// Roles outside agent/operator/observer have no write scope.
	odd := &Principal{Token: "x", Role: "root", AllowedWorkspaces: []string{"*"}}
	if odd.allowsWorkspace("w") || a.AuthorizeRead(odd) == nil {
		t.Fatal("an unknown role must have no access")
	}
	if a.AuthorizePublish(obs([]string{"*"}, []string{"*"}), &bus.Envelope{}) == nil {
		t.Fatal("an observer must not publish")
	}
}

// TestObserverScope: presence is cut to allowed_teams x allowed_workspaces, the observer
// cannot join the hub, and a reload that narrows or drops its token ends its SSE stream.
func TestObserverScope(t *testing.T) {
	t.Parallel()
	tokens, agents := makeHubTokens([]string{"team-a", "team-b"}, 1)
	tokens["tok-obs-a"] = Principal{Token: "tok-obs-a", Name: "watch_a", Role: RoleObserver, AllowedTeams: []string{"team-a"}, AllowedWorkspaces: []string{"*"}}
	tokens["tok-obs-all"] = Principal{Token: "tok-obs-all", Name: "watch_all", Role: RoleObserver, AllowedTeams: []string{"*"}, AllowedWorkspaces: []string{"*"}}
	tokens["tok-obs-ws"] = Principal{Token: "tok-obs-ws", Name: "watch_ws", Role: RoleObserver, AllowedTeams: []string{"*"}, AllowedWorkspaces: []string{"other_ws"}}
	st := startHubTest(t, hubTestOpts{tokens: tokens, agents: agents, durable: "obs-scope"})
	for _, a := range agents {
		openHubStream(t, st.ts.URL, a.token)
	}
	teamsSeen := func(tok string) []string {
		resp := doJSONReq(t, http.MethodGet, st.ts.URL+"/api/presence", tok, "")
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("presence with %s = %d", tok, resp.StatusCode)
		}
		var body api.PresenceResponse
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		var teams []string
		for _, e := range body.Agents {
			teams = append(teams, e.Team)
		}
		slices.Sort(teams)
		return teams
	}
	if got := teamsSeen("tok-obs-a"); !slices.Equal(got, []string{"team-a"}) {
		t.Fatalf("team-a observer saw %v", got)
	}
	if got := teamsSeen("tok-obs-all"); !slices.Equal(got, []string{"team-a", "team-b"}) {
		t.Fatalf(`"*" observer saw %v`, got)
	}
	if got := teamsSeen("tok-obs-ws"); len(got) != 0 {
		t.Fatalf("observer outside every workspace saw %v", got)
	}

	// Observers never become hub agents and publish nothing.
	for _, tc := range []struct{ method, path string }{
		{http.MethodPost, "/hub/join"}, {http.MethodGet, "/hub/agent"}, {http.MethodPost, "/api/events"}, {http.MethodGet, "/hub/stats"},
	} {
		resp := doJSONReq(t, tc.method, st.ts.URL+tc.path, "tok-obs-all", `{}`)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("observer %s %s = %d, want 403", tc.method, tc.path, resp.StatusCode)
		}
	}
	for _, e := range st.srv.presenceLeases().snapshot() {
		if e.Agent == "watch_all" {
			t.Fatal("observer got a presence lease")
		}
	}

	// /metrics is global aggregate data: an observer may read it, with no CORS header.
	mreq, _ := http.NewRequest(http.MethodGet, st.ts.URL+"/metrics", nil)
	mreq.Header.Set("Authorization", "Bearer tok-obs-a")
	mreq.Header.Set("Origin", "http://127.0.0.1:5173")
	mresp, err := http.DefaultClient.Do(mreq)
	if err != nil {
		t.Fatal(err)
	}
	_ = mresp.Body.Close()
	if mresp.StatusCode != http.StatusOK || mresp.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("observer /metrics = %d ACAO=%q, want 200 and none", mresp.StatusCode, mresp.Header.Get("Access-Control-Allow-Origin"))
	}

	// whoami reports the role and scope.
	resp := doJSONReq(t, http.MethodGet, st.ts.URL+"/api/whoami", "tok-obs-a", "")
	var who api.WhoAmIResponse
	if err := json.NewDecoder(resp.Body).Decode(&who); err != nil || who.Role != RoleObserver || !slices.Equal(who.AllowedTeams, []string{"team-a"}) {
		t.Fatalf("whoami = %+v err=%v", who, err)
	}
	_ = resp.Body.Close()

	// SSE: a reload that narrows the observer's scope ends its stream.
	req, _ := http.NewRequest(http.MethodGet, st.ts.URL+"/api/stream?last_n=1", nil)
	req.Header.Set("Authorization", "Bearer tok-obs-a")
	sse, err := http.DefaultClient.Do(req)
	if err != nil || sse.StatusCode != http.StatusOK {
		t.Fatalf("observer sse: %v", err)
	}
	t.Cleanup(func() { _ = sse.Body.Close() })
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		_, _ = io.Copy(io.Discard, bufio.NewReader(sse.Body))
	}()
	testutil.WaitUntil(t, 2*time.Second, "observer SSE tracked", func() bool {
		n := 0
		st.srv.authSessions.Range(func(_, _ any) bool { n++; return true })
		return n >= 1
	})
	narrowed := tokens["tok-obs-a"]
	narrowed.AllowedTeams = []string{"team-b"}
	cp := map[string]Principal{}
	for k, v := range tokens {
		cp[k] = v
	}
	cp["tok-obs-a"] = narrowed
	setTokens(st.srv, cp)
	st.srv.applyAuthReload()
	select {
	case <-ended:
	case <-time.After(2 * time.Second):
		t.Fatal("observer SSE outlived a scope change")
	}
}
