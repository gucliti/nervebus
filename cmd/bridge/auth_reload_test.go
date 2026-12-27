package main

import (
	"bufio"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
)

// setTokens swaps the active token map the way a successful reload does.
func setTokens(srv *Server, tokens map[string]Principal) {
	cp := maps.Clone(tokens)
	srv.auth.tokens.Store(&cp)
}

func without(tokens map[string]Principal, drop string) map[string]Principal {
	cp := maps.Clone(tokens)
	delete(cp, drop)
	return cp
}

// streamEnds reports whether the hub stream stops yielding frames within d.
func streamEnds(s *hubStream, d time.Duration) bool {
	done := make(chan struct{})
	go func() {
		for {
			if _, err := s.st.Next(); err != nil {
				close(done)
				return
			}
		}
	}()
	select {
	case <-done:
		return true
	case <-time.After(d):
		return false
	}
}

func presentAgent(t *testing.T, st *hubTestStack, name string) bool {
	t.Helper()
	for _, e := range st.srv.presenceLeases().snapshot() {
		if e.Agent == name {
			return true
		}
	}
	return false
}

// TestAuthRevokeEndsHub (T1): removing a token ends its hub stream, releases its lease and
// queue ownership to a teammate, and fails its next ack with 401.
func TestAuthRevokeEndsHub(t *testing.T) {
	t.Parallel()
	tokens, agents := makeHubTokens([]string{"team-a"}, 2)
	st := startHubTest(t, hubTestOpts{tokens: tokens, agents: agents, durable: "auth-revoke", goneTimeout: 300 * time.Millisecond})
	s0 := openHubStream(t, st.ts.URL, agents[0].token)
	publishMail(t, st, bus.DeliveryQueue, "evt_rv_q")
	if f := nextHubFrame(t, s0, 5*time.Second); f.ID != "evt_rv_q" {
		t.Fatalf("first frame = %+v", f)
	}
	s1 := openHubStream(t, st.ts.URL, agents[1].token)

	setTokens(st.srv, without(tokens, agents[0].token))
	start := time.Now()
	if n := st.srv.applyAuthReload().total(); n != 1 {
		t.Fatalf("applyAuthReload kicked %d sessions, want 1", n)
	}
	if !streamEnds(s0, time.Second) {
		t.Fatal("revoked agent's stream stayed open")
	}
	t.Logf("stream ended %s after reload", time.Since(start))
	// An auth kick is counted as kicked, never as an explicit leave.
	testutil.WaitUntil(t, 3*time.Second, "kicked close counted", func() bool { return hubClosedCount(t, st.ts.URL, "kicked") == 1 })
	if n := hubClosedCount(t, st.ts.URL, "left"); n != 0 {
		t.Fatalf("auth kick counted as left %d times", n)
	}
	if presentAgent(t, st, agents[0].name) {
		t.Fatal("revoked agent is still present")
	}
	if !presentAgent(t, st, agents[1].name) {
		t.Fatal("the other agent must stay present")
	}
	f := nextHubFrame(t, s1, 5*time.Second)
	if f.ID != "evt_rv_q" || !f.Reassigned {
		t.Fatalf("teammate frame = %+v, want evt_rv_q reassigned", f)
	}
	resp := doJSONReq(t, http.MethodPost, st.ts.URL+"/hub/ack", agents[0].token, `["evt_rv_q"]`)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("ack with the revoked token = %d, want 401", resp.StatusCode)
	}
}

// TestAuthUnchangedKeepsHub (T2): a reload that keeps the token and its scope ends nothing.
func TestAuthUnchangedKeepsHub(t *testing.T) {
	t.Parallel()
	tokens, agents := makeHubTokens([]string{"team-a"}, 1)
	st := startHubTest(t, hubTestOpts{tokens: tokens, agents: agents, durable: "auth-same"})
	s0 := openHubStream(t, st.ts.URL, agents[0].token)
	setTokens(st.srv, tokens)
	if n := st.srv.applyAuthReload().total(); n != 0 {
		t.Fatalf("unchanged reload kicked %d sessions", n)
	}
	publishMail(t, st, bus.DeliveryQueue, "evt_same_q")
	if f := nextHubFrame(t, s0, 3*time.Second); f.ID != "evt_same_q" {
		t.Fatalf("frame after reload = %+v", f)
	}
}

// TestAuthScopeEndsHub (T3): a changed workspace scope ends the stream.
func TestAuthScopeEndsHub(t *testing.T) {
	t.Parallel()
	tokens, agents := makeHubTokens([]string{"team-a"}, 1)
	st := startHubTest(t, hubTestOpts{tokens: tokens, agents: agents, durable: "auth-scope"})
	s0 := openHubStream(t, st.ts.URL, agents[0].token)
	narrowed := map[string]Principal{}
	for k, v := range tokens {
		narrowed[k] = v
	}
	p := narrowed[agents[0].token]
	p.AllowedWorkspaces = []string{"other_ws"}
	narrowed[agents[0].token] = p
	setTokens(st.srv, narrowed)
	st.srv.applyAuthReload()
	if !streamEnds(s0, time.Second) {
		t.Fatal("stream outlived a changed workspace scope")
	}
}

// TestAuthBadReload (T4): an unparseable file keeps the old tokens and ends
// nothing; a good file that drops the token does end the stream.
func TestAuthBadReload(t *testing.T) {
	t.Parallel()
	tokens, agents := makeHubTokens([]string{"team-a"}, 1)
	st := startHubTest(t, hubTestOpts{tokens: tokens, agents: agents, durable: "auth-bad"})
	s0 := openHubStream(t, st.ts.URL, agents[0].token)
	path := filepath.Join(t.TempDir(), "auth.json")
	if err := os.WriteFile(path, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if reloadAuth(st.srv.auth, authSource{file: path}, "test", st.srv.applyAuthReload) {
		t.Fatal("a bad file must report failure")
	}
	if streamEnds(s0, 500*time.Millisecond) {
		t.Fatal("a failed reload ended the stream")
	}
	good := `[{"token":"tok-op","name":"human_op","team":"team-a","allowed_workspaces":["*"],"role":"operator"}]`
	if err := os.WriteFile(path, []byte(good), 0o600); err != nil {
		t.Fatal(err)
	}
	if !reloadAuth(st.srv.auth, authSource{file: path}, "test", st.srv.applyAuthReload) {
		t.Fatal("a good file must reload")
	}
}

// TestAuthRevokeEndsSSE (T5): removing a Board token ends its SSE stream; an unchanged
// token keeps receiving frames.
func TestAuthRevokeEndsSSE(t *testing.T) {
	t.Parallel()
	tokens, agents := makeHubTokens([]string{"team-a"}, 1)
	for _, n := range []string{"tok-b", "tok-c"} {
		tokens[n] = Principal{Token: n, Name: "op_" + n[4:], Role: RoleOperator, Team: "team-a", AllowedWorkspaces: []string{"*"}}
	}
	st := startHubTest(t, hubTestOpts{tokens: tokens, agents: agents, durable: "auth-sse"})
	scanErrs := make(chan error, 2)
	open := func(tok string) (<-chan string, <-chan struct{}) {
		lines, ended := make(chan string, 64), make(chan struct{})
		req, _ := http.NewRequest(http.MethodGet, st.ts.URL+"/api/stream?last_n=1", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("open sse %s: %v", tok, err)
		}
		t.Cleanup(func() { _ = resp.Body.Close() })
		go func() {
			defer close(ended)
			sc := bufio.NewScanner(resp.Body)
			for sc.Scan() {
				select {
				case lines <- sc.Text():
				default:
				}
			}
			scanErrs <- sc.Err()
		}()
		return lines, ended
	}
	_, endB := open("tok-b")
	linesC, endC := open("tok-c")
	testutil.WaitUntil(t, 2*time.Second, "both SSE sessions tracked", func() bool {
		n := 0
		st.srv.authSessions.Range(func(_, _ any) bool { n++; return true })
		return n == 2
	})

	setTokens(st.srv, without(tokens, "tok-b"))
	st.srv.applyAuthReload()
	select {
	case <-endB:
	case <-time.After(time.Second):
		t.Fatal("revoked SSE stream stayed open")
	}
	if err := <-scanErrs; err != nil {
		t.Fatalf("kicked SSE stream did not end cleanly: %v", err)
	}
	publishMail(t, st, bus.DeliveryQueue, "evt_sse_q")
	deadline := time.After(3 * time.Second)
	for got := false; !got; {
		select {
		case l := <-linesC:
			got = strings.Contains(l, "evt_sse_q")
		case <-endC:
			t.Fatal("unchanged SSE stream was ended")
		case <-deadline:
			t.Fatal("unchanged SSE stream got no frame")
		}
	}
}

// TestAuthStaleSession (F2): a lingering session bound to an older stream generation must
// not close or release the stream that replaced it when a reload revokes its token.
func TestAuthStaleSession(t *testing.T) {
	t.Parallel()
	tokens, agents := makeHubTokens([]string{"team-a"}, 1)
	st := startHubTest(t, hubTestOpts{tokens: tokens, agents: agents, durable: "auth-stale"})
	ag := agents[0]
	key := ag.team + "." + ag.ws + "." + ag.name
	gen := func() int {
		a := st.hub.get(key)
		a.mu.Lock()
		defer a.mu.Unlock()
		return a.gen
	}
	_ = openHubStream(t, st.ts.URL, ag.token)
	oldGen := gen()
	live := openHubStream(t, st.ts.URL, ag.token) // replaces the first stream
	if gen() == oldGen {
		t.Fatal("second stream did not replace the first")
	}
	st.srv.trackAuthSession(&Principal{Token: "tok-gone", Name: ag.name, Team: ag.team, Role: RoleAgent, AllowedWorkspaces: []string{ag.ws}}, sessionHub,
		st.srv.hubStreamKick(ag.team, ag.ws, ag.name, oldGen))

	if n := st.srv.applyAuthReload().total(); n != 1 {
		t.Fatalf("applyAuthReload kicked %d, want only the stale session", n)
	}
	if streamEnds(live, 500*time.Millisecond) {
		t.Fatal("a stale session closed the replacement stream")
	}
	if !presentAgent(t, st, ag.name) {
		t.Fatal("a stale session released the replacement stream's lease")
	}
	// The current generation's own kick does end it.
	st.srv.hubStreamKick(ag.team, ag.ws, ag.name, gen())()
	if presentAgent(t, st, ag.name) {
		t.Fatal("kick for the current generation left the lease")
	}
}
