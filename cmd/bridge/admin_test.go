package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/authfile"
	"github.com/gucliti/nervebus/internal/testutil"
)

const (
	tokAdmin = "tok-admin"
	tokObs   = "tok-obs-kv"
)

type kvStack struct {
	*hubTestStack
	k      *kvAuth
	tokens map[string]Principal
}

// startKVStack runs a bridge whose principals live in the auth KV, seeded from a file that
// holds the hub test tokens plus one admin and one observer.
func startKVStack(t *testing.T, teams ...string) *kvStack {
	t.Helper()
	tokens, agents := makeHubTokens(teams, 1)
	tokens[tokAdmin] = Principal{Token: tokAdmin, Name: "root", Role: RoleAdmin}
	tokens[tokObs] = Principal{Token: tokObs, Name: "watch", Role: RoleObserver, AllowedTeams: []string{"*"}, AllowedWorkspaces: []string{"*"}}
	st := startHubTest(t, hubTestOpts{tokens: tokens, agents: agents, durable: "kv-" + strings.ReplaceAll(t.Name(), "/", "_")})
	var entries []authfile.Entry
	for _, p := range tokens {
		entries = append(entries, authfile.Entry(p))
	}
	seed := filepath.Join(t.TempDir(), "seed.json")
	writeEntries(t, seed, entries...)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	k, err := startKVAuth(ctx, st.srv.js, st.srv.auth, authSource{file: seed}, st.srv.applyAuthReload)
	if err != nil {
		t.Fatalf("start kv auth: %v", err)
	}
	st.srv.admin.kv = k
	return &kvStack{hubTestStack: st, k: k, tokens: tokens}
}

func (s *kvStack) call(t *testing.T, method, path, tok, body string) (int, []byte, http.Header) {
	t.Helper()
	req, err := http.NewRequest(method, s.ts.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	req.Header.Set("Origin", "http://127.0.0.1:5173")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, raw, resp.Header
}

func (s *kvStack) mustCode(t *testing.T, role, name, team string, ws ...string) (code, id string) {
	t.Helper()
	req := api.AdminEnrollmentRequest{Role: role, Name: name, Team: team, AllowedWorkspaces: ws}
	if role == RoleObserver {
		req.AllowedTeams = []string{"*"}
	}
	body, _ := json.Marshal(req)
	status, raw, _ := s.call(t, http.MethodPost, "/api/admin/enrollments", tokAdmin, string(body))
	var out api.AdminEnrollmentCreated
	if status != http.StatusCreated || json.Unmarshal(raw, &out) != nil || !strings.HasPrefix(out.Code, authfile.EnrollPrefix) {
		t.Fatalf("create enrollment: %d %s", status, raw)
	}
	return out.Code, out.ID
}

func (s *kvStack) entryID(t *testing.T, tok string) string {
	t.Helper()
	return authfile.EntryID(tok)
}

// TestAdminRouteMatrix: admin reaches the control plane, whoami and healthz only; every
// other role is refused on the control plane; and every data route refuses the admin.
func TestAdminRouteMatrix(t *testing.T) {
	t.Parallel()
	s := startKVStack(t, "team-a")
	agentTok, opTok := "tok-team-a-0", "tok-op"
	for _, rt := range s.srv.routes() {
		path := rt.probePath
		if rt.pattern == "GET /api/stream" {
			path = "/api/stream?since_seq=bad"
		}
		switch rt.policy {
		case policyAdmin:
			for _, tok := range []string{agentTok, opTok, tokObs} {
				if code, _, _ := s.call(t, rt.method, path, tok, `{}`); code != http.StatusForbidden {
					t.Errorf("%s with %s = %d, want 403", rt.pattern, tok, code)
				}
			}
			if code, _, _ := s.call(t, rt.method, path, tokAdmin, `{}`); code == http.StatusForbidden || code == http.StatusUnauthorized {
				t.Errorf("%s refused its admin: %d", rt.pattern, code)
			}
		case policyPublic, policyAny, policyEnroll:
		default:
			if code, _, _ := s.call(t, rt.method, path, tokAdmin, `{}`); code != http.StatusForbidden {
				t.Errorf("%s with admin = %d, want 403", rt.pattern, code)
			}
		}
	}
	for _, path := range []string{"/api/whoami", "/healthz"} {
		code, raw, _ := s.call(t, http.MethodGet, path, tokAdmin, "")
		if code != http.StatusOK || !strings.Contains(string(raw), `"auth_source":"kv"`) {
			t.Errorf("%s as admin = %d %s", path, code, raw)
		}
	}
	if code, raw, _ := s.call(t, http.MethodGet, "/api/whoami", tokAdmin, ""); !strings.Contains(string(raw), `"role":"admin"`) {
		t.Errorf("whoami role: %d %s", code, raw)
	}
}

// TestAdminResponseHygiene: control-plane responses are uncacheable, carry no CORS header
// and never hold a token or code hash in a listing.
func TestAdminResponseHygiene(t *testing.T) {
	t.Parallel()
	s := startKVStack(t, "team-a")
	s.mustCode(t, RoleAgent, "newbie", "team-a", "ws")
	for _, path := range []string{"/api/admin/entries", "/api/admin/enrollments"} {
		code, raw, h := s.call(t, http.MethodGet, path, tokAdmin, "")
		if code != http.StatusOK || h.Get("Cache-Control") != "no-store" || h.Get("Access-Control-Allow-Origin") != "" {
			t.Fatalf("%s: %d cache=%q acao=%q", path, code, h.Get("Cache-Control"), h.Get("Access-Control-Allow-Origin"))
		}
		for tok := range s.tokens {
			if strings.Contains(string(raw), tok) {
				t.Fatalf("%s leaks token %s: %s", path, tok, raw)
			}
		}
		if strings.Contains(string(raw), "code_hash") || strings.Contains(string(raw), authfile.EnrollPrefix) {
			t.Fatalf("%s leaks code material: %s", path, raw)
		}
	}
	if code, _, h := s.call(t, http.MethodOptions, "/api/admin/entries", "", ""); h.Get("Access-Control-Allow-Origin") != "" || code < 400 {
		t.Fatalf("preflight to the control plane: %d acao=%q", code, h.Get("Access-Control-Allow-Origin"))
	}
}

func TestAdminEntriesLifecycle(t *testing.T) {
	t.Parallel()
	s := startKVStack(t, "team-a")
	code, raw, _ := s.call(t, http.MethodPost, "/api/admin/entries", tokAdmin, `{"role":"agent","name":"fresh","team":"team-a","allowed_workspaces":["ws"]}`)
	var made api.AdminEntryCreated
	if code != http.StatusCreated || json.Unmarshal(raw, &made) != nil || !strings.HasPrefix(made.Token, "nb_") {
		t.Fatalf("create: %d %s", code, raw)
	}
	if made.ID != authfile.EntryID(made.Token) {
		t.Fatalf("id is not derived from the token: %+v", made)
	}
	if c, _, _ := s.call(t, http.MethodGet, "/api/whoami", made.Token, ""); c != http.StatusOK {
		t.Fatalf("new token rejected: %d", c)
	}
	for name, body := range map[string]string{
		"admin with scope":   `{"role":"admin","name":"x","team":"team-a"}`,
		"human admin":        `{"role":"admin","name":"human_x"}`,
		"unknown field":      `{"role":"observer","name":"o","allowed_teams":["*"],"allowed_workspaces":["*"],"token":"mine"}`,
		"reserved inbox ws":  `{"role":"agent","name":"r1","team":"team-a","allowed_workspaces":["inbox"]}`,
		"reserved bcast ws":  `{"role":"agent","name":"r2","team":"team-a","allowed_workspaces":["bcast"]}`,
		"reserved direct ws": `{"role":"observer","name":"r3","allowed_teams":["*"],"allowed_workspaces":["direct"]}`,
		"trailing garbage":   `{"role":"observer","name":"trail_tmp","allowed_teams":["*"],"allowed_workspaces":["*"]} GARBAGE`,
		"second json value":  `{"role":"observer","name":"trail_tmp2","allowed_teams":["*"],"allowed_workspaces":["*"]}{"x":1}`,
	} {
		if c, _, _ := s.call(t, http.MethodPost, "/api/admin/entries", tokAdmin, body); c != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400", name, c)
		}
	}
	if _, raw, _ := s.call(t, http.MethodGet, "/api/admin/entries", tokAdmin, ""); strings.Contains(string(raw), "trail_tmp") {
		t.Fatalf("trailing body must not create an entry: %s", raw)
	}
	if c, raw, _ := s.call(t, http.MethodPost, "/api/admin/enrollments", tokAdmin, `{"role":"observer","name":"trail_enr","allowed_teams":["*"],"allowed_workspaces":["*"]} GARBAGE`); c != http.StatusBadRequest {
		t.Errorf("enrollment trailing garbage: status %d body %s, want 400", c, raw)
	}
	if _, raw, _ := s.call(t, http.MethodGet, "/api/admin/enrollments", tokAdmin, ""); strings.Contains(string(raw), "trail_enr") {
		t.Fatalf("trailing enrollment body must not create an enrollment: %s", raw)
	}
	if c, raw, _ := s.call(t, http.MethodPost, "/api/admin/entries", tokAdmin, `{"role":"agent","name":"fresh","team":"team-a","allowed_workspaces":["ws"]}`); c != http.StatusConflict || !strings.Contains(string(raw), "already defined") {
		t.Errorf("duplicate identity: status %d body %s, want 409 conflict", c, raw)
	}
	if c, _, _ := s.call(t, http.MethodDelete, "/api/admin/entries/"+made.ID, tokAdmin, ""); c != http.StatusNoContent {
		t.Fatalf("delete: %d", c)
	}
	if c, _, _ := s.call(t, http.MethodGet, "/api/whoami", made.Token, ""); c != http.StatusUnauthorized {
		t.Fatalf("deleted token still valid: %d", c)
	}
	if c, _, _ := s.call(t, http.MethodDelete, "/api/admin/entries/"+made.ID, tokAdmin, ""); c != http.StatusNotFound {
		t.Fatalf("second delete: %d, want 404", c)
	}
}

func TestAdminLastAdminProtected(t *testing.T) {
	t.Parallel()
	s := startKVStack(t, "team-a")
	rootID := s.entryID(t, tokAdmin)
	if c, _, _ := s.call(t, http.MethodDelete, "/api/admin/entries/"+rootID, tokAdmin, ""); c != http.StatusConflict {
		t.Fatalf("deleting the last admin: %d, want 409", c)
	}
	_, raw, _ := s.call(t, http.MethodPost, "/api/admin/entries", tokAdmin, `{"role":"admin","name":"second"}`)
	var second api.AdminEntryCreated
	if err := json.Unmarshal(raw, &second); err != nil || second.Token == "" {
		t.Fatalf("second admin: %s", raw)
	}
	if c, _, _ := s.call(t, http.MethodDelete, "/api/admin/entries/"+rootID, second.Token, ""); c != http.StatusNoContent {
		t.Fatalf("deleting one of two admins: %d", c)
	}
	if c, _, _ := s.call(t, http.MethodGet, "/api/admin/entries", tokAdmin, ""); c != http.StatusUnauthorized {
		t.Fatalf("a removed admin must lose access at once: %d", c)
	}
	if c, _, _ := s.call(t, http.MethodDelete, "/api/admin/entries/"+authfile.EntryID(second.Token), second.Token, ""); c != http.StatusConflict {
		t.Fatalf("the remaining admin deleted itself: %d, want 409", c)
	}
}

// TestAdminRevokeKicksStream: removing an agent through the API ends its open hub stream.
func TestAdminRevokeKicksStream(t *testing.T) {
	t.Parallel()
	s := startKVStack(t, "team-a")
	agent := s.agents[0]
	stream := openHubStream(t, s.ts.URL, agent.token)
	if c, _, _ := s.call(t, http.MethodDelete, "/api/admin/entries/"+authfile.EntryID(agent.token), tokAdmin, ""); c != http.StatusNoContent {
		t.Fatalf("delete agent: %d", c)
	}
	if !streamEnds(stream, 2*time.Second) {
		t.Fatal("the revoked agent's stream stayed open")
	}
}

// TestKVCASConflict: a write based on a stale revision loses with 409 semantics, and a retry
// re-reads and succeeds.
func TestKVCASConflict(t *testing.T) {
	t.Parallel()
	s := startKVStack(t, "team-a")
	other := newKVAuth(s.k.kv, NewDisabledAuth(), nil)
	add := func(name string) func(*authfile.Document) error {
		return func(d *authfile.Document) error {
			d.Entries = append(d.Entries, authfile.Entry{Token: "tok-" + name, Name: name, Role: RoleObserver, AllowedTeams: []string{"*"}, AllowedWorkspaces: []string{"*"}})
			return nil
		}
	}
	raced, round := false, 0
	race := func(d *authfile.Document) error {
		if !raced {
			raced = true
			round++
			if _, err := other.Mutate(context.Background(), 1, add("winner"+string(rune('0'+round)))); err != nil {
				t.Fatalf("competing write: %v", err)
			}
		}
		return add("loser" + string(rune('0'+round)))(d)
	}
	if _, err := s.k.Mutate(context.Background(), 1, race); !errors.Is(err, errAuthConflict) {
		t.Fatalf("stale write: %v, want errAuthConflict", err)
	}
	raced = false
	doc, err := s.k.Mutate(context.Background(), 2, race)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	var names []string
	for _, e := range doc.Entries {
		names = append(names, e.Name)
	}
	if !strings.Contains(strings.Join(names, ","), "winner") || !strings.Contains(strings.Join(names, ","), "loser") {
		t.Fatalf("a write was lost: %v", names)
	}
}

// TestKVBootstrapSingleWinner: replicas racing to seed an empty KV agree on one document, a
// later start ignores its files, and a seed without an admin is refused.
func TestKVBootstrapSingleWinner(t *testing.T) {
	t.Parallel()
	s := startKVStack(t, "team-a")
	ctx := context.Background()
	kv, err := ensureAuthKV(ctx, s.srv.js)
	if err != nil {
		t.Fatal(err)
	}
	if err := kv.Purge(ctx, authKey); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	admin := func(name string) authSource {
		p := filepath.Join(dir, name+".json")
		writeEntries(t, p, authfile.Entry{Token: "tok-" + name, Name: name, Role: RoleAdmin})
		return authSource{file: p}
	}
	var wg sync.WaitGroup
	docs := make([]*authfile.Document, 6)
	for i := range docs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d, _, err := bootstrapAuthKV(ctx, kv, admin("replica"+string(rune('a'+i))))
			if err != nil {
				t.Errorf("bootstrap %d: %v", i, err)
				return
			}
			docs[i] = d
		}()
	}
	wg.Wait()
	for i, d := range docs {
		if d == nil || authfile.EntriesHash(d.Entries) != authfile.EntriesHash(docs[0].Entries) {
			t.Fatalf("replica %d saw a different document", i)
		}
	}
	if d, _, err := bootstrapAuthKV(ctx, kv, admin("late")); err != nil || d.Entries[0].Name == "late" {
		t.Fatalf("an existing KV must win over local files: %v %+v", err, d)
	}
	if err := kv.Purge(ctx, authKey); err != nil {
		t.Fatal(err)
	}
	noAdmin := filepath.Join(dir, "noadmin.json")
	writeEntries(t, noAdmin, agentEntry("tok-x", "team", "x"))
	if _, _, err := bootstrapAuthKV(ctx, kv, authSource{file: noAdmin}); err == nil {
		t.Fatal("a seed without an admin must be refused")
	}
	if _, _, err := bootstrapAuthKV(ctx, kv, authSource{}); err == nil {
		t.Fatal("an empty KV with no seed must be refused")
	}
}

// TestEnrollOneShot: a code is redeemed exactly once however many callers race, replay and
// expiry look the same as a wrong code, and the body cannot widen the grant.
func TestEnrollOneShot(t *testing.T) {
	t.Parallel()
	s := startKVStack(t, "team-a")
	code, _ := s.mustCode(t, RoleAgent, "joiner", "team-a", "ws")
	var wg sync.WaitGroup
	statuses := make([]int, 8)
	bodies := make([][]byte, 8)
	for i := range statuses {
		wg.Add(1)
		go func() {
			defer wg.Done()
			statuses[i], bodies[i], _ = s.call(t, http.MethodPost, "/api/enroll", code, `{"role":"admin","team":"other"}`)
		}()
	}
	wg.Wait()
	wins := 0
	var won api.EnrollResponse
	for i, c := range statuses {
		switch c {
		case http.StatusCreated:
			wins++
			_ = json.Unmarshal(bodies[i], &won)
		case http.StatusUnauthorized:
		default:
			t.Fatalf("redemption %d = %d %s", i, c, bodies[i])
		}
	}
	if wins != 1 {
		t.Fatalf("%d redemptions succeeded, want exactly 1", wins)
	}
	if won.Role != RoleAgent || won.Team != "team-a" || won.Name != "joiner" || won.DefaultWS != "ws" || !strings.HasPrefix(won.Token, "nb_") {
		t.Fatalf("grant must come from the stored enrollment: %+v", won)
	}
	if c, _, _ := s.call(t, http.MethodGet, "/api/whoami", won.Token, ""); c != http.StatusOK {
		t.Fatalf("new credential rejected: %d", c)
	}
	if c, _, _ := s.call(t, http.MethodPost, "/api/enroll", code, ""); c != http.StatusUnauthorized {
		t.Fatalf("replay = %d, want 401", c)
	}
	if c, _, _ := s.call(t, http.MethodGet, "/api/whoami", code, ""); c != http.StatusUnauthorized {
		t.Fatalf("an enrollment code worked as a token: %d", c)
	}
}

func TestEnrollExpiredAndRevoked(t *testing.T) {
	t.Parallel()
	s := startKVStack(t, "team-a")
	expired, hash := "nb_enr_expiredexpiredexpiredexpiredexpired", authfile.HashCode("nb_enr_expiredexpiredexpiredexpiredexpired")
	_, err := s.k.Mutate(context.Background(), 1, func(d *authfile.Document) error {
		d.Enrollments = append(d.Enrollments, authfile.Enrollment{ID: "enr_old", CodeHash: hash, Role: RoleAgent, Team: "team-a", Name: "late",
			AllowedWorkspaces: []string{"ws"}, CreatedBy: "admin:root", ExpiresAt: time.Now().Add(-time.Minute)})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if c, _, _ := s.call(t, http.MethodPost, "/api/enroll", expired, ""); c != http.StatusUnauthorized {
		t.Fatalf("expired code = %d, want 401", c)
	}
	code, id := s.mustCode(t, RoleObserver, "peek", "", "*")
	_ = code
	if c, _, _ := s.call(t, http.MethodDelete, "/api/admin/enrollments/"+id, tokAdmin, ""); c != http.StatusNoContent {
		t.Fatalf("revoke: %d", c)
	}
	if c, _, _ := s.call(t, http.MethodPost, "/api/enroll", code, ""); c != http.StatusUnauthorized {
		t.Fatalf("revoked code = %d, want 401", c)
	}
	if c, _, _ := s.call(t, http.MethodPost, "/api/admin/enrollments", tokAdmin, `{"role":"admin","name":"sneaky"}`); c != http.StatusBadRequest {
		t.Fatalf("an enrollment for admin: %d, want 400", c)
	}
}

// TestEnrollManyCodesConcurrently: different codes redeemed at once all succeed despite CAS races.
func TestEnrollManyCodesConcurrently(t *testing.T) {
	t.Parallel()
	s := startKVStack(t, "team-a")
	const n = 6
	codes := make([]string, n)
	for i := range codes {
		codes[i], _ = s.mustCode(t, RoleObserver, "peek"+string(rune('a'+i)), "", "*")
	}
	var wg sync.WaitGroup
	statuses := make([]int, n)
	for i := range codes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			statuses[i], _, _ = s.call(t, http.MethodPost, "/api/enroll", codes[i], "")
		}()
	}
	wg.Wait()
	for i, c := range statuses {
		if c != http.StatusCreated {
			t.Fatalf("code %d = %d, want 201", i, c)
		}
	}
}

func TestEnrollLimits(t *testing.T) {
	t.Parallel()
	s := startKVStack(t, "team-a")
	last := 0
	for range 11 {
		last, _, _ = s.call(t, http.MethodPost, "/api/enroll", "nb_enr_wrong", "")
	}
	if last != http.StatusTooManyRequests {
		t.Fatalf("11th attempt = %d, want 429", last)
	}
	_, err := s.k.Mutate(context.Background(), 1, func(d *authfile.Document) error {
		for i := range authfile.MaxEnrollments {
			id := "enr_" + string(rune('a'+i%26)) + string(rune('a'+i/26))
			d.Enrollments = append(d.Enrollments, authfile.Enrollment{ID: id, CodeHash: authfile.HashCode(id), Role: RoleObserver, Name: id,
				AllowedTeams: []string{"*"}, AllowedWorkspaces: []string{"*"}, CreatedBy: "admin:root", ExpiresAt: time.Now().Add(time.Hour)})
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if c, _, _ := s.call(t, http.MethodPost, "/api/admin/enrollments", tokAdmin, `{"role":"observer","name":"one-more","allowed_teams":["*"],"allowed_workspaces":["*"]}`); c != http.StatusConflict {
		t.Fatalf("enrollment over quota = %d, want 409", c)
	}
	_, err = s.k.Mutate(context.Background(), 1, func(d *authfile.Document) error {
		for len(d.Entries) < authfile.MaxEntries {
			name := "obs" + string(rune('a'+len(d.Entries)%26)) + string(rune('a'+len(d.Entries)/26%26)) + string(rune('a'+len(d.Entries)/676))
			d.Entries = append(d.Entries, authfile.Entry{Token: "tok-" + name, Name: name, Role: RoleObserver, AllowedTeams: []string{"*"}, AllowedWorkspaces: []string{"*"}})
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if c, _, _ := s.call(t, http.MethodPost, "/api/admin/entries", tokAdmin, `{"role":"observer","name":"over","allowed_teams":["*"],"allowed_workspaces":["*"]}`); c != http.StatusConflict {
		t.Fatalf("entry over quota = %d, want 409", c)
	}
}

func TestIPLimiterRefill(t *testing.T) {
	t.Parallel()
	var l ipLimiter
	now := time.Now()
	for i := range 10 {
		if !l.allow("1.2.3.4", now) {
			t.Fatalf("burst token %d refused", i)
		}
	}
	if l.allow("1.2.3.4", now) {
		t.Fatal("the burst must run out")
	}
	if !l.allow("5.6.7.8", now) {
		t.Fatal("another address has its own bucket")
	}
	if !l.allow("1.2.3.4", now.Add(2*time.Second)) {
		t.Fatal("a token must refill after 2s")
	}
}

// TestKVOutageFailsClosed: when the KV disappears the data plane keeps its last-known-good
// principals, the control plane answers 503, and nothing falls back to no-auth.
func TestKVOutageFailsClosed(t *testing.T) {
	t.Parallel()
	s := startKVStack(t, "team-a")
	code, _ := s.mustCode(t, RoleObserver, "peek", "", "*")
	if err := s.srv.js.DeleteKeyValue(context.Background(), authBucket); err != nil {
		t.Fatal(err)
	}
	s.k.resync(context.Background(), "test")
	if s.k.Healthy() {
		t.Fatal("a missing KV must mark the control plane unhealthy")
	}
	agentTok := "tok-team-a-0"
	if c, _, _ := s.call(t, http.MethodGet, "/api/whoami", agentTok, ""); c != http.StatusOK {
		t.Fatalf("data plane lost its principals: %d", c)
	}
	if c, _, _ := s.call(t, http.MethodGet, "/api/whoami", "tok-nobody", ""); c != http.StatusUnauthorized {
		t.Fatalf("unknown token = %d, want 401 (never no-auth)", c)
	}
	if c, _, _ := s.call(t, http.MethodGet, "/api/admin/entries", tokAdmin, ""); c != http.StatusServiceUnavailable {
		t.Fatalf("control plane = %d, want 503", c)
	}
	if c, _, _ := s.call(t, http.MethodPost, "/api/enroll", code, ""); c != http.StatusServiceUnavailable {
		t.Fatalf("enroll = %d, want 503", c)
	}
}

// TestKVWatcherPropagates: a document written by another replica reaches this one and ends
// the session of a principal it removed.
func TestKVWatcherPropagates(t *testing.T) {
	t.Parallel()
	s := startKVStack(t, "team-a")
	agent := s.agents[0]
	stream := openHubStream(t, s.ts.URL, agent.token)
	peer := newKVAuth(s.k.kv, NewDisabledAuth(), nil)
	_, err := peer.Mutate(context.Background(), 1, func(d *authfile.Document) error {
		for i := range d.Entries {
			if d.Entries[i].Token == agent.token {
				d.Entries = append(d.Entries[:i], d.Entries[i+1:]...)
				return nil
			}
		}
		return errEntryNotFound
	})
	if err != nil {
		t.Fatal(err)
	}
	if !streamEnds(stream, 5*time.Second) {
		t.Fatal("a removal written by another replica did not reach this one")
	}
	testutil.WaitUntil(t, 2*time.Second, "token gone", func() bool { _, ok := s.srv.auth.lookup(agent.token); return !ok })
}

// TestAdminAuditNoSecrets captures the log at debug level in both formats (the logger is
// process-wide, so not parallel).
func TestAdminAuditNoSecrets(t *testing.T) {
	for _, format := range []string{logFormatText, logFormatJSON} {
		t.Run(format, func(t *testing.T) { checkAdminAuditLog(t, format) })
	}
}

func checkAdminAuditLog(t *testing.T, format string) {
	var buf bytes.Buffer
	useBridgeLog(t, &buf, format, "debug")
	s := startKVStack(t, "team-a")
	_, raw, _ := s.call(t, http.MethodPost, "/api/admin/entries", tokAdmin, `{"role":"observer","name":"auditee","allowed_teams":["*"],"allowed_workspaces":["*"]}`)
	var made api.AdminEntryCreated
	_ = json.Unmarshal(raw, &made)
	code, _ := s.mustCode(t, RoleAgent, "audited", "team-a", "ws")
	_, raw, _ = s.call(t, http.MethodPost, "/api/enroll", code, "")
	var enrolled api.EnrollResponse
	_ = json.Unmarshal(raw, &enrolled)
	out := buf.String()
	if made.Token == "" || enrolled.Token == "" {
		t.Fatalf("setup failed: %s", raw)
	}
	for _, secret := range []string{made.Token, enrolled.Token, code, authfile.HashCode(code), tokAdmin} {
		if strings.Contains(out, secret) {
			t.Fatalf("log leaks a secret (%s...)", secret[:8])
		}
	}
	wants := []string{"msg=admin.audit", "op=add_entry", "op=create_enrollment", "msg=enroll.redeemed", "actor=admin:root"}
	if format == logFormatJSON {
		wants = []string{`"msg":"admin.audit"`, `"op":"add_entry"`, `"op":"create_enrollment"`, `"msg":"enroll.redeemed"`, `"actor":"admin:root"`}
	}
	for _, want := range wants {
		if !strings.Contains(out, want) {
			t.Fatalf("audit log lacks %q:\n%s", want, out)
		}
	}
}

// TestAuthenticateRejectsEnrollPrefix: even a store that somehow holds a nb_enr_ token (the
// loaders refuse one) never authenticates it as a normal credential.
func TestAuthenticateRejectsEnrollPrefix(t *testing.T) {
	t.Parallel()
	a := newAuthStore(map[string]Principal{"nb_enr_x": {Token: "nb_enr_x", Name: "o", Role: RoleObserver, AllowedTeams: []string{"*"}, AllowedWorkspaces: []string{"*"}}})
	if tokenValid(a, "nb_enr_x") {
		t.Fatal("an enrollment-prefixed token authenticated")
	}
}

// TestKVSighup: in kv mode SIGHUP is handled, not fatal, and forces a full read of the KV.
func TestKVSighup(t *testing.T) {
	s := startKVStack(t, "team-a")
	time.Sleep(50 * time.Millisecond) // let the startup watcher settle
	before := s.k.syncs.Load()
	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	testutil.WaitUntil(t, 5*time.Second, "SIGHUP resync", func() bool { return s.k.syncs.Load() > before })
	if c, _, _ := s.call(t, http.MethodGet, "/api/admin/entries", tokAdmin, ""); c != http.StatusOK {
		t.Fatalf("control plane after SIGHUP = %d", c)
	}
}

// TestEnrollIdentityConflicts: an invitation for an identity that exists, or that another
// live invitation already grants, is refused with 409 when issued, and a clash that appears
// before redemption is 409 when redeemed.
func TestEnrollIdentityConflicts(t *testing.T) {
	t.Parallel()
	s := startKVStack(t, "team-a")
	agent := `{"role":"agent","name":"twin","team":"team-a","allowed_workspaces":["ws"]}`
	if c, _, _ := s.call(t, http.MethodPost, "/api/admin/enrollments", tokAdmin, agent); c != http.StatusCreated {
		t.Fatalf("first invitation = %d", c)
	}
	if c, _, _ := s.call(t, http.MethodPost, "/api/admin/enrollments", tokAdmin, agent); c != http.StatusConflict {
		t.Fatalf("second invitation for the same identity = %d, want 409", c)
	}
	existing := `{"role":"agent","name":"a0","team":"team-a","allowed_workspaces":["ws"]}`
	if c, _, _ := s.call(t, http.MethodPost, "/api/admin/enrollments", tokAdmin, existing); c != http.StatusConflict {
		t.Fatalf("invitation for an existing agent = %d, want 409", c)
	}
	code, _ := s.mustCode(t, RoleAgent, "late", "team-a", "ws2")
	if c, _, _ := s.call(t, http.MethodPost, "/api/admin/entries", tokAdmin, `{"role":"agent","name":"late","team":"team-a","allowed_workspaces":["ws2"]}`); c != http.StatusCreated {
		t.Fatalf("admin add = %d", c)
	}
	if c, _, _ := s.call(t, http.MethodPost, "/api/enroll", code, ""); c != http.StatusConflict {
		t.Fatalf("redeeming into a taken identity = %d, want 409", c)
	}
}
