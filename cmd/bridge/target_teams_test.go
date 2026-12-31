package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/authfile"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
)

const tokRestricted = "tok-restricted"

func restrictedPrincipal(list []string) *Principal {
	e := agentEntry(tokRestricted, "team-a", "r0")
	e.AllowedTargetTeams = list
	p := Principal(e)
	return &p
}

// matrixEnvelope builds one publish attempt from an agent of team-a.
func matrixEnvelope(kind, delivery, toTeam string) *bus.Envelope {
	env := &bus.Envelope{ID: "evt_m", Team: "team-a", WS: "ws", From: "r0", Kind: kind, Delivery: delivery, ToTeam: toTeam}
	if delivery == bus.DeliveryDirect {
		env.ToWS, env.To = "ws", "peer"
	}
	if kind == bus.KindArtifact && toTeam != "" && toTeam != "team-a" {
		env.State = bus.StatePendingReview // the L2 rule is not what this matrix probes
	}
	return env
}

// The limit covers every kind (events included) and every delivery: only an absent target,
// the agent's own team and a listed team pass, and the match is exact.
func TestTargetTeamsGateMatrix(t *testing.T) {
	t.Parallel()
	a := newAuthStore(nil)
	allowed := map[string]bool{"": true, "team-a": true, "team-b": true}
	targets := []string{"", "team-a", "team-b", "team-c", "Team-B", "team-b ", "team-bb", "TEAM-A"}
	kinds := []string{bus.KindRequest, bus.KindResponse, bus.KindEvent, bus.KindArtifact}
	deliveries := []string{bus.DeliveryQueue, bus.DeliveryDirect, bus.DeliveryBroadcast}
	for _, kind := range kinds {
		for _, delivery := range deliveries {
			for _, target := range targets {
				name := fmt.Sprintf("%s/%s/to=%q", kind, delivery, target)
				p := restrictedPrincipal([]string{"team-b"})
				err := a.AuthorizePublish(p, matrixEnvelope(kind, delivery, target))
				switch {
				case allowed[target] && err != nil:
					t.Errorf("%s: want allowed, got %v", name, err)
				case !allowed[target] && err == nil:
					t.Errorf("%s: want forbidden, got nil", name)
				case !allowed[target] && !strings.Contains(err.Error(), "cannot target team"):
					t.Errorf("%s: want the target-team refusal, got %v", name, err)
				}
				// The same envelope from an unrestricted agent is never limited by this field.
				open := restrictedPrincipal(nil)
				if err := a.AuthorizePublish(open, matrixEnvelope(kind, delivery, target)); err != nil {
					t.Errorf("%s: unrestricted agent refused: %v", name, err)
				}
			}
		}
	}
}

// reply_to.team is gated like to_team, or a message to an allowed team could carry the answer
// to a team the token may not address.
func TestTargetTeamsReplyTo(t *testing.T) {
	t.Parallel()
	a := newAuthStore(nil)
	p := restrictedPrincipal([]string{"team-b"})
	for _, tc := range []struct {
		name    string
		toTeam  string
		replyTo *bus.ReplyTo
		ok      bool
	}{
		{"no reply_to", "team-b", nil, true},
		{"own team reply_to", "team-b", &bus.ReplyTo{Team: "team-a", Mode: "queue"}, true},
		{"listed reply_to", "team-a", &bus.ReplyTo{Team: "team-b", Mode: "queue"}, true},
		{"direct listed reply_to", "team-a", &bus.ReplyTo{Team: "team-b", WS: "w", Agent: "x", Mode: "direct"}, true},
		{"unlisted reply_to, own to_team", "team-a", &bus.ReplyTo{Team: "team-c", Mode: "queue"}, false},
		{"unlisted reply_to, listed to_team", "team-b", &bus.ReplyTo{Team: "team-c", Mode: "queue"}, false},
		{"unlisted direct reply_to", "team-b", &bus.ReplyTo{Team: "team-c", WS: "w", Agent: "x", Mode: "direct"}, false},
		{"wrong-case reply_to", "team-b", &bus.ReplyTo{Team: "Team-B", Mode: "queue"}, false},
		{"reply_to without team", "team-b", &bus.ReplyTo{Mode: "queue"}, true},
	} {
		env := matrixEnvelope(bus.KindRequest, bus.DeliveryQueue, tc.toTeam)
		env.ReplyTo = tc.replyTo
		err := a.AuthorizePublish(p, env)
		if (err == nil) != tc.ok {
			t.Errorf("%s: ok=%v, err=%v", tc.name, tc.ok, err)
		}
		if err != nil && !strings.Contains(err.Error(), tc.replyTo.Team) {
			t.Errorf("%s: the refusal must name the team the caller sent: %v", tc.name, err)
		}
		open := restrictedPrincipal(nil)
		env2 := matrixEnvelope(bus.KindRequest, bus.DeliveryQueue, tc.toTeam)
		env2.ReplyTo = tc.replyTo
		if err := a.AuthorizePublish(open, env2); err != nil {
			t.Errorf("%s: unrestricted agent refused: %v", tc.name, err)
		}
	}
}

// The gate is keyed on the list being present: a restricted token whose list holds only its own
// team may send intra-team and nothing else, and presence events (no to_team) keep working.
func TestTargetTeamsOwnOnly(t *testing.T) {
	t.Parallel()
	a := newAuthStore(nil)
	// Ingest refuses an empty list, but a principal that still carries one (built in code) is
	// limited to its own team rather than treated as unrestricted.
	empty := restrictedPrincipal([]string{})
	if err := a.AuthorizePublish(empty, matrixEnvelope(bus.KindRequest, bus.DeliveryQueue, "team-b")); err == nil {
		t.Fatal("an empty, non-nil list must never mean no limit")
	}
	if err := a.AuthorizePublish(empty, matrixEnvelope(bus.KindRequest, bus.DeliveryQueue, "team-a")); err != nil {
		t.Fatalf("an empty, non-nil list still allows the own team: %v", err)
	}
	p := restrictedPrincipal([]string{"team-a"})
	if err := a.AuthorizePublish(p, matrixEnvelope(bus.KindRequest, bus.DeliveryQueue, "team-a")); err != nil {
		t.Fatalf("intra-team send refused: %v", err)
	}
	if err := a.AuthorizePublish(p, matrixEnvelope(bus.KindRequest, bus.DeliveryQueue, "team-b")); err == nil {
		t.Fatal("a list holding only the own team must not open another team")
	}
	for _, et := range []string{bus.EventTypeJoin, bus.EventTypeHeartbeat, bus.EventTypeLeave} {
		env := &bus.Envelope{ID: "evt_p", Team: "team-a", WS: "ws", From: "r0", Kind: bus.KindEvent, EventType: et, State: bus.StateIdle}
		if err := a.AuthorizePublish(p, env); err != nil {
			t.Fatalf("%s refused for a restricted token: %v", et, err)
		}
	}
}

// The target-team refusal comes before the L2 artifact rule, names only what the caller sent
// and gives the same answer for a team that exists and one that does not.
func TestTargetTeamsRefusalShape(t *testing.T) {
	t.Parallel()
	a := newAuthStore(nil)
	p := restrictedPrincipal([]string{"secret-partner", "other-secret"})
	refusal := func(team string) string {
		env := matrixEnvelope(bus.KindArtifact, bus.DeliveryQueue, team)
		env.State = "" // an unlisted cross-team artifact without pending_review
		err := a.AuthorizePublish(p, env)
		if err == nil {
			t.Fatalf("%s must be refused", team)
		}
		return err.Error()
	}
	existing, missing := refusal("team-a-neighbour"), refusal("no-such-team")
	for _, msg := range []string{existing, missing} {
		if !strings.Contains(msg, "cannot target team") || strings.Contains(msg, "L2") {
			t.Fatalf("want the target-team refusal before the artifact rule: %q", msg)
		}
		if strings.Contains(msg, "secret-partner") || strings.Contains(msg, "other-secret") || strings.Contains(msg, "allowed") {
			t.Fatalf("the refusal must not leak the allowlist: %q", msg)
		}
	}
	if strings.ReplaceAll(existing, "team-a-neighbour", "X") != strings.ReplaceAll(missing, "no-such-team", "X") {
		t.Fatalf("an existing and a missing team must be refused alike: %q vs %q", existing, missing)
	}
}

func TestTargetTeamsPrincipalEqual(t *testing.T) {
	t.Parallel()
	base := *restrictedPrincipal([]string{"team-b", "team-c"})
	same := *restrictedPrincipal([]string{"team-b", "team-c"})
	if !principalEqual(base, same) {
		t.Fatal("identical principals must be equal")
	}
	for name, list := range map[string][]string{
		"narrowed": {"team-b"}, "widened": {"team-b", "team-c", "team-d"},
		"swapped": {"team-b", "team-d"}, "removed": nil,
	} {
		if principalEqual(base, *restrictedPrincipal(list)) {
			t.Fatalf("%s must change the principal", name)
		}
	}
	if principalEqual(*restrictedPrincipal(nil), *restrictedPrincipal([]string{})) {
		t.Fatal("no limit and an empty list must never compare equal")
	}
}

// A reload that narrows the list is enforced at once, from a file and from the KV document.
func TestTargetTeamsReloadNarrows(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "auth.json")
	write := func(list []string) {
		e := authfile.Entry{Token: tokRestricted, Name: "r0", Team: "team-a", Role: RoleAgent,
			AllowedWorkspaces: []string{"ws"}, AllowedTargetTeams: list}
		op := authfile.Entry{Token: "tok-op", Name: "human_op", Role: RoleOperator, AllowedWorkspaces: []string{"*"}}
		if err := authfile.Write(path, []authfile.Entry{e, op}); err != nil {
			t.Fatal(err)
		}
	}
	canTarget := func(a *AuthStore, team string) bool {
		p, ok := a.lookup(tokRestricted)
		if !ok {
			t.Fatal("token vanished")
		}
		return a.AuthorizePublish(&p, matrixEnvelope(bus.KindRequest, bus.DeliveryQueue, team)) == nil
	}

	write([]string{"team-b", "team-c"})
	a, err := LoadAuthFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !canTarget(a, "team-c") {
		t.Fatal("team-c must be allowed before the reload")
	}
	write([]string{"team-b"})
	diff, unchanged, err := a.Reload(authSource{file: path})
	if err != nil || unchanged || !slices.Equal(diff.Changed, []string{"agent:team-a/r0"}) {
		t.Fatalf("narrowing must reload as a change: diff=%+v unchanged=%v err=%v", diff, unchanged, err)
	}
	if canTarget(a, "team-c") || !canTarget(a, "team-b") {
		t.Fatal("the narrowed list must apply immediately")
	}

	// The KV path swaps validated entries.
	narrowed := authfile.Entry(*restrictedPrincipal([]string{"team-b"}))
	widened := authfile.Entry(*restrictedPrincipal(nil))
	kv := newAuthStore(nil)
	kv.ReplaceEntries([]authfile.Entry{narrowed})
	if p, _ := kv.lookup(tokRestricted); kv.AuthorizePublish(&p, matrixEnvelope(bus.KindRequest, bus.DeliveryQueue, "team-c")) == nil {
		t.Fatal("a KV-loaded limit must apply")
	}
	if _, unchanged := kv.ReplaceEntries([]authfile.Entry{widened}); unchanged {
		t.Fatal("dropping the limit must count as a change")
	}
}

func postEventBody(id, from, toTeam, extra string) string {
	return `{"id":"` + id + `","team":"team-a","ws":"ws","from":"` + from + `","kind":"request","delivery":"queue",` +
		`"to_team":"` + toTeam + `","summary":"probe"` + extra + `}`
}

// newAgent creates an agent of team-a through the admin API and returns its token once the
// bridge admits it. field is extra JSON for the entry (for example a send limit).
func newAgent(t *testing.T, s *kvStack, name, field string) string {
	t.Helper()
	body := `{"role":"agent","name":"` + name + `","team":"team-a","allowed_workspaces":["ws"]` + field + `}`
	code, raw, _ := s.call(t, http.MethodPost, "/api/admin/entries", tokAdmin, body)
	var created api.AdminEntryCreated
	if code != http.StatusCreated || json.Unmarshal(raw, &created) != nil {
		t.Fatalf("create agent %s: %d %s", name, code, raw)
	}
	testutil.WaitUntil(t, 10*time.Second, "the new token is admitted", func() bool {
		_, ok := s.srv.auth.lookup(created.Token)
		return ok
	})
	return created.Token
}

// End to end on a real bridge: the status codes, the 403-before-400 order, no draft left by a
// refused artifact, no leak in the body, and whoami for the restricted token.
func TestTargetTeamsPublishHTTP(t *testing.T) {
	t.Parallel()
	s := startKVStack(t, "team-a")
	restrictedTok := newAgent(t, s, "r0", `,"allowed_target_teams":["team-b"]`)
	openTok := newAgent(t, s, "o0", "")
	post := func(tok, body string) (int, string) {
		code, raw, _ := s.call(t, http.MethodPost, "/api/events", tok, body)
		return code, string(raw)
	}
	for _, tc := range []struct {
		name, tok, body string
		want            int
	}{
		{"listed team", restrictedTok, postEventBody("evt_tt_1", "r0", "team-b", ""), http.StatusAccepted},
		{"own team", restrictedTok, postEventBody("evt_tt_2", "r0", "team-a", ""), http.StatusAccepted},
		{"unlisted team", restrictedTok, postEventBody("evt_tt_3", "r0", "team-c", ""), http.StatusForbidden},
		{"wrong case", restrictedTok, postEventBody("evt_tt_4", "r0", "Team-B", ""), http.StatusForbidden},
		{"unlisted reply_to", restrictedTok,
			postEventBody("evt_tt_5", "r0", "team-a", `,"reply_to":{"team":"team-c","mode":"queue"}`), http.StatusForbidden},
		{"listed reply_to", restrictedTok,
			postEventBody("evt_tt_6", "r0", "team-a", `,"reply_to":{"team":"team-b","mode":"queue"}`), http.StatusAccepted},
		{"unlisted event", restrictedTok,
			`{"id":"evt_tt_7","team":"team-a","ws":"ws","from":"r0","kind":"event","state":"working","to_team":"team-c","summary":"s"}`, http.StatusForbidden},
		{"heartbeat", restrictedTok,
			`{"id":"evt_tt_8","team":"team-a","ws":"ws","from":"r0","kind":"event","event_type":"heartbeat","state":"idle"}`, http.StatusAccepted},
		{"unrestricted agent, any team", openTok, postEventBody("evt_tt_9", "o0", "team-z", ""), http.StatusAccepted},
	} {
		if got, body := post(tc.tok, tc.body); got != tc.want {
			t.Errorf("%s: HTTP %d, want %d (%s)", tc.name, got, tc.want, body)
		}
	}

	// Authorization runs before validation: an invalid envelope aimed at an unlisted team is a
	// 403, the same invalid envelope aimed at a listed team is a 400.
	invalid := func(to string) string {
		return `{"id":"evt_tt_bad","team":"team-a","ws":"ws","from":"r0","kind":"request","state":"working","delivery":"queue","to_team":"` + to + `"}`
	}
	if got, _ := post(restrictedTok, invalid("team-c")); got != http.StatusForbidden {
		t.Errorf("invalid envelope to an unlisted team = %d, want 403 before 400", got)
	}
	if got, _ := post(restrictedTok, invalid("team-b")); got != http.StatusBadRequest {
		t.Errorf("invalid envelope to a listed team = %d, want 400", got)
	}

	// The body of a refusal echoes the caller's team and nothing of the allowlist.
	got, body := post(restrictedTok, postEventBody("evt_tt_10", "r0", "team-c", ""))
	if got != http.StatusForbidden || !strings.Contains(body, "team-c") || strings.Contains(body, "team-b") {
		t.Errorf("refusal body = %d %s", got, body)
	}

	// A refused cross-team artifact leaves no review draft; a listed one does.
	artifact := func(id, to string) string {
		return `{"id":"` + id + `","team":"team-a","ws":"ws","from":"r0","kind":"artifact","state":"pending_review","to_team":"` + to + `","delivery":"queue","summary":"draft"}`
	}
	if got, _ := post(restrictedTok, artifact("evt_tt_art_no", "team-c")); got != http.StatusForbidden {
		t.Fatalf("unlisted artifact = %d, want 403", got)
	}
	if got, _ := post(restrictedTok, artifact("evt_tt_art_ok", "team-b")); got != http.StatusAccepted {
		t.Fatalf("listed artifact = %d, want 202", got)
	}
	code, raw, _ := s.call(t, http.MethodGet, "/api/reviews", "tok-op", "")
	var list api.ReviewsResponse
	if code != http.StatusOK || json.Unmarshal(raw, &list) != nil {
		t.Fatalf("list reviews: %d %s", code, raw)
	}
	var drafts []string
	for _, r := range list.Reviews {
		drafts = append(drafts, r.DraftID)
	}
	if !slices.Contains(drafts, "evt_tt_art_ok") || slices.Contains(drafts, "evt_tt_art_no") {
		t.Fatalf("drafts = %v, want only the listed artifact", drafts)
	}

	// whoami shows the caller its own limit and advertises the capability; an unrestricted
	// token shows no field.
	who := func(tok string) map[string]any {
		code, raw, _ := s.call(t, http.MethodGet, "/api/whoami", tok, "")
		var m map[string]any
		if code != http.StatusOK || json.Unmarshal(raw, &m) != nil {
			t.Fatalf("whoami: %d %s", code, raw)
		}
		return m
	}
	r := who(restrictedTok)
	if got, _ := r["allowed_target_teams"].([]any); len(got) != 1 || got[0] != "team-b" {
		t.Errorf("whoami allowed_target_teams = %v", r["allowed_target_teams"])
	}
	if caps, _ := r["capabilities"].([]any); !slices.Contains(caps, any("target_teams_v1")) {
		t.Errorf("whoami capabilities = %v, want target_teams_v1", r["capabilities"])
	}
	if _, present := who(openTok)["allowed_target_teams"]; present {
		t.Error("an unrestricted token must not show allowed_target_teams")
	}
}

// The admin API and enrollment carry the limit end to end, refuse the shapes that would fail
// open, and the credentials they issue are limited.
func TestTargetTeamsAdminAPI(t *testing.T) {
	t.Parallel()
	s := startKVStack(t, "team-a")
	admin := func(method, path, body string) (int, []byte) {
		code, raw, _ := s.call(t, method, path, tokAdmin, body)
		return code, raw
	}
	entry := func(name, field string) string {
		return `{"role":"agent","name":"` + name + `","team":"team-a","allowed_workspaces":["ws"]` + field + `}`
	}

	// Shapes that must never be admitted: each is a 400 and nothing is stored.
	for name, field := range map[string]string{
		"empty list": `,"allowed_target_teams":[]`,
		"wildcard":   `,"allowed_target_teams":["*"]`,
		"blank":      `,"allowed_target_teams":[""]`,
		"duplicate":  `,"allowed_target_teams":["team-b","team-b"]`,
		"not a list": `,"allowed_target_teams":"team-b"`,
	} {
		for _, path := range []string{"/api/admin/entries", "/api/admin/enrollments"} {
			if code, raw := admin(http.MethodPost, path, entry("bad_"+strings.ReplaceAll(name, " ", "_"), field)); code != http.StatusBadRequest {
				t.Errorf("%s via %s = %d, want 400 (%s)", name, path, code, raw)
			}
		}
	}
	operator := `{"role":"operator","name":"op_x","allowed_target_teams":["team-b"]}`
	if code, _ := admin(http.MethodPost, "/api/admin/entries", operator); code != http.StatusBadRequest {
		t.Errorf("an operator with allowed_target_teams = %d, want 400", code)
	}
	if code, raw := admin(http.MethodGet, "/api/admin/entries", ""); code != http.StatusOK || strings.Contains(string(raw), "bad_") {
		t.Fatalf("a refused request must store nothing: %d %s", code, raw)
	}

	// A limited entry is listed with its limit and its token is enforced.
	limited := newAgent(t, s, "lim_a", `,"allowed_target_teams":["team-b"]`)
	code, raw := admin(http.MethodGet, "/api/admin/entries", "")
	var listed api.AdminEntriesResponse
	if code != http.StatusOK || json.Unmarshal(raw, &listed) != nil || !strings.Contains(string(raw), `"allowed_target_teams":["team-b"]`) {
		t.Fatalf("the entry list must show the limit: %d %s", code, raw)
	}
	post := func(tok, name, id, to string) int {
		c, _, _ := s.call(t, http.MethodPost, "/api/events", tok, postEventBody(id, name, to, ""))
		return c
	}
	if got := post(limited, "lim_a", "evt_adm_1", "team-c"); got != http.StatusForbidden {
		t.Errorf("created token to an unlisted team = %d, want 403", got)
	}
	if got := post(limited, "lim_a", "evt_adm_2", "team-b"); got != http.StatusAccepted {
		t.Errorf("created token to a listed team = %d, want 202", got)
	}

	// An enrollment carries the limit through redemption.
	code, raw = admin(http.MethodPost, "/api/admin/enrollments", entry("lim_e", `,"allowed_target_teams":["team-b"]`))
	var enr api.AdminEnrollmentCreated
	if code != http.StatusCreated || json.Unmarshal(raw, &enr) != nil || !slices.Equal(enr.AllowedTargetTeams, []string{"team-b"}) {
		t.Fatalf("create enrollment: %d %s", code, raw)
	}
	if code, raw = admin(http.MethodGet, "/api/admin/enrollments", ""); code != http.StatusOK || !strings.Contains(string(raw), `"allowed_target_teams":["team-b"]`) {
		t.Fatalf("the enrollment list must show the limit: %d %s", code, raw)
	}
	code, raw, _ = s.call(t, http.MethodPost, "/api/enroll", enr.Code, "")
	var redeemed api.EnrollResponse
	if code != http.StatusCreated || json.Unmarshal(raw, &redeemed) != nil || !slices.Equal(redeemed.AllowedTargetTeams, []string{"team-b"}) {
		t.Fatalf("redeem: %d %s", code, raw)
	}
	testutil.WaitUntil(t, 10*time.Second, "the redeemed token is admitted", func() bool {
		_, ok := s.srv.auth.lookup(redeemed.Token)
		return ok
	})
	if got := post(redeemed.Token, "lim_e", "evt_adm_3", "team-c"); got != http.StatusForbidden {
		t.Errorf("redeemed token to an unlisted team = %d, want 403", got)
	}
	if got := post(redeemed.Token, "lim_e", "evt_adm_4", "team-b"); got != http.StatusAccepted {
		t.Errorf("redeemed token to a listed team = %d, want 202", got)
	}

	// An entry made without the field stays unrestricted.
	free := newAgent(t, s, "free_a", "")
	if got := post(free, "free_a", "evt_adm_5", "team-z"); got != http.StatusAccepted {
		t.Errorf("unrestricted token to any team = %d, want 202", got)
	}
}
