package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
)

func publishPendingDraft(t *testing.T, baseURL, token, body string) {
	t.Helper()
	expectStatus(t, http.MethodPost, baseURL+"/api/events", token, body, http.StatusAccepted)
}

func TestReviewWithdrawLifecycle(t *testing.T) {
	t.Parallel()
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})

	publishPendingDraft(t, ts.URL, "tok-frontend-agent",
		`{"id":"evt_wd_own","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","state":"pending_review","summary":"own team draft","delivery":"queue"}`)

	// Cross-team agent cannot withdraw another team's draft.
	expectStatus(t, http.MethodDelete, ts.URL+"/api/reviews/evt_wd_own", "tok-platform-agent", "", http.StatusForbidden)

	infoBefore, err := srv.stream.Info(context.Background())
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	msgsBefore := infoBefore.State.Msgs

	// Own-team agent withdraws: 200 with server-stamped actor and timestamp.
	body := expectJSON(t, http.MethodDelete, ts.URL+"/api/reviews/evt_wd_own", "tok-frontend-agent", http.StatusOK)
	var res api.WithdrawReviewResponse
	if err := json.Unmarshal(body, &res); err != nil {
		t.Fatalf("decode withdraw response: %v: %s", err, body)
	}
	if !res.OK || res.DraftID != "evt_wd_own" || res.Status != "withdrawn" || res.WithdrawnBy != "pi_fe" {
		t.Fatalf("unexpected withdraw response: %+v", res)
	}
	if _, err := time.Parse(time.RFC3339, res.WithdrawnAt); err != nil {
		t.Fatalf("withdrawn_at not RFC3339: %q (%v)", res.WithdrawnAt, err)
	}

	// Repeat withdraw and later approve/reject both conflict.
	expectStatus(t, http.MethodDelete, ts.URL+"/api/reviews/evt_wd_own", "tok-frontend-agent", "", http.StatusConflict)
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_wd_own/approve", "tok-board-operator", `{}`, http.StatusConflict)
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_wd_own/reject", "tok-board-operator", `{"feedback":"no"}`, http.StatusConflict)

	// Withdraw must not publish anything to AGENTS_STREAM and leaves no outbox intent.
	infoAfter, err := srv.stream.Info(context.Background())
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	if infoAfter.State.Msgs != msgsBefore {
		t.Fatalf("withdraw published an event: msgs %d -> %d", msgsBefore, infoAfter.State.Msgs)
	}
	entry, err := srv.reviewKV.Get(context.Background(), kvDecisionPrefix+"evt_wd_own")
	if err != nil {
		t.Fatalf("get decision record: %v", err)
	}
	var dec reviewDecisionRecord
	if err := json.Unmarshal(entry.Value(), &dec); err != nil {
		t.Fatalf("unmarshal decision record: %v", err)
	}
	if dec.Status != "withdrawn" || dec.PendingPublish || dec.Event.ID != "" || dec.WithdrawnBy != "pi_fe" || dec.WithdrawnAt == "" {
		t.Fatalf("unexpected decision record: %+v", dec)
	}

	// GET /api/reviews surfaces the withdrawn status with metadata and no zero decision event.
	listBody := expectJSON(t, http.MethodGet, ts.URL+"/api/reviews", "tok-frontend-agent", http.StatusOK)
	var list api.ReviewsResponse
	if err := json.Unmarshal(listBody, &list); err != nil {
		t.Fatalf("decode reviews: %v", err)
	}
	if len(list.Reviews) != 1 {
		t.Fatalf("expected 1 review, got %d", len(list.Reviews))
	}
	rec := list.Reviews[0]
	if rec.Status != "withdrawn" || rec.WithdrawnBy != "pi_fe" || rec.WithdrawnAt != res.WithdrawnAt {
		t.Fatalf("unexpected review item: %+v", rec)
	}
	if rec.DecisionEvent != nil {
		t.Fatalf("withdrawn review must not expose a decision_event, got %+v", rec.DecisionEvent)
	}
}

func TestApproveExpiredDraft(t *testing.T) {
	t.Parallel()
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})
	draft := func(id, expires string) {
		publishPendingDraft(t, ts.URL, "tok-frontend-agent",
			`{"id":"`+id+`","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","state":"pending_review","expires_at":"`+expires+`","summary":"expiry","delivery":"queue"}`)
	}
	draft("evt_exp_old", "2020-01-01T00:00:00Z")
	draft("evt_exp_new", "2099-01-01T00:00:00Z")

	before, err := srv.stream.Info(context.Background())
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_exp_old/approve", "tok-board-operator", `{}`, http.StatusConflict)
	after, err := srv.stream.Info(context.Background())
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	if after.State.Msgs != before.State.Msgs {
		t.Fatalf("expired approve published an event: msgs %d -> %d", before.State.Msgs, after.State.Msgs)
	}
	if _, err := srv.reviewKV.Get(context.Background(), kvDecisionPrefix+"evt_exp_old"); err == nil {
		t.Fatal("expired approve must not claim a decision")
	}
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_exp_new/approve", "tok-board-operator", `{}`, http.StatusAccepted)
}

// TestListReviewsMarksExpired: GET /api/reviews flags only pending drafts past expires_at;
// approve stays 409 while reject and withdraw remain allowed so stale items can be cleared.
func TestListReviewsMarksExpired(t *testing.T) {
	t.Parallel()
	ts, _ := startBridgeTestServer(t, testBridgeOpts{})
	draft := func(id, expires string) {
		publishPendingDraft(t, ts.URL, "tok-frontend-agent",
			`{"id":"`+id+`","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","state":"pending_review","expires_at":"`+expires+`","summary":"expiry","delivery":"queue"}`)
	}
	draft("evt_lx_old", "2020-01-01T00:00:00Z")
	draft("evt_lx_new", "2099-01-01T00:00:00Z")
	draft("evt_lx_wd", "2020-01-01T00:00:00Z")
	draft("evt_lx_rej", "2020-01-01T00:00:00Z")
	expectStatus(t, http.MethodDelete, ts.URL+"/api/reviews/evt_lx_wd", "tok-board-operator", "", http.StatusOK)
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_lx_rej/reject", "tok-board-operator", `{"feedback":"stale"}`, http.StatusAccepted)

	var list api.ReviewsResponse
	if err := json.Unmarshal(expectJSON(t, http.MethodGet, ts.URL+"/api/reviews", "tok-board-operator", http.StatusOK), &list); err != nil {
		t.Fatalf("decode reviews: %v", err)
	}
	got := map[string]*api.ReviewItem{}
	for _, rec := range list.Reviews {
		got[rec.DraftID] = rec
	}
	want := map[string]bool{"evt_lx_old": true, "evt_lx_new": false, "evt_lx_wd": false, "evt_lx_rej": false}
	for id, expired := range want {
		rec := got[id]
		if rec == nil || rec.Expired != expired {
			t.Fatalf("%s: expired = %+v, want %v", id, rec, expired)
		}
	}
	raw := expectJSON(t, http.MethodGet, ts.URL+"/api/reviews", "tok-board-operator", http.StatusOK)
	if n := strings.Count(string(raw), `"expired":true`); n != 1 {
		t.Fatalf(`"expired":true appears %d times, want 1 (omitempty on the rest): %s`, n, raw)
	}
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_lx_old/approve", "tok-board-operator", `{}`, http.StatusConflict)
}

// TestWithdrawAgentWorkspaceScope: an agent may withdraw only drafts in a workspace its
// token allows, even inside its own team; a "*" workspace grant keeps the wildcard.
func TestWithdrawAgentWorkspaceScope(t *testing.T) {
	t.Parallel()
	ts, _ := startBridgeTestServer(t, testBridgeOpts{})
	publishPendingDraft(t, ts.URL, "tok-board-operator",
		`{"id":"evt_wd_xws","team":"frontend-squad","to_team":"platform-team","ws":"other_ws","from":"pi_other","kind":"artifact","state":"pending_review","summary":"same team, other workspace","delivery":"queue"}`)
	expectStatus(t, http.MethodDelete, ts.URL+"/api/reviews/evt_wd_xws", "tok-frontend-agent", "", http.StatusForbidden)
	expectStatus(t, http.MethodDelete, ts.URL+"/api/reviews/evt_wd_xws", "tok-board-operator", "", http.StatusOK)

	s := &Server{auth: newAuthStore(map[string]Principal{})}
	agent := func(team string, ws ...string) *Principal {
		return &Principal{Name: "pi_x", Team: team, Role: RoleAgent, AllowedWorkspaces: ws}
	}
	for _, tc := range []struct {
		name string
		p    *Principal
		team string
		ws   string
		want bool
	}{
		{"own team and workspace", agent("t1", "w1"), "t1", "w1", true},
		{"own team, other workspace", agent("t1", "w1"), "t1", "w2", false},
		{"wildcard workspace", agent("t1", "*"), "t1", "w2", true},
		{"other team, wildcard workspace", agent("t1", "*"), "t2", "w1", false},
		{"no team", agent("", "*"), "", "w1", false},
		{"nil principal", nil, "t1", "w1", false},
	} {
		if got := s.canWithdrawReview(tc.p, tc.team, tc.ws); got != tc.want {
			t.Errorf("%s: canWithdrawReview = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestReviewWithdrawScope(t *testing.T) {
	t.Parallel()
	ts, _ := startBridgeTestServer(t, testBridgeOpts{})

	// Draft in third-team, outside tok-multi-ops scope (frontend-squad + platform-team).
	publishPendingDraft(t, ts.URL, "tok-board-operator",
		`{"id":"evt_wd_scope","team":"third-team","to_team":"platform-team","ws":"w3","from":"a3","kind":"artifact","state":"pending_review","summary":"third team draft","delivery":"queue"}`)

	// Out-of-scope operator: 403.
	expectStatus(t, http.MethodDelete, ts.URL+"/api/reviews/evt_wd_scope", "tok-multi-ops", "", http.StatusForbidden)

	// Unscoped operator: 200, actor recorded from operator identity.
	body := expectJSON(t, http.MethodDelete, ts.URL+"/api/reviews/evt_wd_scope", "tok-board-operator", http.StatusOK)
	var res api.WithdrawReviewResponse
	if err := json.Unmarshal(body, &res); err != nil || res.Status != "withdrawn" || res.WithdrawnBy != "human_ops" {
		t.Fatalf("unexpected operator withdraw response: %+v (err=%v)", res, err)
	}
	// Repeat on decided draft by the in-scope operator conflicts.
	expectStatus(t, http.MethodDelete, ts.URL+"/api/reviews/evt_wd_scope", "tok-board-operator", "", http.StatusConflict)

	// Out-of-scope operator on an already-decided draft gets 403 before any 409.
	publishPendingDraft(t, ts.URL, "tok-board-operator",
		`{"id":"evt_wd_decided","team":"third-team","to_team":"platform-team","ws":"w3","from":"a3","kind":"artifact","state":"pending_review","summary":"decided elsewhere","delivery":"queue"}`)
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_wd_decided/approve", "tok-board-operator", `{}`, http.StatusAccepted)
	expectStatus(t, http.MethodDelete, ts.URL+"/api/reviews/evt_wd_decided", "tok-multi-ops", "", http.StatusForbidden)
	expectStatus(t, http.MethodDelete, ts.URL+"/api/reviews/evt_wd_decided", "tok-board-operator", "", http.StatusConflict)

	// Rejected draft cannot be withdrawn.
	publishPendingDraft(t, ts.URL, "tok-board-operator",
		`{"id":"evt_wd_rejected","team":"third-team","to_team":"platform-team","ws":"w3","from":"a3","kind":"artifact","state":"pending_review","summary":"to reject","delivery":"queue"}`)
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_wd_rejected/reject", "tok-board-operator", `{"feedback":"revise"}`, http.StatusAccepted)
	expectStatus(t, http.MethodDelete, ts.URL+"/api/reviews/evt_wd_rejected", "tok-board-operator", "", http.StatusConflict)

	// Missing draft -> 404; malformed draftId -> 400.
	expectStatus(t, http.MethodDelete, ts.URL+"/api/reviews/evt_wd_missing", "tok-board-operator", "", http.StatusNotFound)
	expectStatus(t, http.MethodDelete, ts.URL+"/api/reviews/"+url.PathEscape("bad id"), "tok-board-operator", "", http.StatusBadRequest)

	// Spoofed withdrawal fields or state=withdrawn on POST /api/events are rejected.
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_wd_spoof_state","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","state":"withdrawn","summary":"x","delivery":"queue"}`,
		http.StatusForbidden)
	// state=withdrawn is rejected for operators too (no-bypass review-field guard).
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-board-operator",
		`{"id":"evt_wd_spoof_state_op","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"human_ops","kind":"artifact","state":"withdrawn","summary":"x","delivery":"queue"}`,
		http.StatusForbidden)
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_wd_spoof_by","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","state":"pending_review","summary":"x","withdrawn_by":"agent","delivery":"queue"}`,
		http.StatusBadRequest)
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_wd_spoof_at","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","state":"pending_review","summary":"x","withdrawn_at":"2026-01-01T00:00:00Z","delivery":"queue"}`,
		http.StatusBadRequest)
}

func TestReviewWithdrawApproveRace(t *testing.T) {
	t.Parallel()
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})
	ctx := context.Background()

	for i := range 3 {
		id := "evt_wd_race_" + string(rune('a'+i))
		publishPendingDraft(t, ts.URL, "tok-frontend-agent",
			`{"id":"`+id+`","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","delivery":"queue","state":"pending_review","summary":"race"}`)

		var wg sync.WaitGroup
		var approveCode, withdrawCode int
		wg.Add(2)
		go func() {
			defer wg.Done()
			resp := doJSONReq(t, http.MethodPost, ts.URL+"/api/reviews/"+id+"/approve", "tok-board-operator", `{}`)
			approveCode = resp.StatusCode
			_ = resp.Body.Close()
		}()
		go func() {
			defer wg.Done()
			resp := doJSONReq(t, http.MethodDelete, ts.URL+"/api/reviews/"+id, "tok-frontend-agent", "")
			withdrawCode = resp.StatusCode
			_ = resp.Body.Close()
		}()
		wg.Wait()

		codes := []int{approveCode, withdrawCode}
		sort.Ints(codes)
		winners := 0
		for _, c := range codes {
			switch c {
			case http.StatusOK, http.StatusAccepted:
				winners++
			}
		}
		if winners != 1 || codes[1] != http.StatusConflict {
			t.Fatalf("%s: expected exactly one winner and one 409, got approve=%d withdraw=%d", id, approveCode, withdrawCode)
		}
		entry, err := srv.reviewKV.Get(ctx, kvDecisionPrefix+id)
		if err != nil {
			t.Fatalf("%s: get decision: %v", id, err)
		}
		var dec reviewDecisionRecord
		if err := json.Unmarshal(entry.Value(), &dec); err != nil {
			t.Fatalf("%s: unmarshal decision: %v", id, err)
		}
		wantStatus := "withdrawn"
		if approveCode == http.StatusAccepted {
			wantStatus = "approved"
		}
		if dec.Status != wantStatus {
			t.Fatalf("%s: decision status=%q want %q", id, dec.Status, wantStatus)
		}
	}
}

func TestWithdrawerIdentity(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name      string
		principal *Principal
		want      string
	}{
		{"named agent", &Principal{Name: "frontend-agent", Role: RoleAgent, Team: "frontend-squad"}, "frontend-agent"},
		{"unnamed agent", &Principal{Name: "", Role: RoleAgent, Team: "frontend-squad"}, "team:frontend-squad"},
		{"unnamed platform agent", &Principal{Name: "", Role: RoleAgent, Team: "platform-team"}, "team:platform-team"},
		{"unnamed operator", &Principal{Name: "", Role: RoleOperator, Team: "frontend-squad"}, "human"},
		{"no-auth operator", &Principal{Name: "human", Role: RoleOperator, AllowedWorkspaces: []string{"*"}}, "human"},
		{"nil principal", nil, "human"},
	}
	for _, tc := range cases {
		got := withdrawerIdentity(tc.principal)
		if got != tc.want {
			t.Fatalf("%s: withdrawerIdentity = %q, want %q", tc.name, got, tc.want)
		}
		if tc.principal != nil && tc.principal.Role == RoleAgent && tc.principal.Name == "" && got == "human" {
			t.Fatalf("%s: unnamed agent must never be attributed to human", tc.name)
		}
	}
}

func TestApprovePreservesRelay(t *testing.T) {
	t.Parallel()
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})
	// hop=7 with max_hops=8 is the last relayable budget slot: approve must preserve the
	// relay metadata verbatim and still publish. (hop == max_hops is rejected by the A1
	// gate; see TestReviewDecisionHopBudget.)
	publishPendingDraft(t, ts.URL, "tok-frontend-agent",
		`{"id":"evt_apv_relay_1","parent_id":"evt_prev_1","trace_id":"trc_r","corr_id":"corr_r","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"spec","state":"pending_review","hop":7,"max_hops":8,"expires_at":"2030-01-01T00:00:00Z","reply_to":{"team":"origin-team","corr_id":"c_orig","mode":"queue"},"summary":"relay draft","delivery":"queue"}`)
	env := approveDraft(t, ts.URL, srv, "evt_apv_relay_1")
	if env.ParentID != "evt_prev_1" || env.Hop != 7 || env.MaxHops != 8 || env.ExpiresAt != "2030-01-01T00:00:00Z" || env.ReplyTo == nil || env.ReplyTo.Team != "origin-team" || env.ReplyTo.CorrID != "c_orig" || env.State != "" {
		t.Fatalf("approve dropped or corrupted fields: %+v", env)
	}
	if m, ok := srv.hops.lookup(env.ID); !ok || m.hop != 7 || m.maxHops != 8 {
		t.Fatalf("approved event %s must be recorded in hopIndex (7/8), got ok=%v meta=%+v", env.ID, ok, m)
	}
}

func TestApproveRealParentBudget(t *testing.T) {
	t.Parallel()
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})
	publishPendingDraft(t, ts.URL, "tok-frontend-agent",
		`{"id":"evt_real_parent","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","hop":2,"max_hops":5,"summary":"parent","delivery":"queue"}`)
	publishPendingDraft(t, ts.URL, "tok-frontend-agent",
		`{"id":"evt_real_child","parent_id":"evt_real_parent","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"spec","state":"pending_review","hop":0,"max_hops":64,"summary":"child draft","delivery":"queue"}`)
	env := approveDraft(t, ts.URL, srv, "evt_real_child")
	if env.Hop != 3 || env.MaxHops != 5 {
		t.Fatalf("approved child must inherit parent budget (3/5), got %d/%d", env.Hop, env.MaxHops)
	}
}

// approveDraft approves a pending review as the board operator and returns the promoted envelope.
func approveDraft(t *testing.T, baseURL string, srv *Server, id string) bus.Envelope {
	t.Helper()
	resp := doJSONReq(t, http.MethodPost, baseURL+"/api/reviews/"+id+"/approve", "tok-board-operator", `{}`)
	var apv api.PublishResponse
	err := json.NewDecoder(resp.Body).Decode(&apv)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted || err != nil {
		t.Fatalf("approve status=%d err=%v", resp.StatusCode, err)
	}
	raw, err := srv.stream.GetMsg(context.Background(), apv.Seq)
	if err != nil {
		t.Fatalf("get promoted seq %d: %v", apv.Seq, err)
	}
	var env bus.Envelope
	if err := json.Unmarshal(raw.Data, &env); err != nil {
		t.Fatalf("unmarshal promoted: %v", err)
	}
	return env
}
