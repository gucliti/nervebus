package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/nats-io/nats.go/jetstream"
)

// TestHopBudgetGate covers the A1 invariant directly on the pure gate function:
// relayable envelopes at or over their effective budget are rejected, kind=event
// is exempt (hop_limit_exceeded audit events must still publish), and the
// effective budget applies the omitted-value default and the MaxAllowedHops cap.
func TestHopBudgetGate(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		env     *bus.Envelope
		reject  bool
		wantMax int
	}{
		{"normal relay below budget", &bus.Envelope{ID: "e1", Kind: bus.KindRequest, Hop: 3, MaxHops: 8, Delivery: bus.DeliveryQueue, ToTeam: "t", Team: "t"}, false, 8},
		{"at budget rejected", &bus.Envelope{ID: "e2", Kind: bus.KindRequest, Hop: 8, MaxHops: 8, Delivery: bus.DeliveryQueue, ToTeam: "t", Team: "t"}, true, 8},
		{"over budget rejected", &bus.Envelope{ID: "e3", Kind: bus.KindResponse, Hop: 9, MaxHops: 8, Delivery: bus.DeliveryQueue, ToTeam: "t", Team: "t"}, true, 8},
		{"forged hop=99 with max<=64 rejected", &bus.Envelope{ID: "e4", Kind: bus.KindRequest, Hop: 99, MaxHops: 64, Delivery: bus.DeliveryQueue, ToTeam: "t", Team: "t"}, true, 64},
		{"forged hop=99 with legacy max>64 clamps then rejects", &bus.Envelope{ID: "e5", Kind: bus.KindRequest, Hop: 99, MaxHops: 999999, Delivery: bus.DeliveryQueue, ToTeam: "t", Team: "t"}, true, bus.MaxAllowedHops},
		{"omitted max_hops defaults to DefaultMaxHops", &bus.Envelope{ID: "e6", Kind: bus.KindRequest, Hop: bus.DefaultMaxHops, MaxHops: 0, Delivery: bus.DeliveryQueue, ToTeam: "t", Team: "t"}, true, bus.DefaultMaxHops},
		{"artifact below budget passes", &bus.Envelope{ID: "e7", Kind: bus.KindArtifact, Hop: 0, MaxHops: 1, Delivery: bus.DeliveryQueue, ToTeam: "t", Team: "t"}, false, 1},
		{"kind=event exempt at budget", &bus.Envelope{ID: "e8", Kind: bus.KindEvent, Hop: 8, MaxHops: 8}, false, 8},
		{"kind=event exempt far over budget", &bus.Envelope{ID: "e9", Kind: bus.KindEvent, Hop: 99, MaxHops: 8}, false, 8},
	}
	for _, tc := range cases {
		err := enforceHopBudget(tc.env)
		if tc.reject {
			var hopErr *hopLimitError
			if !errors.As(err, &hopErr) {
				t.Fatalf("%s: expected hopLimitError, got %v", tc.name, err)
			}
			if hopErr.maxHops != tc.wantMax {
				t.Fatalf("%s: expected max_hops=%d in error, got %d", tc.name, tc.wantMax, hopErr.maxHops)
			}
			if hopErr.hop != tc.env.Hop {
				t.Fatalf("%s: expected hop=%d in error, got %d", tc.name, tc.env.Hop, hopErr.hop)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: expected pass, got %v", tc.name, err)
		}
	}
	if err := enforceHopBudget(nil); err != nil {
		t.Fatalf("nil envelope must not be rejected, got %v", err)
	}
}

// TestHopGateParentOrder pins the ordering requirement from the DSH ruling:
// the gate runs AFTER applyParentHop, so a child that only becomes over budget by
// inheriting its parent's hop count is rejected, and a child whose budget was
// clamped down by its parent is judged against the clamped value.
func TestHopGateParentOrder(t *testing.T) {
	t.Parallel()
	h := hopIndex{}
	h.record("p_root", hopMeta{hop: 7, maxHops: 8, team: "t1"})

	// Child arrives with hop=0/max_hops=64 (looks legal in isolation) but inherits hop=8.
	child := &bus.Envelope{ID: "evt_child", ParentID: "p_root", Hop: 0, MaxHops: 64, Team: "t1", Kind: bus.KindRequest, Delivery: bus.DeliveryQueue, ToTeam: "t1"}
	if err := enforceHopBudget(child); err != nil {
		t.Fatalf("pre-parent-hop envelope must look legal, got %v", err)
	}
	h.applyParentHop(child)
	if child.Hop != 8 || child.MaxHops != 8 {
		t.Fatalf("expected parent to stamp (8/8), got (%d/%d)", child.Hop, child.MaxHops)
	}
	var hopErr *hopLimitError
	if err := enforceHopBudget(child); !errors.As(err, &hopErr) {
		t.Fatalf("expected inherited over-budget child to be rejected, got %v", err)
	}

	// A child whose declared budget exceeds the parent's is clamped, then judged on the clamp.
	h.record("p_tight", hopMeta{hop: 2, maxHops: 4, team: "t1"})
	tight := &bus.Envelope{ID: "evt_tight", ParentID: "p_tight", Hop: 0, MaxHops: 64, Team: "t1", Kind: bus.KindRequest, Delivery: bus.DeliveryQueue, ToTeam: "t1"}
	h.applyParentHop(tight)
	if tight.Hop != 3 || tight.MaxHops != 4 {
		t.Fatalf("expected clamped (3/4), got (%d/%d)", tight.Hop, tight.MaxHops)
	}
	if err := enforceHopBudget(tight); err != nil {
		t.Fatalf("child inside clamped budget must pass, got %v", err)
	}
}

// TestHopBudgetGateHTTP verifies the end-to-end rejection: an over-budget relay
// gets a permanent 4xx (not a retryable 503), a normal relay still gets 202, and
// an over-budget kind=event audit event still publishes.
func TestHopBudgetGateHTTP(t *testing.T) {
	t.Parallel()
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})
	ctx := context.Background()

	// Normal relay below budget: accepted and published.
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_gate_ok","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","hop":2,"max_hops":8,"summary":"ok","delivery":"queue"}`,
		http.StatusAccepted)

	// Over-budget relay (hop == max_hops): permanent 400, never a 503.
	resp := doJSONReq(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_gate_over","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","hop":8,"max_hops":8,"summary":"over","delivery":"queue"}`)
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for over-budget relay, got %d (%s)", resp.StatusCode, body)
	}

	// Forged hop=99 with max_hops<=64: rejected.
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_gate_forged","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","hop":99,"max_hops":64,"summary":"forged","delivery":"queue"}`,
		http.StatusBadRequest)

	// kind=event is exempt: an over-budget hop_limit_exceeded audit event still publishes.
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_gate_audit","team":"frontend-squad","ws":"web_ui","from":"pi_fe","kind":"event","state":"error","hop":8,"max_hops":8,"summary":"hop limit exceeded (8/8)"}`,
		http.StatusAccepted)

	// The rejected envelopes must not have been persisted.
	info, err := srv.stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	if info.State.Msgs != 2 {
		t.Fatalf("expected exactly 2 stored messages (accepted relay + audit event), got %d", info.State.Msgs)
	}
}

// TestReviewDecisionHopBudget pins the DSH ruling for the decision path: an
// over-budget decision is a permanent 4xx rejection, NOT a 503 plus outbox retry,
// and it must not leave the draft permanently claimed in the review KV.
func TestReviewDecisionHopBudget(t *testing.T) {
	t.Parallel()
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})
	ctx := context.Background()

	// An over-budget draft can never be CREATED through HTTP (the gate runs before
	// persistence), so the reachable case is a draft stored before A1 shipped, or one
	// whose parent was recorded with a higher hop afterwards. Seed that legacy draft
	// directly into the review KV to exercise the decision-path gate.
	legacy := bus.Envelope{
		ID: "evt_dec_legacy", TS: time.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
		Team: "frontend-squad", ToTeam: "platform-team", WS: "web_ui", From: "pi_fe",
		Kind: bus.KindArtifact, State: bus.StatePendingReview, Summary: "legacy over-budget draft",
		Hop: 8, MaxHops: 8,
		Delivery: bus.DeliveryQueue,
	}
	raw, err := json.Marshal(legacy)
	if err != nil {
		t.Fatalf("marshal legacy draft: %v", err)
	}
	if _, err := srv.reviewKV.Create(ctx, kvDraftPrefix+"evt_dec_legacy", raw); err != nil {
		t.Fatalf("seed legacy draft: %v", err)
	}

	// Approving it must be a permanent 400, not a 503.
	resp := doJSONReq(t, http.MethodPost, ts.URL+"/api/reviews/evt_dec_legacy/approve", "tok-board-operator", `{}`)
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for over-budget decision, got %d (%s)", resp.StatusCode, body)
	}

	// The decision claim must be rolled back: no lingering dec. record and no outbox intent.
	if _, err := srv.reviewKV.Get(ctx, kvDecisionPrefix+"evt_dec_legacy"); !errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Fatalf("expected decision claim rolled back, got err=%v", err)
	}
	srv.reviews.reconcileMu.Lock()
	_, queued := srv.reviews.outboxRetry["evt_dec_legacy"]
	_, pending := srv.reviews.outboxPending["evt_dec_legacy"]
	srv.reviews.reconcileMu.Unlock()
	if queued || pending {
		t.Fatalf("over-budget decision must not enter the outbox (queued=%v pending=%v)", queued, pending)
	}

	// The draft is still pending, so a corrected (in-budget) retry path is not permanently blocked.
	listBody := expectJSON(t, http.MethodGet, ts.URL+"/api/reviews", "tok-frontend-agent", http.StatusOK)
	var list struct {
		Reviews []struct {
			DraftID string `json:"draft_id"`
			Status  string `json:"status"`
		} `json:"reviews"`
	}
	if err := json.Unmarshal(listBody, &list); err != nil {
		t.Fatalf("unmarshal reviews: %v", err)
	}
	found := false
	for _, r := range list.Reviews {
		if r.DraftID == "evt_dec_legacy" {
			found = true
			if r.Status != "pending" {
				t.Fatalf("expected draft to return to pending after rollback, got %q", r.Status)
			}
		}
	}
	if !found {
		t.Fatal("expected evt_dec_legacy to still be listed")
	}
}
