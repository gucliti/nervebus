package main

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/nats-io/nats.go/jetstream"
)

// TestOutboxHopSettles pins the A1 invariant on the heal path. The direct
// decision path already returns 400 and rolls the claim back, but a decision that was
// left pending_publish=true (pre-A1 record, or a claim written before the gate landed)
// reaches the same gate through runOutboxHeal. Because an exhausted hop budget can never
// heal, the heal must SETTLE it — roll the claim back and clear the retry — instead of
// recording a transient failure and requeueing it forever.
func TestOutboxHopSettles(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv := startOutboxTestServer(t, ctx, "hopbudget")
	t.Cleanup(srv.reviews.reconcileWG.Wait)
	seedPendingDecision(t, srv.reviewKV, "d_hop_over")

	// Rewrite the seeded decision event so it is already at its budget: hop == max_hops
	// is exactly what the gate rejects.
	entry, err := srv.reviewKV.Get(ctx, kvDecisionPrefix+"d_hop_over")
	if err != nil {
		t.Fatalf("get decision: %v", err)
	}
	var rec reviewDecisionRecord
	if err := json.Unmarshal(entry.Value(), &rec); err != nil {
		t.Fatalf("unmarshal decision: %v", err)
	}
	rec.Event.Hop = 8
	rec.Event.MaxHops = 8
	recRaw, _ := json.Marshal(rec)
	if _, err := srv.reviewKV.Put(ctx, kvDecisionPrefix+"d_hop_over", recRaw); err != nil {
		t.Fatalf("put over-budget decision: %v", err)
	}

	var publishCalls, markCalls atomic.Int32
	srv.reviews.publishFn = func(pctx context.Context, js jetstream.JetStream, env *bus.Envelope) (string, *jetstream.PubAck, error) {
		publishCalls.Add(1)
		return bus.PublishEnvelope(pctx, js, env)
	}
	srv.reviews.markFn = func(pctx context.Context, draftID, status string, env bus.Envelope) error {
		markCalls.Add(1)
		return nil
	}

	srv.reconcileOutboxDecision(ctx, "d_hop_over", &rec)
	srv.reviews.reconcileWG.Wait()

	// The gate rejects BEFORE publishPreparedEnvelope, so pubFn must never be reached and
	// nothing may be marked published.
	if publishCalls.Load() != 0 {
		t.Fatalf("gate must reject before publishing, got %d publish calls", publishCalls.Load())
	}
	if markCalls.Load() != 0 {
		t.Fatalf("a rejected decision must never be marked published, got %d mark calls", markCalls.Load())
	}

	// Settled permanently: the claim is rolled back and nothing is left queued.
	if _, err := srv.reviewKV.Get(ctx, kvDecisionPrefix+"d_hop_over"); !errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Fatalf("expected decision claim rolled back, got err=%v", err)
	}
	srv.reviews.reconcileMu.Lock()
	_, retrying := srv.reviews.outboxRetry["d_hop_over"]
	_, pending := srv.reviews.outboxPending["d_hop_over"]
	_, backingOff := srv.reviews.reconcileAt["d_hop_over"]
	srv.reviews.reconcileMu.Unlock()
	if retrying || pending || backingOff {
		t.Fatalf("over-budget heal must settle, not retry (retry=%v pending=%v backoff=%v)", retrying, pending, backingOff)
	}

	// The draft itself must still be readable and still pending: rolling back the claim
	// returns it to the pending state instead of leaving it permanently decided.
	rec2, found, err := srv.loadReviewFromKV(ctx, "d_hop_over")
	if err != nil {
		t.Fatalf("load review after rollback: %v", err)
	}
	if !found || rec2.Status != "pending" {
		t.Fatalf("expected draft d_hop_over to return to pending, found=%v status=%q", found, rec2.Status)
	}
}

// TestOutboxTransientRetries is the control for the test above: a transient
// publish failure must keep the existing at-least-once behaviour (record backoff, stay
// queued), proving the hop gate did not turn every outbox error into a settlement.
func TestOutboxTransientRetries(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv := startOutboxTestServer(t, ctx, "hopbudget-transient")
	t.Cleanup(srv.reviews.reconcileWG.Wait)
	seedPendingDecision(t, srv.reviewKV, "d_transient_1")

	srv.reviews.publishFn = func(pctx context.Context, js jetstream.JetStream, env *bus.Envelope) (string, *jetstream.PubAck, error) {
		return "", nil, errors.New("transient publish error")
	}
	srv.reviews.markFn = func(pctx context.Context, draftID, status string, env bus.Envelope) error {
		t.Fatal("mark must not run when the publish failed transiently")
		return nil
	}

	entry, err := srv.reviewKV.Get(ctx, kvDecisionPrefix+"d_transient_1")
	if err != nil {
		t.Fatalf("get decision: %v", err)
	}
	var rec reviewDecisionRecord
	if err := json.Unmarshal(entry.Value(), &rec); err != nil {
		t.Fatalf("unmarshal decision: %v", err)
	}

	srv.reconcileOutboxDecision(ctx, "d_transient_1", &rec)
	srv.reviews.reconcileWG.Wait()

	// Transient failure: the claim is NOT rolled back and the draft is queued for retry.
	if _, err := srv.reviewKV.Get(ctx, kvDecisionPrefix+"d_transient_1"); err != nil {
		t.Fatalf("transient failure must keep the pending claim, got err=%v", err)
	}
	srv.reviews.reconcileMu.Lock()
	_, retrying := srv.reviews.outboxRetry["d_transient_1"]
	bo := srv.reviews.reconcileAt["d_transient_1"]
	srv.reviews.reconcileMu.Unlock()
	if !retrying {
		t.Fatal("transient publish failure must stay queued for retry")
	}
	if bo == nil || bo.failures != 1 {
		t.Fatalf("expected one recorded failure, got %+v", bo)
	}
}
