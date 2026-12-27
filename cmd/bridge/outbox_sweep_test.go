package main

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
)

// TestSweepDecisionOutbox seeds crashed claims before any HTTP traffic and checks the boot
// sweep alone publishes and confirms them, skipping settled and unreadable records.
func TestSweepDecisionOutbox(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv := startOutboxTestServer(t, ctx, "sweep")
	t.Cleanup(srv.reviews.reconcileWG.Wait)
	seedPendingDecision(t, srv.reviewKV, "d_sweep_1")
	seedPendingDecision(t, srv.reviewKV, "d_sweep_2")
	seedPendingDecision(t, srv.reviewKV, "d_sweep_done")
	settled, _ := readDecision(t, srv, "d_sweep_done")
	if err := srv.markReviewPublished(ctx, "d_sweep_done", "approved", settled.Event); err != nil {
		t.Fatalf("mark settled: %v", err)
	}
	if _, err := srv.reviewKV.Put(ctx, kvDecisionPrefix+"d_sweep_bad", []byte("{not-json")); err != nil {
		t.Fatalf("seed corrupt: %v", err)
	}
	// Pending but with no event to publish: nothing to heal, so it must not be counted.
	if _, err := srv.reviewKV.Put(ctx, kvDecisionPrefix+"d_sweep_noevent", []byte(`{"status":"approved","pending_publish":true,"event":{}}`)); err != nil {
		t.Fatalf("seed no-event: %v", err)
	}
	// Withdrawn with a leftover event id: the status alone must keep it out of the heal queue.
	if _, err := srv.reviewKV.Put(ctx, kvDecisionPrefix+"d_sweep_withdrawn", []byte(`{"status":"withdrawn","pending_publish":true,"event":{"id":"evt_sweep_wd"}}`)); err != nil {
		t.Fatalf("seed withdrawn: %v", err)
	}
	before, err := srv.stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}

	queued, err := srv.sweepDecisionOutbox(ctx)
	if err != nil || queued != 2 {
		t.Fatalf("sweep queued=%d err=%v, want 2 nil", queued, err)
	}
	srv.reviews.reconcileWG.Wait()
	waitOutboxHealed(t, srv.reviewKV, "d_sweep_1")
	waitOutboxHealed(t, srv.reviewKV, "d_sweep_2")
	after, err := srv.stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	if got := after.State.Msgs - before.State.Msgs; got != 2 {
		t.Fatalf("sweep published %d decisions, want exactly 2 (settled and corrupt records skipped)", got)
	}
	if again, err := srv.sweepDecisionOutbox(ctx); err != nil || again != 0 {
		t.Fatalf("second sweep queued=%d err=%v, want 0 nil", again, err)
	}
}

// TestSweepBadTS: a claim whose event ts is missing or unparseable must not be
// auto-republished by the boot sweep, and must stay pending in KV.
func TestSweepBadTS(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv := startOutboxTestServer(t, ctx, "sweep-badts")
	t.Cleanup(srv.reviews.reconcileWG.Wait)
	for id, ts := range map[string]string{"d_ts_missing": "", "d_ts_garbage": "not-a-time"} {
		seedPendingDecision(t, srv.reviewKV, id)
		dec, _ := readDecision(t, srv, id)
		dec.Event.TS = ts
		raw, err := json.Marshal(dec)
		if err != nil {
			t.Fatalf("marshal %s: %v", id, err)
		}
		if _, err := srv.reviewKV.Put(ctx, kvDecisionPrefix+id, raw); err != nil {
			t.Fatalf("put %s: %v", id, err)
		}
	}
	before, err := srv.stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	if _, err := srv.sweepDecisionOutbox(ctx); err != nil {
		t.Fatalf("sweep: %v", err)
	}
	srv.reviews.reconcileWG.Wait()
	after, err := srv.stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	if after.State.Msgs != before.State.Msgs {
		t.Fatalf("bad-ts claims were republished: msgs %d -> %d", before.State.Msgs, after.State.Msgs)
	}
	for _, id := range []string{"d_ts_missing", "d_ts_garbage"} {
		if dec, _ := readDecision(t, srv, id); !dec.PendingPublish {
			t.Fatalf("%s must stay pending, got %+v", id, dec)
		}
	}
}

func TestSweepDecisionOutboxEmpty(t *testing.T) {
	t.Parallel()
	srv := startOutboxTestServer(t, context.Background(), "sweep-empty")
	if n, err := srv.sweepDecisionOutbox(context.Background()); err != nil || n != 0 {
		t.Fatalf("empty bucket: queued=%d err=%v, want 0 nil", n, err)
	}
}

// TestRollbackDecisionIsCAS checks that a rollback holding a stale claim revision cannot
// delete a decision another path already confirmed, while the matching revision can.
func TestRollbackDecisionIsCAS(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv := startOutboxTestServer(t, ctx, "rollback-cas")
	seedPendingDecision(t, srv.reviewKV, "d_cas_1")
	pending, claimRev := readDecision(t, srv, "d_cas_1")
	if err := srv.markReviewPublished(ctx, "d_cas_1", "approved", pending.Event); err != nil {
		t.Fatalf("mark confirmed: %v", err)
	}

	srv.rollbackReviewCAS(ctx, kvDecisionPrefix, "d_cas_1", claimRev)
	if dec, _ := readDecision(t, srv, "d_cas_1"); dec.PendingPublish || dec.Status != "approved" {
		t.Fatalf("stale-revision rollback clobbered the confirmed decision: %+v", dec)
	}
	srv.rollbackReviewCAS(ctx, kvDecisionPrefix, "d_cas_1", 0)
	if _, err := srv.reviewKV.Get(ctx, kvDecisionPrefix+"d_cas_1"); err != nil {
		t.Fatalf("rev 0 rollback must be a no-op: %v", err)
	}
	_, curRev := readDecision(t, srv, "d_cas_1")
	srv.rollbackReviewCAS(ctx, kvDecisionPrefix, "d_cas_1", curRev)
	if _, err := srv.reviewKV.Get(ctx, kvDecisionPrefix+"d_cas_1"); !errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Fatalf("matching-revision rollback must delete the claim, got err=%v", err)
	}
}

// readDecision returns the stored decision and its KV revision.
func readDecision(t *testing.T, srv *Server, id string) (dec reviewDecisionRecord, rev uint64) {
	t.Helper()
	entry, err := srv.reviewKV.Get(context.Background(), kvDecisionPrefix+id)
	if err == nil {
		err = json.Unmarshal(entry.Value(), &dec)
	}
	if err != nil {
		t.Fatalf("read decision %s: %v", id, err)
	}
	return dec, entry.Revision()
}
