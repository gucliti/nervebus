package main

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"

	"github.com/nats-io/nats.go/jetstream"
)

func seedPendingDecision(t *testing.T, kv jetstream.KeyValue, id string) {
	t.Helper()
	nowTS := time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
	draft := bus.Envelope{
		ID: id, TS: nowTS, Team: "team-a", ToTeam: "team-b", WS: "ws_a", From: "pi_a",
		Kind: bus.KindArtifact, State: bus.StatePendingReview, Summary: "pending " + id,
	}
	draftRaw, _ := json.Marshal(draft)
	if _, err := kv.Create(context.Background(), kvDraftPrefix+id, draftRaw); err != nil {
		t.Fatalf("seed draft %s: %v", id, err)
	}
	dec := reviewDecisionRecord{
		Status: "approved", PendingPublish: true,
		Event: bus.Envelope{
			ID: "evt_apv_" + id, TS: nowTS, DraftID: id, CorrID: id,
			Team: "team-a", ToTeam: "team-b", WS: "ws_a", From: "pi_a",
			Kind: bus.KindArtifact, ApprovedBy: "human_ops", Summary: "approved " + id,
		},
	}
	decRaw, _ := json.Marshal(dec)
	if _, err := kv.Create(context.Background(), kvDecisionPrefix+id, decRaw); err != nil {
		t.Fatalf("seed decision %s: %v", id, err)
	}
}

func startOutboxTestServer(t *testing.T, ctx context.Context, suffix string) *Server {
	t.Helper()
	natsURL := testutil.StartNATS(t)
	nc, js, stream, err := bus.ConnectAndEnsureStream(context.Background(), natsURL, "outbox-"+suffix)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)
	kv, err := bus.EnsureReviewKV(context.Background(), js)
	if err != nil {
		t.Fatalf("kv: %v", err)
	}
	return &Server{nc: nc, js: js, stream: stream, reviewKV: kv, shutdownCtx: ctx}
}

// TestOutboxAsyncShutdown verifies read non-blocking, semaphore=1 cap, and shutdown cancellation.
func TestOutboxAsyncShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	srv := startOutboxTestServer(t, ctx, "async")
	seedPendingDecision(t, srv.reviewKV, "d_async_1")
	seedPendingDecision(t, srv.reviewKV, "d_async_2")

	started := make(chan string, 4)
	release := make(chan struct{})
	var concurrent, peak atomic.Int32
	srv.reviews.publishFn = func(pctx context.Context, js jetstream.JetStream, env *bus.Envelope) (string, *jetstream.PubAck, error) {
		if n := concurrent.Add(1); n > peak.Load() {
			peak.Store(n)
		}
		defer concurrent.Add(-1)
		started <- env.DraftID
		select {
		case <-release:
			return bus.PublishEnvelope(pctx, js, env)
		case <-pctx.Done():
			return "", nil, pctx.Err()
		}
	}

	reqCtx, reqCancel := context.WithCancel(context.Background())
	start := time.Now()
	_, err := srv.loadAllReviewsFromKV(reqCtx)
	reqCancel() // Cancel caller ctx immediately; background reconcile must survive via shutdownCtx.
	if err != nil {
		t.Fatalf("loadAllReviewsFromKV: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("read path blocked on reconcile: %v", elapsed)
	}

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("reconcile goroutine did not start")
	}
	// Semaphore=1 ensures at most one reconcile runs at a time even with 2 pending drafts.
	if len(started) != 0 || peak.Load() != 1 {
		t.Fatalf("expected semaphore=1 serialization, started=%d peak=%d", len(started), peak.Load())
	}

	close(release)
	srv.reviews.reconcileWG.Wait()

	// Unstarted 2nd draft must not have been poisoned on cooldown when semaphore was busy.
	if _, err := srv.loadAllReviewsFromKV(context.Background()); err != nil {
		t.Fatalf("second read failed: %v", err)
	}
	srv.reviews.reconcileWG.Wait()
	waitOutboxHealed(t, srv.reviewKV, "d_async_1")
	waitOutboxHealed(t, srv.reviewKV, "d_async_2")

	// Shutdown cancels in-flight blocked reconcile promptly.
	seedPendingDecision(t, srv.reviewKV, "d_async_shutdown")
	block := make(chan struct{})
	srv.reviews.publishFn = func(pctx context.Context, _ jetstream.JetStream, env *bus.Envelope) (string, *jetstream.PubAck, error) {
		close(block)
		<-pctx.Done()
		return "", nil, pctx.Err()
	}
	if _, _, err := srv.loadReviewFromKV(context.Background(), "d_async_shutdown"); err != nil {
		t.Fatalf("loadReviewFromKV shutdown draft: %v", err)
	}
	<-block
	cancel()
	done := make(chan struct{})
	go func() {
		srv.reviews.reconcileWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("reconcile did not exit on shutdown cancel")
	}
}

// TestOutboxRetry verifies transient failure releases semaphore and retries cleanly after cooldown.
func TestOutboxRetry(t *testing.T) {
	srv := startOutboxTestServer(t, context.Background(), "retry")
	t.Cleanup(srv.reviews.reconcileWG.Wait)
	seedPendingDecision(t, srv.reviewKV, "d_retry_1")

	var attempts atomic.Int32
	srv.reviews.publishFn = func(pctx context.Context, js jetstream.JetStream, env *bus.Envelope) (string, *jetstream.PubAck, error) {
		if attempts.Add(1) == 1 {
			return "", nil, errors.New("transient publish error")
		}
		return bus.PublishEnvelope(pctx, js, env)
	}

	if _, _, err := srv.loadReviewFromKV(context.Background(), "d_retry_1"); err != nil {
		t.Fatalf("first read: %v", err)
	}
	srv.reviews.reconcileWG.Wait()
	if attempts.Load() != 1 {
		t.Fatalf("expected 1 failed attempt, got %d", attempts.Load())
	}

	// Expire cooldown and re-read; semaphore was released and retry succeeds.
	srv.reviews.reconcileMu.Lock()
	srv.reviews.reconcileAt["d_retry_1"] = time.Now().Add(-outboxReconcileCooldown - time.Second)
	srv.reviews.reconcileMu.Unlock()

	if _, _, err := srv.loadReviewFromKV(context.Background(), "d_retry_1"); err != nil {
		t.Fatalf("retry read: %v", err)
	}
	srv.reviews.reconcileWG.Wait()
	waitOutboxHealed(t, srv.reviewKV, "d_retry_1")
	if attempts.Load() != 2 {
		t.Fatalf("expected 2 total attempts after retry, got %d", attempts.Load())
	}
}
