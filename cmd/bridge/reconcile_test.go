package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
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
		Delivery: bus.DeliveryQueue,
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
			Delivery: bus.DeliveryQueue,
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
	t.Parallel()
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

func assertTransientOutboxHeals(t *testing.T, suffix, draftID string, retryFn func(*Server)) {
	t.Helper()
	srv, attempts := setupTransientOutbox(t, suffix, draftID)
	if _, _, err := srv.loadReviewFromKV(context.Background(), draftID); err != nil {
		t.Fatalf("first read: %v", err)
	}
	srv.reviews.reconcileWG.Wait()
	if attempts.Load() != 1 {
		t.Fatalf("expected 1 failed attempt, got %d", attempts.Load())
	}
	srv.reconcileDueRetries(context.Background(), time.Now())
	srv.reviews.reconcileWG.Wait()
	if attempts.Load() != 1 {
		t.Fatalf("expected retry suppressed during backoff, got %d attempts", attempts.Load())
	}
	srv.reviews.reconcileMu.Lock()
	srv.reviews.reconcileAt[draftID].lastAttempt = time.Now().Add(-outboxBackoffCap - time.Second)
	srv.reviews.reconcileMu.Unlock()
	retryFn(srv)
	srv.reviews.reconcileWG.Wait()
	waitOutboxHealed(t, srv.reviewKV, draftID)
	if attempts.Load() != 2 {
		t.Fatalf("expected 2 total attempts after retry, got %d", attempts.Load())
	}
}

// TestOutboxRetry verifies transient failure releases the worker and retries cleanly after
// cooldown via both review reads and reconcileDueRetries.
func TestOutboxRetry(t *testing.T) {
	t.Parallel()
	t.Run("review_read", func(t *testing.T) {
		assertTransientOutboxHeals(t, "retry", "d_retry_1", func(srv *Server) {
			if _, _, err := srv.loadReviewFromKV(context.Background(), "d_retry_1"); err != nil {
				t.Fatalf("retry read: %v", err)
			}
		})
	})
	t.Run("reconcile_due_retries", func(t *testing.T) {
		assertTransientOutboxHeals(t, "retrydue", "d_due_1", func(srv *Server) {
			srv.reconcileDueRetries(context.Background(), time.Now())
		})
	})
}

// TestOutboxStaleReplay verifies that a pending_publish decision older than the
// 5-minute DuplicatesWindow is still replayed to AGENTS_STREAM (at-least-once) and that the
// KV record is cleared, so an approved decision is never lost after a long NATS outage.
func TestOutboxStaleReplay(t *testing.T) {
	t.Parallel()
	srv := startOutboxTestServer(t, context.Background(), "longoutage")
	t.Cleanup(srv.reviews.reconcileWG.Wait)

	oldTS := time.Now().UTC().Add(-bus.DuplicatesWindow - time.Minute).Format("2006-01-02T15:04:05.000Z")
	draft := bus.Envelope{
		ID: "d_long_1", TS: oldTS, Team: "team-a", ToTeam: "team-b", WS: "ws_a", From: "pi_a",
		Kind: bus.KindArtifact, State: bus.StatePendingReview, Summary: "pending long outage",
		Delivery: bus.DeliveryQueue,
	}
	draftRaw, _ := json.Marshal(draft)
	if _, err := srv.reviewKV.Create(context.Background(), kvDraftPrefix+"d_long_1", draftRaw); err != nil {
		t.Fatalf("seed draft: %v", err)
	}
	dec := reviewDecisionRecord{
		Status: "approved", PendingPublish: true,
		Event: bus.Envelope{
			ID: "evt_apv_d_long_1", TS: oldTS, DraftID: "d_long_1", CorrID: "d_long_1",
			Team: "team-a", ToTeam: "team-b", WS: "ws_a", From: "pi_a",
			Kind: bus.KindArtifact, ApprovedBy: "human_ops", Summary: "approved long outage",
			Delivery: bus.DeliveryQueue,
		},
	}
	decRaw, _ := json.Marshal(dec)
	if _, err := srv.reviewKV.Create(context.Background(), kvDecisionPrefix+"d_long_1", decRaw); err != nil {
		t.Fatalf("seed decision: %v", err)
	}

	// Create the verifying consumer BEFORE triggering the replay so DeliverNewPolicy
	// sees the message once the reconcile goroutine publishes it.
	cons, err := srv.stream.CreateOrUpdateConsumer(context.Background(), jetstream.ConsumerConfig{
		Durable:       "outage_verify",
		DeliverPolicy: jetstream.DeliverNewPolicy,
		FilterSubject: "agents.inbox.team-b.>",
	})
	if err != nil {
		t.Fatalf("create consumer: %v", err)
	}

	// A review read triggers the async outbox reconcile; the stale entry must heal.
	if _, _, err := srv.loadReviewFromKV(context.Background(), "d_long_1"); err != nil {
		t.Fatalf("loadReviewFromKV: %v", err)
	}
	waitOutboxHealed(t, srv.reviewKV, "d_long_1")

	// The replayed decision must be on AGENTS_STREAM at the cross-team inbox subject.
	batch, err := cons.Fetch(1, jetstream.FetchMaxWait(2*time.Second))
	if err != nil {
		t.Fatalf("fetch replayed decision: %v", err)
	}
	found := false
	for msg := range batch.Messages() {
		var env bus.Envelope
		if json.Unmarshal(msg.Data(), &env) == nil && env.ID == "evt_apv_d_long_1" {
			found = true
		}
		_ = msg.Ack()
	}
	if !found {
		t.Fatal("replayed decision evt_apv_d_long_1 not found on AGENTS_STREAM")
	}
}

// TestOutboxPublishOnce verifies that when the AGENTS_STREAM publish succeeds but the
// KV mark fails, outbox retries re-run ONLY the KV mark (publishFn is called exactly once,
// never re-publishing) and clear PendingPublish once the KV Put recovers.
func TestOutboxPublishOnce(t *testing.T) {
	t.Parallel()
	srv := startOutboxTestServer(t, context.Background(), "markfail")
	t.Cleanup(srv.reviews.reconcileWG.Wait)
	seedPendingDecision(t, srv.reviewKV, "d_mark_1")

	var publishCalls, markCalls atomic.Int32
	srv.reviews.publishFn = func(pctx context.Context, js jetstream.JetStream, env *bus.Envelope) (string, *jetstream.PubAck, error) {
		publishCalls.Add(1)
		return bus.PublishEnvelope(pctx, js, env)
	}
	srv.reviews.markFn = func(pctx context.Context, draftID, status string, env bus.Envelope) error {
		if markCalls.Add(1) == 1 {
			return errors.New("transient kv put failure") // first KV mark fails; publish already confirmed
		}
		return srv.markReviewPublished(pctx, draftID, status, env)
	}

	// First read: publish succeeds, mark fails -> outbox keeps the claim and backs off.
	if _, _, err := srv.loadReviewFromKV(context.Background(), "d_mark_1"); err != nil {
		t.Fatalf("first read: %v", err)
	}
	srv.reviews.reconcileWG.Wait()
	if publishCalls.Load() != 1 {
		t.Fatalf("expected 1 publish call, got %d", publishCalls.Load())
	}
	if markCalls.Load() != 1 {
		t.Fatalf("expected 1 failed mark call, got %d", markCalls.Load())
	}
	entry, err := srv.reviewKV.Get(context.Background(), kvDecisionPrefix+"d_mark_1")
	if err != nil {
		t.Fatalf("get decision: %v", err)
	}
	var rec reviewDecisionRecord
	if json.Unmarshal(entry.Value(), &rec) != nil || !rec.PendingPublish {
		t.Fatal("expected claim still pending after mark failure")
	}

	// Expire the backoff window and re-read: the publish-confirmed set must suppress a
	// second publish, and the recovered KV mark clears PendingPublish.
	srv.reviews.reconcileMu.Lock()
	if bo := srv.reviews.reconcileAt["d_mark_1"]; bo != nil {
		bo.lastAttempt = time.Now().Add(-outboxBackoffCap - time.Second)
	}
	srv.reviews.reconcileMu.Unlock()

	if _, _, err := srv.loadReviewFromKV(context.Background(), "d_mark_1"); err != nil {
		t.Fatalf("retry read: %v", err)
	}
	srv.reviews.reconcileWG.Wait()
	waitOutboxHealed(t, srv.reviewKV, "d_mark_1")
	if publishCalls.Load() != 1 {
		t.Fatalf("expected publishFn called exactly once, got %d", publishCalls.Load())
	}
	if markCalls.Load() != 2 {
		t.Fatalf("expected 2 mark calls (fail then succeed), got %d", markCalls.Load())
	}
}

// TestApproveMarkFail verifies the HTTP approve path: when the AGENTS_STREAM
// publish succeeds but the KV mark fails, the handler still returns 202 Accepted (the
// decision is already on the stream), records publishConfirmed, and the subsequent
// reconcile only re-marks without re-publishing.
func TestApproveMarkFail(t *testing.T) {
	t.Parallel()
	natsURL := startLocalNATS(t)
	ts, srv := newReplicaBridge(t, natsURL, "bridge-approve-markfail")

	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_amf_1","corr_id":"amf_1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"spec","state":"pending_review","summary":"Approve mark fail","delivery":"queue"}`, http.StatusAccepted)

	// Inject a KV mark failure AFTER the publish succeeds: approve must still return 202.
	var markCalls atomic.Int32
	srv.reviews.markFn = func(pctx context.Context, draftID, status string, env bus.Envelope) error {
		if markCalls.Add(1) == 1 {
			return errors.New("transient kv put failure")
		}
		return srv.markReviewPublished(pctx, draftID, status, env)
	}
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_amf_1/approve", "tok-board-operator", `{}`, http.StatusAccepted)

	// publishConfirmed must be recorded so the reconcile re-marks without re-publishing.
	if !srv.outboxPublishConfirmed("evt_amf_1") {
		t.Fatal("expected publishConfirmed to be recorded after approve")
	}

	// A review read triggers the reconcile: it must re-mark only (publishFn untouched).
	// Expire the mark-failure backoff window first so the retry is not suppressed.
	srv.reviews.reconcileMu.Lock()
	if bo := srv.reviews.reconcileAt["evt_amf_1"]; bo != nil {
		bo.lastAttempt = time.Now().Add(-outboxBackoffCap - time.Second)
	}
	srv.reviews.reconcileMu.Unlock()
	var publishCalls atomic.Int32
	srv.reviews.publishFn = func(pctx context.Context, js jetstream.JetStream, env *bus.Envelope) (string, *jetstream.PubAck, error) {
		publishCalls.Add(1)
		return bus.PublishEnvelope(pctx, js, env)
	}
	expectStatus(t, http.MethodGet, ts.URL+"/api/reviews", "tok-board-operator", "", http.StatusOK)
	waitOutboxHealed(t, srv.reviewKV, "evt_amf_1")
	srv.reviews.reconcileWG.Wait()
	if publishCalls.Load() != 0 {
		t.Fatalf("expected reconcile to re-mark only (no re-publish), got %d publish calls", publishCalls.Load())
	}
	if markCalls.Load() < 2 {
		t.Fatalf("expected the mark to be retried and succeed, got %d mark calls", markCalls.Load())
	}
}

// TestOutboxStaleSnapshot verifies that reconcileOutboxDecision called with a stale
// PendingPublish=true snapshot does NOT re-publish when the live KV record is already
// confirmed or gone: outboxClaimStillPending must short-circuit the heal, so publishFn and
// markFn are never called and reconcileAt is cleaned up. Covers BOTH the KV-confirmed
// (PendingPublish=false) and KV-gone (ErrKeyNotFound) paths.
func TestOutboxStaleSnapshot(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		clearKV bool // true: delete the decision key (ErrKeyNotFound); false: mark it confirmed
	}{
		{name: "kv_confirmed"},
		{name: "kv_gone", clearKV: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := startOutboxTestServer(t, context.Background(), "stale-"+tc.name)
			t.Cleanup(srv.reviews.reconcileWG.Wait)
			seedPendingDecision(t, srv.reviewKV, "d_stale_1")

			// Make the live KV record no longer a pending claim, WITHOUT pre-seeding
			// publishConfirmed, so the heal must go through outboxClaimStillPending.
			if tc.clearKV {
				if err := srv.reviewKV.Delete(context.Background(), kvDecisionPrefix+"d_stale_1"); err != nil {
					t.Fatalf("delete decision: %v", err)
				}
			} else {
				entry, err := srv.reviewKV.Get(context.Background(), kvDecisionPrefix+"d_stale_1")
				if err != nil {
					t.Fatalf("get decision: %v", err)
				}
				var rec reviewDecisionRecord
				if err := json.Unmarshal(entry.Value(), &rec); err != nil {
					t.Fatalf("unmarshal decision: %v", err)
				}
				rec.PendingPublish = false
				recRaw, _ := json.Marshal(rec)
				if _, err := srv.reviewKV.Put(context.Background(), kvDecisionPrefix+"d_stale_1", recRaw); err != nil {
					t.Fatalf("put confirmed decision: %v", err)
				}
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

			// Hand the reconcile a STALE snapshot (PendingPublish=true) while KV is no longer pending.
			stale := reviewDecisionRecord{
				Status: "approved", PendingPublish: true,
				Event: bus.Envelope{ID: "evt_apv_d_stale_1", TS: time.Now().UTC().Format(time.RFC3339Nano), DraftID: "d_stale_1", CorrID: "d_stale_1", Team: "team-a", ToTeam: "team-b", WS: "ws_a", From: "pi_a", Kind: bus.KindArtifact, ApprovedBy: "human_ops", Summary: "stale", Delivery: bus.DeliveryQueue},
			}
			srv.reconcileOutboxDecision(context.Background(), "d_stale_1", &stale)
			srv.reviews.reconcileWG.Wait()

			if publishCalls.Load() != 0 {
				t.Fatalf("expected no re-publish for a stale snapshot, got %d publish calls", publishCalls.Load())
			}
			if markCalls.Load() != 0 {
				t.Fatalf("expected no mark for a stale snapshot, got %d mark calls", markCalls.Load())
			}
			if srv.outboxPublishConfirmed("d_stale_1") {
				t.Fatal("expected publishConfirmed to be cleaned up for a stale snapshot")
			}
			srv.reviews.reconcileMu.Lock()
			_, stillTracked := srv.reviews.reconcileAt["d_stale_1"]
			srv.reviews.reconcileMu.Unlock()
			if stillTracked {
				t.Fatal("expected reconcileAt to be cleaned up for a stale snapshot")
			}
		})
	}
}

// TestOutboxConfirmedGone verifies the reorder: runOutboxHeal re-checks KV
// BEFORE checking publishConfirmed, so a stale publishConfirmed=true + KV-gone (expired or
// deleted by another replica) calls recordOutboxSuccess (cleaning both maps) without
// resurrecting the key via Put or re-publishing.
func TestOutboxConfirmedGone(t *testing.T) {
	t.Parallel()
	srv := startOutboxTestServer(t, context.Background(), "confirmed-gone")
	t.Cleanup(srv.reviews.reconcileWG.Wait)
	seedPendingDecision(t, srv.reviewKV, "d_gone_1")

	// Simulate the HTTP approve path having published and recorded publishConfirmed, then
	// the KV decision expiring/deleted before the reconcile's KV mark could land.
	srv.setOutboxPublishConfirmed("d_gone_1")
	if err := srv.reviewKV.Delete(context.Background(), kvDecisionPrefix+"d_gone_1"); err != nil {
		t.Fatalf("delete decision: %v", err)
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

	stale := reviewDecisionRecord{
		Status: "approved", PendingPublish: true,
		Event: bus.Envelope{ID: "evt_apv_d_gone_1", TS: time.Now().UTC().Format(time.RFC3339Nano), DraftID: "d_gone_1", CorrID: "d_gone_1", Team: "team-a", ToTeam: "team-b", WS: "ws_a", From: "pi_a", Kind: bus.KindArtifact, ApprovedBy: "human_ops", Summary: "gone", Delivery: bus.DeliveryQueue},
	}
	srv.reconcileOutboxDecision(context.Background(), "d_gone_1", &stale)
	srv.reviews.reconcileWG.Wait()

	if publishCalls.Load() != 0 {
		t.Fatalf("expected no re-publish when KV is gone, got %d publish calls", publishCalls.Load())
	}
	if markCalls.Load() != 0 {
		t.Fatalf("expected no mark (key is gone, must not resurrect), got %d mark calls", markCalls.Load())
	}
	if _, err := srv.reviewKV.Get(context.Background(), kvDecisionPrefix+"d_gone_1"); !errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Fatalf("expected the KV key to stay deleted, got err=%v", err)
	}
	if srv.outboxPublishConfirmed("d_gone_1") {
		t.Fatal("expected publishConfirmed to be cleaned up")
	}
	srv.reviews.reconcileMu.Lock()
	_, stillTracked := srv.reviews.reconcileAt["d_gone_1"]
	srv.reviews.reconcileMu.Unlock()
	if stillTracked {
		t.Fatal("expected reconcileAt to be cleaned up")
	}
}

// TestOutboxMultiDraftDrain verifies a single loadAllReviewsFromKV scan drains ALL
// pending_publish drafts sequentially (concurrency=1) without dropping the 2nd..Nth.
func TestOutboxMultiDraftDrain(t *testing.T) {
	t.Parallel()
	srv := startOutboxTestServer(t, context.Background(), "multidrain")
	t.Cleanup(srv.reviews.reconcileWG.Wait)
	for _, id := range []string{"d_multi_1", "d_multi_2", "d_multi_3"} {
		seedPendingDecision(t, srv.reviewKV, id)
	}
	var active, peak atomic.Int32
	srv.reviews.publishFn = func(pctx context.Context, js jetstream.JetStream, env *bus.Envelope) (string, *jetstream.PubAck, error) {
		if n := active.Add(1); n > peak.Load() {
			peak.Store(n)
		}
		defer active.Add(-1)
		return bus.PublishEnvelope(pctx, js, env)
	}
	if _, err := srv.loadAllReviewsFromKV(context.Background()); err != nil {
		t.Fatalf("loadAllReviewsFromKV: %v", err)
	}
	srv.reviews.reconcileWG.Wait()
	for _, id := range []string{"d_multi_1", "d_multi_2", "d_multi_3"} {
		waitOutboxHealed(t, srv.reviewKV, id)
	}
	if peak.Load() != 1 {
		t.Fatalf("expected serialized drain peak=1, got %d", peak.Load())
	}
}

func setupTransientOutbox(t *testing.T, suffix, draftID string) (*Server, *atomic.Int32) {
	t.Helper()
	srv := startOutboxTestServer(t, context.Background(), suffix)
	t.Cleanup(srv.reviews.reconcileWG.Wait)
	seedPendingDecision(t, srv.reviewKV, draftID)
	var attempts atomic.Int32
	srv.reviews.publishFn = func(pctx context.Context, js jetstream.JetStream, env *bus.Envelope) (string, *jetstream.PubAck, error) {
		if attempts.Add(1) == 1 {
			return "", nil, errors.New("transient publish error")
		}
		return bus.PublishEnvelope(pctx, js, env)
	}
	return srv, &attempts
}
