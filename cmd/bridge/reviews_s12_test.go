package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/nats-io/nats.go/jetstream"
)

func TestReviewsKVAuthoritative(t *testing.T) {
	t.Parallel()
	natsURL := startLocalNATS(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	nc, js, stream, err := bus.ConnectAndEnsureStream(ctx, natsURL, "bridge-s12-test")
	if err != nil {
		t.Fatalf("connect nats: %v", err)
	}
	t.Cleanup(nc.Close)
	reviewKV, err := bus.EnsureReviewKV(ctx, js)
	if err != nil {
		t.Fatalf("ensure review kv: %v", err)
	}
	auth, err := LoadAuthFile(filepath.Join("..", "..", "auth.example.json"))
	if err != nil {
		t.Fatalf("load auth: %v", err)
	}

	// Publish a direct-NATS draft bypassing KV (direct-NATS stream fallback was removed in R6b).
	draft := &bus.Envelope{
		ID: "evt_direct_1", TS: time.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
		Team: "frontend-squad", ToTeam: "platform-team", WS: "web_ui", From: "sim_fe",
		Kind: bus.KindArtifact, State: bus.StatePendingReview, Summary: "direct nats draft",
		Delivery: bus.DeliveryQueue,
	}
	if _, _, err := bus.PublishEnvelope(ctx, js, draft); err != nil {
		t.Fatalf("direct publish: %v", err)
	}

	srv := &Server{
		nc: nc, js: js, stream: stream, reviewKV: reviewKV, auth: auth, shutdownCtx: ctx,
	}
	ts := httptest.NewServer(srv.newHandler([]string{"http://127.0.0.1:5173"}))
	t.Cleanup(ts.Close)

	// 1. KV-authoritative read ignores direct-NATS drafts on AGENTS_STREAM.
	body := expectJSON(t, http.MethodGet, ts.URL+"/api/reviews", "tok-board-operator", http.StatusOK)
	var list api.ReviewsResponse
	if err := json.Unmarshal(body, &list); err != nil {
		t.Fatalf("unmarshal reviews: %v", err)
	}
	if len(list.Reviews) != 0 {
		t.Fatalf("expected 0 reviews on KV-authoritative read, got %d", len(list.Reviews))
	}

	// 2. HTTP-ingested draft writes MSGBUS_REVIEWS KV and invalidates cache immediately.
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_kv_1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","state":"pending_review","summary":"kv draft","delivery":"queue"}`,
		http.StatusAccepted)
	body2 := expectJSON(t, http.MethodGet, ts.URL+"/api/reviews", "tok-board-operator", http.StatusOK)
	if err := json.Unmarshal(body2, &list); err != nil {
		t.Fatalf("unmarshal reviews 2: %v", err)
	}
	if len(list.Reviews) != 1 || list.Reviews[0].DraftID != "evt_kv_1" {
		t.Fatalf("expected only evt_kv_1 after cache invalidation, got %+v", list.Reviews)
	}
}

func TestOutboxReconcileGuards(t *testing.T) {
	t.Parallel()
	s := &Server{}
	now := time.Now().UTC()

	// Fresh entry allowed once, then suppressed during cooldown.
	fresh := &reviewDecisionRecord{
		Status: "approved", PendingPublish: true,
		Event: bus.Envelope{ID: "evt_apv_1", TS: now.Add(-10 * time.Second).Format(time.RFC3339Nano)},
	}
	if !s.shouldAttemptReconcile("d1", fresh, now) {
		t.Fatal("expected first reconcile attempt to be allowed")
	}
	if s.shouldAttemptReconcile("d1", fresh, now.Add(5*time.Second)) {
		t.Fatal("expected second attempt inside cooldown to be suppressed")
	}
	if !s.shouldAttemptReconcile("d1", fresh, now.Add(outboxBackoffBase+time.Second)) {
		t.Fatal("expected attempt after backoff to be allowed")
	}

	// Entry older than DuplicatesWindow (5m) MUST still be healed: a pending_publish
	// record means the decision was not fully confirmed, so outbox replay is at-least-once
	// and consumers requiring exact-once effects dedup by envelope.id.
	stale := &reviewDecisionRecord{
		Status: "approved", PendingPublish: true,
		Event: bus.Envelope{ID: "evt_apv_old", TS: now.Add(-bus.DuplicatesWindow - time.Minute).Format(time.RFC3339Nano)},
	}
	if !s.shouldAttemptReconcile("d_old", stale, now) {
		t.Fatal("expected outbox entry past dedup window to be replayed (at-least-once)")
	}

	// Missing or invalid timestamp must fail closed.
	for _, ts := range []string{"", "not-a-timestamp"} {
		bad := &reviewDecisionRecord{Status: "approved", PendingPublish: true, Event: bus.Envelope{ID: "evt_bad", TS: ts}}
		if s.shouldAttemptReconcile("d_bad_"+ts, bad, now) {
			t.Fatalf("expected missing/invalid ts %q to fail closed", ts)
		}
	}

	// Pruning drops expired zero-failure entries from reconcileAt.
	_ = s.shouldAttemptReconcile("d_prune", fresh, now)
	_ = s.shouldAttemptReconcile("d_later", fresh, now.Add(outboxBackoffBase+time.Second))
	if _, exists := s.reviews.reconcileAt["d_prune"]; exists {
		t.Fatal("expected expired entry d_prune to be pruned")
	}

	// Cache generation guard prevents stale in-flight load from overwriting invalidation.
	cache := s.reviews.snapshotCache()
	_, gen, ok := cache.Get()
	if ok {
		t.Fatal("expected empty cache")
	}
	cache.Invalidate()
	cache.StoreIfCurrent(gen, map[string]*api.ReviewItem{"stale": {DraftID: "stale"}})
	if _, _, cached := cache.Get(); cached {
		t.Fatal("expected stale generation write to be discarded")
	}
}

// TestOutboxBackoffProgression asserts the per-draft exponential backoff: the base 30s is
// the pre-failure cooldown, each recordOutboxFailure doubles it (60s, 120s, 240s) and
// clamps at the 5m cap, failed entries are retained (not pruned) so the delay keeps
// growing across retries, and recordOutboxSuccess resets the entry to base.
func TestOutboxBackoffProgression(t *testing.T) {
	t.Parallel()
	s := &Server{}
	now := time.Now().UTC()
	fresh := &reviewDecisionRecord{
		Status: "approved", PendingPublish: true,
		Event: bus.Envelope{ID: "evt_apv_bo", TS: now.Add(-10 * time.Second).Format(time.RFC3339Nano)},
	}
	const backoffID = "d_backoff"
	if !s.shouldAttemptReconcile(backoffID, fresh, now) {
		t.Fatal("expected first backoff attempt to be allowed")
	}
	wantDelays := []time.Duration{2 * outboxBackoffBase, 4 * outboxBackoffBase, 8 * outboxBackoffBase, outboxBackoffCap, outboxBackoffCap, outboxBackoffCap}
	for i, want := range wantDelays {
		s.recordOutboxFailure(backoffID, "publish", errors.New("transient"))
		bo := s.reviews.reconcileAt[backoffID]
		if bo == nil {
			t.Fatalf("expected failed entry %s to be retained (not pruned) at step %d", backoffID, i)
		}
		if bo.delay != want {
			t.Fatalf("step %d: expected delay %s, got %s", i, want, bo.delay)
		}
		if bo.failures != i+1 {
			t.Fatalf("step %d: expected %d failures, got %d", i, i+1, bo.failures)
		}
		// Suppressed while inside the (growing) backoff window.
		if s.shouldAttemptReconcile(backoffID, fresh, bo.lastAttempt.Add(bo.delay/2)) {
			t.Fatalf("step %d: expected attempt inside backoff window to be suppressed", i)
		}
		// Allowed once the window elapses; the retained entry keeps its accumulated delay.
		if !s.shouldAttemptReconcile(backoffID, fresh, bo.lastAttempt.Add(bo.delay+time.Second)) {
			t.Fatalf("step %d: expected attempt after backoff window to be allowed", i)
		}
	}
	// Success clears the entry; the next attempt starts fresh at the base cooldown.
	s.recordOutboxSuccess(backoffID)
	if bo := s.reviews.reconcileAt[backoffID]; bo != nil {
		t.Fatalf("expected recordOutboxSuccess to clear the backoff entry, got %+v", bo)
	}
	if !s.shouldAttemptReconcile(backoffID, fresh, now) {
		t.Fatal("expected attempt after success reset to be allowed")
	}
	if bo := s.reviews.reconcileAt[backoffID]; bo == nil || bo.delay != outboxBackoffBase || bo.failures != 0 {
		t.Fatalf("expected backoff reset to base after success, got %+v", bo)
	}
}

// TestOutboxTTLPrune verifies that orphaned failed entries (failures>0 whose
// firstFailure is older than the review TTL) AND their publishConfirmed entries are pruned
// when another draft calls shouldAttemptReconcile, keeping both maps bounded. An actively
// retrying entry (fresh lastAttempt but old firstFailure) must also prune.
func TestOutboxTTLPrune(t *testing.T) {
	t.Parallel()
	s := &Server{}
	now := time.Now().UTC()
	fresh := &reviewDecisionRecord{
		Status: "approved", PendingPublish: true,
		Event: bus.Envelope{ID: "evt_apv_ttl", TS: now.Add(-10 * time.Second).Format(time.RFC3339Nano)},
	}

	// Seed an orphaned failed entry older than the review TTL, plus its publishConfirmed entry.
	s.reviews.reconcileAt = map[string]*outboxBackoff{
		"d_orphan": {lastAttempt: now.Add(-bus.ReviewMaxAge - time.Hour), firstFailure: now.Add(-bus.ReviewMaxAge - time.Hour), delay: outboxBackoffCap, failures: 3},
	}
	s.setOutboxPublishConfirmed("d_orphan")
	if !s.outboxPublishConfirmed("d_orphan") {
		t.Fatal("expected publishConfirmed to be seeded for the orphan")
	}

	// A different draft's reconcile triggers the prune sweep.
	if !s.shouldAttemptReconcile("d_other", fresh, now) {
		t.Fatal("expected reconcile for d_other to be allowed")
	}

	s.reviews.reconcileMu.Lock()
	_, orphanTracked := s.reviews.reconcileAt["d_orphan"]
	s.reviews.reconcileMu.Unlock()
	if orphanTracked {
		t.Fatal("expected orphaned failed entry past the review TTL to be pruned")
	}
	if s.outboxPublishConfirmed("d_orphan") {
		t.Fatal("expected the orphan's publishConfirmed entry to be pruned with it")
	}

	// An actively retrying entry (fresh lastAttempt from ongoing retries, but the draft
	// is older than the TTL) must also prune: the TTL bound is by firstFailure age, not
	// lastAttempt, so retries that never succeeded do not accumulate forever.
	s.reviews.reconcileAt = map[string]*outboxBackoff{
		"d_active": {lastAttempt: now.Add(-time.Second), firstFailure: now.Add(-bus.ReviewMaxAge - time.Hour), delay: outboxBackoffCap, failures: 100},
	}
	s.setOutboxPublishConfirmed("d_active")

	if !s.shouldAttemptReconcile("d_other2", fresh, now) {
		t.Fatal("expected reconcile for d_other2 to be allowed")
	}

	s.reviews.reconcileMu.Lock()
	_, activeTracked := s.reviews.reconcileAt["d_active"]
	s.reviews.reconcileMu.Unlock()
	if activeTracked {
		t.Fatal("expected actively retrying entry past the TTL to be pruned")
	}
	if s.outboxPublishConfirmed("d_active") {
		t.Fatal("expected the active entry's publishConfirmed to be pruned with it")
	}
}

// TestCorruptReviewDecisionRead verifies the read-path handling of corrupt decision JSON:
// loadReviewFromKV returns a wrapped unmarshal error (draft not shown as pending), and
// applyKVReviewEntry logs and skips the corrupt key so sibling drafts still load.
func TestCorruptReviewDecisionRead(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	srv := startOutboxTestServer(t, ctx, "corrupt")
	t.Cleanup(srv.reviews.reconcileWG.Wait)
	reviewKV := srv.reviewKV
	// Seed a draft and a corrupt decision record.
	draft := bus.Envelope{ID: "d_corrupt_1", TS: time.Now().UTC().Format("2006-01-02T15:04:05.000Z"), Team: "team-a", ToTeam: "team-b", WS: "ws_a", From: "pi_a", Kind: bus.KindArtifact, State: bus.StatePendingReview, Summary: "corrupt decision", Delivery: bus.DeliveryQueue}
	draftRaw, _ := json.Marshal(draft)
	if _, err := reviewKV.Create(ctx, kvDraftPrefix+"d_corrupt_1", draftRaw); err != nil {
		t.Fatalf("seed draft: %v", err)
	}
	if _, err := reviewKV.Put(ctx, kvDecisionPrefix+"d_corrupt_1", []byte("{not-json")); err != nil {
		t.Fatalf("put corrupt decision: %v", err)
	}
	// Seed a healthy sibling draft/decision pair.
	sibling := bus.Envelope{ID: "d_sibling_1", TS: time.Now().UTC().Format("2006-01-02T15:04:05.000Z"), Team: "team-a", ToTeam: "team-b", WS: "ws_a", From: "pi_a", Kind: bus.KindArtifact, State: bus.StatePendingReview, Summary: "healthy", Delivery: bus.DeliveryQueue}
	siblingRaw, _ := json.Marshal(sibling)
	if _, err := reviewKV.Create(ctx, kvDraftPrefix+"d_sibling_1", siblingRaw); err != nil {
		t.Fatalf("seed sibling draft: %v", err)
	}
	dec := reviewDecisionRecord{Status: "approved", PendingPublish: false, Event: bus.Envelope{ID: "evt_apv_d_sibling_1", TS: sibling.TS, DraftID: "d_sibling_1", CorrID: "d_sibling_1", Team: "team-a", ToTeam: "team-b", WS: "ws_a", From: "pi_a", Kind: bus.KindArtifact, ApprovedBy: "human_ops", Summary: "healthy", Delivery: bus.DeliveryQueue}}
	decRaw, _ := json.Marshal(dec)
	if _, err := reviewKV.Create(ctx, kvDecisionPrefix+"d_sibling_1", decRaw); err != nil {
		t.Fatalf("seed sibling decision: %v", err)
	}

	// loadReviewFromKV on the corrupt draft must return an error (not a pending draft).
	if _, _, err := srv.loadReviewFromKV(ctx, "d_corrupt_1"); err == nil {
		t.Fatal("expected loadReviewFromKV to return an error for a corrupt decision record")
	}

	// The outbox must not treat a corrupt decision as still pending: wrapped error, pending=false.
	if pending, _, err := srv.outboxClaimStillPending(ctx, "d_corrupt_1"); err == nil || pending {
		t.Fatalf("outbox claim on a corrupt decision: pending=%v err=%v, want false and an error", pending, err)
	}

	// applyKVReviewEntry must skip the corrupt key; sibling drafts still load via scan.
	reviews := make(map[string]*api.ReviewItem)
	decisions := make(map[string]reviewDecisionRecord)
	applyKVReviewEntry(kvDecisionPrefix+"d_corrupt_1", []byte("{not-json"), reviews, decisions)
	if _, exists := decisions["d_corrupt_1"]; exists {
		t.Fatal("expected corrupt decision key to be skipped")
	}
	// Healthy sibling still present when the full scan runs.
	reviews = make(map[string]*api.ReviewItem)
	decisions = make(map[string]reviewDecisionRecord)
	for _, key := range []string{kvDraftPrefix + "d_sibling_1", kvDecisionPrefix + "d_sibling_1"} {
		entry, err := reviewKV.Get(ctx, key)
		if err != nil {
			t.Fatalf("get %s: %v", key, err)
		}
		applyKVReviewEntry(key, entry.Value(), reviews, decisions)
	}
	if _, exists := reviews["d_sibling_1"]; !exists {
		t.Fatal("expected sibling draft to survive a corrupt neighbor")
	}
	if _, exists := decisions["d_sibling_1"]; !exists {
		t.Fatal("expected sibling decision to survive a corrupt neighbor")
	}
}

func TestReviewDecisionIDBounded(t *testing.T) {
	t.Parallel()
	if got := reviewDecisionID("evt_apv_", "d_short"); got != "evt_apv_d_short" {
		t.Fatalf("expected short id preserved, got %q", got)
	}
	longDraft := "d" + strings.Repeat("x", 59) // 60 chars (valid token <= 64)
	apv1 := reviewDecisionID("evt_apv_", longDraft)
	apv2 := reviewDecisionID("evt_apv_", longDraft)
	rej := reviewDecisionID("evt_rej_", longDraft)
	if apv1 != apv2 || !bus.IsValidToken(apv1) || !bus.IsValidToken(rej) || apv1 == rej {
		t.Fatalf("unexpected bounded decision ids: apv1=%q apv2=%q rej=%q", apv1, apv2, rej)
	}
}

func TestValidateBeforeReviewClaim(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv := startOutboxTestServer(t, ctx, "valbeforeclaim")
	draft := bus.Envelope{ID: "d_bad_dec", TS: time.Now().UTC().Format(time.RFC3339Nano), Team: "team-a", ToTeam: "team-b", WS: "ws_a", From: "a", Kind: bus.KindArtifact, State: bus.StatePendingReview, Summary: "bad", Delivery: bus.DeliveryQueue}
	invalidDec := draft
	invalidDec.ID = strings.Repeat("x", 70) // invalid > 64 chars
	invalidDec.State = ""
	invalidDec.ApprovedBy = "human_ops"
	rec := httptest.NewRecorder()
	srv.publishReviewDecision(rec, httptest.NewRequest(http.MethodPost, "/api/reviews/d_bad_dec/approve", nil), reviewDecisionSpec{draft: &draft, env: &invalidDec, status: "approved", approvedBy: "human_ops"})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on invalid decision envelope, got %d (%s)", rec.Code, rec.Body.String())
	}
	if _, err := srv.reviewKV.Get(ctx, kvDecisionPrefix+"d_bad_dec"); !errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Fatalf("expected dec.d_bad_dec NOT claimed on invalid decision envelope, got err=%v", err)
	}
}
