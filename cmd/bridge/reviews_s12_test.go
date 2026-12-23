package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
)

func TestReviewsKVAuthoritative(t *testing.T) {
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
		`{"id":"evt_kv_1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","state":"pending_review","summary":"kv draft"}`,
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
	if !s.shouldAttemptReconcile("d1", fresh, now.Add(outboxReconcileCooldown+time.Second)) {
		t.Fatal("expected attempt after cooldown to be allowed")
	}

	// Entry older than DuplicatesWindow (5m) must NOT auto-republish.
	stale := &reviewDecisionRecord{
		Status: "approved", PendingPublish: true,
		Event: bus.Envelope{ID: "evt_apv_old", TS: now.Add(-bus.DuplicatesWindow - time.Minute).Format(time.RFC3339Nano)},
	}
	if s.shouldAttemptReconcile("d_old", stale, now) {
		t.Fatal("expected stale outbox entry past dedup window to be skipped")
	}

	// Missing or invalid timestamp must fail closed.
	for _, ts := range []string{"", "not-a-timestamp"} {
		bad := &reviewDecisionRecord{Status: "approved", PendingPublish: true, Event: bus.Envelope{ID: "evt_bad", TS: ts}}
		if s.shouldAttemptReconcile("d_bad_"+ts, bad, now) {
			t.Fatalf("expected missing/invalid ts %q to fail closed", ts)
		}
	}

	// Pruning drops expired entries from reconcileLast.
	_ = s.shouldAttemptReconcile("d_prune", fresh, now)
	_ = s.shouldAttemptReconcile("d_later", fresh, now.Add(outboxReconcileCooldown+time.Second))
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
