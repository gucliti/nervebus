package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	kvDraftPrefix    = "draft."
	kvDecisionPrefix = "dec."
	kvOpTimeout      = 5 * time.Second
	// outboxBackoffBase is the initial retry delay for a failed outbox heal; it doubles
	// per failure up to outboxBackoffCap and resets on success (ADR-0014 S1.2).
	outboxBackoffBase = 30 * time.Second
	outboxBackoffCap  = 5 * time.Minute
)

// outboxBackoff is the per-draft retry schedule for a pending_publish decision.
type outboxBackoff struct {
	lastAttempt  time.Time
	firstFailure time.Time // set once when failures transitions 0->1; drives TTL pruning
	delay        time.Duration
	failures     int
}

type reviewDecisionRecord struct {
	Status         string       `json:"status"`                    // "approved" | "rejected"
	PendingPublish bool         `json:"pending_publish,omitempty"` // true until the decision is published AND the KV mark confirms it (outbox); false/omitted for published and legacy records
	Event          bus.Envelope `json:"event"`
}

func (s *Server) createReviewKVOnce(ctx context.Context, key string, val any, op string) (bool, error) {
	if s.reviewKV == nil {
		return false, nil
	}
	data, err := json.Marshal(val)
	if err != nil {
		return false, err
	}
	if _, err := s.reviewKV.Create(ctx, key, data); err != nil {
		if errors.Is(err, jetstream.ErrKeyExists) {
			return true, nil
		}
		return false, fmt.Errorf("%s: %w", op, err)
	}
	s.reviews.snapshotCache().Invalidate()
	return false, nil
}

func (s *Server) storeReviewDraft(ctx context.Context, env *bus.Envelope) error {
	if env.ID == "" {
		return nil
	}
	_, err := s.createReviewKVOnce(ctx, kvDraftPrefix+env.ID, env, "store review draft")
	return err
}

// claimReviewDecision atomically claims a draft decision in JetStream KV via Create (CAS)
// with PendingPublish=true (outbox intent). Returns alreadyDecided=true on concurrent/repeat claim.
func (s *Server) claimReviewDecision(ctx context.Context, draftID, status string, decisionEnv bus.Envelope) (alreadyDecided bool, err error) {
	rec := reviewDecisionRecord{Status: status, PendingPublish: true, Event: decisionEnv}
	return s.createReviewKVOnce(ctx, kvDecisionPrefix+draftID, rec, "claim review decision")
}

// markReviewPublished records in KV that the decision publish is confirmed.
// Returns nil on success; on failure the caller must keep the draft in the
// publish-confirmed set so outbox retries re-mark without re-publishing.
func (s *Server) markReviewPublished(ctx context.Context, draftID, status string, decisionEnv bus.Envelope) error {
	if s.reviewKV == nil {
		return nil
	}
	data, err := json.Marshal(reviewDecisionRecord{Status: status, PendingPublish: false, Event: decisionEnv})
	if err != nil {
		return fmt.Errorf("marshal decision %s: %w", draftID, err)
	}
	putCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), kvOpTimeout)
	defer cancel()
	if _, err := s.reviewKV.Put(putCtx, kvDecisionPrefix+draftID, data); err != nil {
		return fmt.Errorf("kv put %s: %w", draftID, err)
	}
	s.reviews.snapshotCache().Invalidate()
	return nil
}

// shouldAttemptReconcile enforces the per-draft exponential backoff (30s doubling to a
// 5m cap) and fails closed if dec.Event.TS is missing or unparseable. It deliberately
// does NOT skip entries older than JetStream's 5-minute DuplicatesWindow: a
// pending_publish record means the decision was not fully confirmed, so it must be
// healed (at-least-once) even after a long outage. Nats-Msg-Id is broker-side producer
// dedup for 5 minutes only; /api/inbox returns raw messages without server-side dedup
// and client-side dedup (Pi/DSH seenIds, web reducer) is in-memory bounded, so
// consumers requiring exact-once effects must dedup by envelope.id (ADR-0014 S1.2).
func (s *Server) shouldAttemptReconcile(draftID string, dec *reviewDecisionRecord, now time.Time) bool {
	s.reviews.reconcileMu.Lock()
	defer s.reviews.reconcileMu.Unlock()
	if s.reviews.reconcileAt == nil {
		s.reviews.reconcileAt = make(map[string]*outboxBackoff)
	}
	for id, bo := range s.reviews.reconcileAt {
		// Prune zero-failure (first-attempt cooldown) entries whose window elapsed, and
		// failed entries whose FIRST failure is older than the review TTL (7d) so the maps
		// stay bounded when a draft expires or another replica marks it. Pruning by
		// firstFailure (not lastAttempt) matters because lastAttempt refreshes on every
		// retry, so an actively failing entry would otherwise never prune. Failed entries
		// otherwise keep their accumulated backoff until recordOutboxSuccess clears them.
		if (bo.failures == 0 && now.Sub(bo.lastAttempt) >= bo.delay) ||
			(bo.failures > 0 && !bo.firstFailure.IsZero() && now.Sub(bo.firstFailure) >= bus.ReviewMaxAge) {
			delete(s.reviews.reconcileAt, id)
			if s.reviews.publishConfirmed != nil {
				delete(s.reviews.publishConfirmed, id)
			}
		}
	}
	// Suppress while the entry is still inside its (cooldown or backoff) window.
	if bo := s.reviews.reconcileAt[draftID]; bo != nil && now.Sub(bo.lastAttempt) < bo.delay {
		return false
	}
	if dec.Event.TS == "" {
		log.Printf("reviews: outbox entry %s missing timestamp; skipping auto-republish", draftID)
		return false
	}
	if _, err := time.Parse(time.RFC3339Nano, dec.Event.TS); err != nil {
		log.Printf("reviews: outbox entry %s has invalid timestamp %q; skipping auto-republish", draftID, dec.Event.TS)
		return false
	}
	// Preserve the accumulated delay/failure count so the backoff keeps growing across
	// attempts until recordOutboxSuccess resets it.
	bo := s.reviews.reconcileAt[draftID]
	if bo == nil {
		bo = &outboxBackoff{delay: outboxBackoffBase}
	}
	bo.lastAttempt = now
	s.reviews.reconcileAt[draftID] = bo
	return true
}

// outboxPublishConfirmed reports whether the AGENTS_STREAM publish for draftID already
// succeeded in this process (so retries must only re-run the KV mark).
func (s *Server) outboxPublishConfirmed(draftID string) bool {
	s.reviews.reconcileMu.Lock()
	defer s.reviews.reconcileMu.Unlock()
	if s.reviews.publishConfirmed == nil {
		return false
	}
	_, ok := s.reviews.publishConfirmed[draftID]
	return ok
}

// setOutboxPublishConfirmed records that the AGENTS_STREAM publish for draftID
// succeeded in this process, so outbox retries re-mark without re-publishing.
func (s *Server) setOutboxPublishConfirmed(draftID string) {
	s.reviews.reconcileMu.Lock()
	defer s.reviews.reconcileMu.Unlock()
	if s.reviews.publishConfirmed == nil {
		s.reviews.publishConfirmed = make(map[string]struct{})
	}
	s.reviews.publishConfirmed[draftID] = struct{}{}
}

// recordOutboxFailure advances the per-draft backoff (doubling to the cap) and logs the
// failure count so repeated outbox publish/mark failures are visible.
func (s *Server) recordOutboxFailure(draftID, op string, err error) {
	s.reviews.reconcileMu.Lock()
	defer s.reviews.reconcileMu.Unlock()
	bo := s.reviews.reconcileAt[draftID]
	if bo == nil {
		bo = &outboxBackoff{delay: outboxBackoffBase}
		if s.reviews.reconcileAt == nil {
			s.reviews.reconcileAt = make(map[string]*outboxBackoff)
		}
		s.reviews.reconcileAt[draftID] = bo
	}
	bo.failures++
	if bo.failures == 1 {
		bo.firstFailure = time.Now()
	}
	bo.lastAttempt = time.Now()
	bo.delay *= 2
	if bo.delay > outboxBackoffCap {
		bo.delay = outboxBackoffCap
	}
	log.Printf("reviews: outbox %s %s failed (attempt %d, next retry in %s): %v", op, draftID, bo.failures, bo.delay, err)
}

// recordOutboxSuccess clears the per-draft backoff and publish-confirmed tracking.
func (s *Server) recordOutboxSuccess(draftID string) {
	s.reviews.reconcileMu.Lock()
	defer s.reviews.reconcileMu.Unlock()
	delete(s.reviews.reconcileAt, draftID)
	if s.reviews.publishConfirmed != nil {
		delete(s.reviews.publishConfirmed, draftID)
	}
}

func (r *reviewState) sem() chan struct{} {
	r.reconcileOnce.Do(func() {
		r.reconcileSem = make(chan struct{}, 1)
	})
	return r.reconcileSem
}

// outboxClaimStillPending re-checks the live KV decision record before publishing: the
// caller's snapshot may be stale (another replica marked it, or the draft expired). It
// returns false when the claim is gone or already confirmed, in which case the caller
// must clean up (recordOutboxSuccess) and skip the publish. A nil reviewKV (no KV wired)
// cannot be re-checked, so the claim is treated as still pending; corrupt JSON returns a
// wrapped error so the caller backs off instead of retrying the publish forever.
func (s *Server) outboxClaimStillPending(ctx context.Context, draftID string) (bool, error) {
	if s.reviewKV == nil {
		return true, nil
	}
	entry, err := s.reviewKV.Get(ctx, kvDecisionPrefix+draftID)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return false, nil
		}
		return false, err
	}
	var live reviewDecisionRecord
	if err := json.Unmarshal(entry.Value(), &live); err != nil {
		return false, fmt.Errorf("unmarshal decision %s: %w", draftID, err)
	}
	if !live.PendingPublish {
		return false, nil
	}
	return true, nil
}

// runOutboxHeal performs the actual heal for one draft. The live KV claim is re-checked
// FIRST (the caller's snapshot may be stale): if the key is gone or already confirmed by
// another replica, clean up and skip both publish and mark — never resurrect an expired or
// deleted key. Otherwise publish (unless already publish-confirmed in this process) and
// then confirm in KV, recording backoff on failure.
func (s *Server) runOutboxHeal(healCtx context.Context, draftID, status string, ev bus.Envelope, publishConfirmed bool, pubFn func(context.Context, jetstream.JetStream, *bus.Envelope) (string, *jetstream.PubAck, error), markFn func(context.Context, string, string, bus.Envelope) error) {
	pending, err := s.outboxClaimStillPending(healCtx, draftID)
	if err != nil {
		s.recordOutboxFailure(draftID, "kv recheck", err)
		return
	}
	if !pending {
		s.recordOutboxSuccess(draftID)
		return
	}
	if !publishConfirmed {
		if _, _, err := pubFn(healCtx, s.js, &ev); err != nil {
			s.recordOutboxFailure(draftID, "publish", err)
			return
		}
		s.setOutboxPublishConfirmed(draftID)
	}
	if err := markFn(healCtx, draftID, status, ev); err != nil {
		s.recordOutboxFailure(draftID, "mark", err)
		return
	}
	s.recordOutboxSuccess(draftID)
}

// reconcileOutboxDecision heals a claimed-but-unconfirmed decision asynchronously off
// the HTTP read path using a try-acquire semaphore=1, WithoutCancel+kvOpTimeout, and WG
// tracking. A pending_publish record means the decision was not fully confirmed: if the
// AGENTS_STREAM publish already succeeded in this process (publish-confirmed set), only
// the KV mark is retried and the decision is NEVER re-published; otherwise the publish
// runs first (at-least-once) and is then confirmed in KV.
func (s *Server) reconcileOutboxDecision(ctx context.Context, draftID string, dec *reviewDecisionRecord) {
	if !dec.PendingPublish || s.js == nil || dec.Event.ID == "" {
		return
	}
	baseCtx := context.WithoutCancel(ctx)
	if s.shutdownCtx != nil {
		if s.shutdownCtx.Err() != nil {
			return
		}
		baseCtx = s.shutdownCtx
	}
	sem := s.reviews.sem()
	select {
	case sem <- struct{}{}:
	default:
		return
	}
	if !s.shouldAttemptReconcile(draftID, dec, time.Now()) {
		<-sem
		return
	}
	ev := dec.Event
	status := dec.Status
	pubFn := s.reviews.publishFn
	if pubFn == nil {
		pubFn = bus.PublishEnvelope
	}
	markFn := s.reviews.markFn
	if markFn == nil {
		markFn = s.markReviewPublished
	}
	publishConfirmed := s.outboxPublishConfirmed(draftID)
	s.reviews.reconcileWG.Add(1)
	go func() {
		defer s.reviews.reconcileWG.Done()
		defer func() { <-sem }()
		healCtx, cancel := context.WithTimeout(baseCtx, kvOpTimeout)
		defer cancel()
		s.runOutboxHeal(healCtx, draftID, status, ev, publishConfirmed, pubFn, markFn)
	}()
}

func (s *Server) loadReviewFromKV(ctx context.Context, draftID string) (*api.ReviewItem, bool, error) {
	if s.reviewKV == nil {
		return nil, false, nil
	}
	entry, err := s.reviewKV.Get(ctx, kvDraftPrefix+draftID)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	var draft bus.Envelope
	if err := json.Unmarshal(entry.Value(), &draft); err != nil {
		return nil, false, err
	}
	rec := &api.ReviewItem{DraftID: draftID, Draft: draft, Status: "pending"}
	decEntry, err := s.reviewKV.Get(ctx, kvDecisionPrefix+draftID)
	if err == nil {
		var dec reviewDecisionRecord
		if uerr := json.Unmarshal(decEntry.Value(), &dec); uerr != nil {
			// Corrupt decision JSON must not be silently swallowed: surface it as an error
			// so the draft is not shown as pending with a missing decision.
			log.Printf("reviews: corrupt decision record %s: %v", draftID, uerr)
			return nil, false, fmt.Errorf("unmarshal decision %s: %w", draftID, uerr)
		}
		if dec.Status != "" {
			s.reconcileOutboxDecision(ctx, draftID, &dec)
			cp := dec.Event
			rec.Status = dec.Status
			rec.DecisionEvent = &cp
		}
	} else if !errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, false, err
	}
	return rec, true, nil
}

func applyKVReviewEntry(key string, val []byte, reviews map[string]*api.ReviewItem, decisions map[string]reviewDecisionRecord) {
	if id, ok := strings.CutPrefix(key, kvDraftPrefix); ok {
		var draft bus.Envelope
		if err := json.Unmarshal(val, &draft); err != nil {
			// Log and skip so one corrupt draft key does not break the whole review list.
			log.Printf("reviews: corrupt draft record %s: %v", id, err)
			return
		}
		reviews[id] = &api.ReviewItem{DraftID: id, Draft: draft, Status: "pending"}
		return
	}
	if id, ok := strings.CutPrefix(key, kvDecisionPrefix); ok {
		var dec reviewDecisionRecord
		if err := json.Unmarshal(val, &dec); err != nil {
			// Log and skip so one corrupt decision key does not break the whole review list.
			log.Printf("reviews: corrupt decision record %s: %v", id, err)
			return
		}
		decisions[id] = dec
	}
}

func (s *Server) mergeKVDecisions(ctx context.Context, reviews map[string]*api.ReviewItem, decisions map[string]reviewDecisionRecord) {
	for id, dec := range decisions {
		if dec.PendingPublish {
			s.reconcileOutboxDecision(ctx, id, &dec)
		}
		if rec, ok := reviews[id]; ok && dec.Status != "" {
			cp := dec.Event
			rec.Status = dec.Status
			rec.DecisionEvent = &cp
		}
	}
}

func (s *Server) loadAllReviewsFromKV(ctx context.Context) (map[string]*api.ReviewItem, error) {
	reviews := make(map[string]*api.ReviewItem)
	if s.reviewKV == nil {
		return reviews, nil
	}
	lister, err := s.reviewKV.ListKeys(ctx)
	if err != nil {
		if errors.Is(err, jetstream.ErrNoKeysFound) {
			return reviews, nil
		}
		return nil, err
	}
	defer lister.Stop()

	decisions := make(map[string]reviewDecisionRecord)
	for key := range lister.Keys() {
		entry, err := s.reviewKV.Get(ctx, key)
		if err != nil {
			if errors.Is(err, jetstream.ErrKeyNotFound) {
				continue
			}
			return nil, err
		}
		applyKVReviewEntry(key, entry.Value(), reviews, decisions)
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("incomplete review kv scan: %w", err)
	}
	s.mergeKVDecisions(ctx, reviews, decisions)
	return reviews, nil
}
