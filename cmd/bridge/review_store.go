package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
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
	// per failure up to outboxBackoffCap and resets on success.
	outboxBackoffBase   = 30 * time.Second
	outboxBackoffCap    = 5 * time.Minute
	outboxRetryInterval = 30 * time.Second
)

type outboxEntry struct {
	status string
	event  bus.Envelope
}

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
	withdrawalInfo
}

// withdrawalInfo carries server-stamped metadata for status="withdrawn" records,
// which have an empty Event and never enter the outbox.
type withdrawalInfo struct {
	WithdrawnBy string `json:"withdrawn_by,omitempty"`
	WithdrawnAt string `json:"withdrawn_at,omitempty"`
}

func (s *Server) createReviewKVOnce(ctx context.Context, key string, val any, op string) (bool, error) {
	existed, _, err := s.createReviewKV(ctx, key, val, op)
	return existed, err
}

// createReviewKV creates key once and returns the new revision (0 when it already existed).
func (s *Server) createReviewKV(ctx context.Context, key string, val any, op string) (existed bool, rev uint64, err error) {
	if s.reviewKV == nil {
		return false, 0, nil
	}
	data, err := json.Marshal(val)
	if err != nil {
		return false, 0, err
	}
	rev, err = s.reviewKV.Create(ctx, key, data)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyExists) {
			return true, 0, nil
		}
		return false, 0, fmt.Errorf("%s: %w", op, err)
	}
	s.reviews.snapshotCache().Invalidate()
	return false, rev, nil
}

// rollbackReviewRecord deletes a review KV record this request just created and
// invalidates the snapshot cache. Best-effort: a failed delete is logged and the caller
// continues, since the record is only a claim this request wrote moments earlier.
func (s *Server) rollbackReviewRecord(ctx context.Context, key, what string, opts ...jetstream.KVDeleteOpt) {
	if s.reviewKV == nil {
		return
	}
	if err := s.reviewKV.Delete(ctx, key, opts...); err != nil {
		bridgeLog().Warn("reviews.rollback_failed", "what", what, errAttr(err))
		return
	}
	s.reviews.snapshotCache().Invalidate()
}

// rollbackReviewCAS deletes the KV record prefix+id only if it is still at revision rev, so a
// ghost pending draft or an unpublishable decision claim is removed without ever clobbering a
// record another path has since confirmed or replaced. Best-effort; rev 0 (nothing created)
// is a no-op.
func (s *Server) rollbackReviewCAS(ctx context.Context, prefix, id string, rev uint64) {
	if rev == 0 {
		return
	}
	s.rollbackReviewRecord(ctx, prefix+id, strings.TrimSuffix(prefix, ".")+" "+id, jetstream.LastRevision(rev))
}

// storeReviewDraft persists the draft once. rev is the new KV revision when this call
// created it (for rollback), 0 when an identical pending draft by the same owner existed.
func (s *Server) storeReviewDraft(ctx context.Context, env *bus.Envelope) (rev uint64, err error) {
	if env.ID == "" {
		return 0, nil
	}
	existed, rev, err := s.createReviewKV(ctx, kvDraftPrefix+env.ID, env, "store review draft")
	if err != nil || !existed {
		return rev, err
	}
	// The id is taken: only the same owner may retry, and only while still pending.
	rec, found, err := s.loadReviewFromKV(ctx, env.ID)
	if err != nil || !found {
		return 0, err
	}
	if !sameOwner(&rec.Draft, env) {
		return 0, &idConflictError{id: env.ID, reason: "draft id belongs to another sender"}
	}
	if rec.Status != "pending" {
		return 0, &idConflictError{id: env.ID, reason: "draft was already " + rec.Status}
	}
	return 0, nil
}

// claimReviewDecision atomically claims a draft decision in JetStream KV via Create (CAS)
// with PendingPublish=true (outbox intent). Returns alreadyDecided=true on concurrent/repeat
// claim, and the claim's KV revision (for a CAS rollback) otherwise.
func (s *Server) claimReviewDecision(ctx context.Context, draftID, status string, decisionEnv bus.Envelope) (rev uint64, alreadyDecided bool, err error) {
	rec := reviewDecisionRecord{Status: status, PendingPublish: true, Event: decisionEnv}
	alreadyDecided, rev, err = s.createReviewKV(ctx, kvDecisionPrefix+draftID, rec, "claim review decision")
	return rev, alreadyDecided, err
}

// applyDecisionToReview copies a decision record onto a review item. Withdrawn records
// carry no event, so DecisionEvent is left nil instead of pointing at a zero envelope.
func applyDecisionToReview(rec *api.ReviewItem, dec reviewDecisionRecord) {
	if dec.Status == "" {
		return
	}
	rec.Status = dec.Status
	if dec.WithdrawnBy != "" {
		rec.WithdrawnBy = dec.WithdrawnBy
		rec.WithdrawnAt = dec.WithdrawnAt
	}
	if dec.Event.ID != "" {
		cp := dec.Event
		rec.DecisionEvent = &cp
	} else {
		rec.DecisionEvent = nil
	}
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
// dedup for 5 minutes only; consumers requiring exact-once effects must dedup by envelope.id.
func (s *Server) pruneExpiredOutboxLocked(now time.Time) {
	// Prune zero-failure (first-attempt cooldown) entries whose window elapsed, and
	// failed entries whose FIRST failure is older than the review TTL (7d) so the maps
	// stay bounded when a draft expires or another replica marks it. Pruning by
	// firstFailure (not lastAttempt) matters because lastAttempt refreshes on every
	// retry, so an actively failing entry would otherwise never prune. Failed entries
	// otherwise keep their accumulated backoff until recordOutboxSuccess clears them.
	for id, bo := range s.reviews.reconcileAt {
		cooldownExpired := bo.failures == 0 && now.Sub(bo.lastAttempt) >= bo.delay
		ttlExpired := bo.failures > 0 && !bo.firstFailure.IsZero() && now.Sub(bo.firstFailure) >= bus.ReviewMaxAge
		if !cooldownExpired && !ttlExpired {
			continue
		}
		delete(s.reviews.reconcileAt, id)
		delete(s.reviews.publishConfirmed, id)
		if bo.failures > 0 {
			delete(s.reviews.outboxRetry, id)
		}
	}
}

func (s *Server) shouldAttemptReconcile(draftID string, dec *reviewDecisionRecord, now time.Time) bool {
	s.reviews.reconcileMu.Lock()
	defer s.reviews.reconcileMu.Unlock()
	if s.reviews.reconcileAt == nil {
		s.reviews.reconcileAt = make(map[string]*outboxBackoff)
	}
	s.pruneExpiredOutboxLocked(now)
	// Suppress while the entry is still inside its (cooldown or backoff) window.
	if bo := s.reviews.reconcileAt[draftID]; bo != nil && now.Sub(bo.lastAttempt) < bo.delay {
		return false
	}
	if dec.Event.TS == "" {
		bridgeLog().Warn("reviews.outbox_skip", "draft_id", draftID, "reason", "missing_timestamp")
		return false
	}
	if _, err := time.Parse(time.RFC3339Nano, dec.Event.TS); err != nil {
		bridgeLog().Warn("reviews.outbox_skip", "draft_id", draftID, "reason", "invalid_timestamp", "ts", dec.Event.TS)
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
	bridgeLog().Warn("reviews.outbox_retry", "op", op, "draft_id", draftID, "attempt", bo.failures, "next_retry", bo.delay.String(), errAttr(err))
}

// recordOutboxSuccess clears the per-draft backoff, retry queue, and publish-confirmed tracking.
func (s *Server) recordOutboxSuccess(draftID string) {
	s.reviews.reconcileMu.Lock()
	defer s.reviews.reconcileMu.Unlock()
	delete(s.reviews.reconcileAt, draftID)
	if s.reviews.publishConfirmed != nil {
		delete(s.reviews.publishConfirmed, draftID)
	}
	if s.reviews.outboxRetry != nil {
		delete(s.reviews.outboxRetry, draftID)
	}
}

// publishableClaim reports whether a decision claim carries an event the outbox can publish:
// a withdrawn claim and a claim with no event id have nothing to send.
func publishableClaim(status, eventID string) bool {
	return status != "withdrawn" && eventID != ""
}

func (s *Server) trackOutboxRetry(draftID, status string, ev bus.Envelope) {
	if !publishableClaim(status, ev.ID) {
		return
	}
	s.reviews.reconcileMu.Lock()
	defer s.reviews.reconcileMu.Unlock()
	if s.reviews.outboxRetry == nil {
		s.reviews.outboxRetry = make(map[string]outboxEntry)
	}
	s.reviews.outboxRetry[draftID] = outboxEntry{status: status, event: ev}
	poke(s.reviews.outboxWake)
}

// outboxClaimStillPending re-checks the live KV decision record before publishing: the
// caller's snapshot may be stale (another replica marked it, or the draft expired). It
// returns false when the claim is gone or already confirmed, in which case the caller
// must clean up (recordOutboxSuccess) and skip the publish. A nil reviewKV (no KV wired)
// cannot be re-checked, so the claim is treated as still pending; corrupt JSON returns a
// wrapped error so the caller backs off instead of retrying the publish forever. rev is the
// revision that was read, for a CAS rollback of exactly this claim.
func (s *Server) outboxClaimStillPending(ctx context.Context, draftID string) (pending bool, rev uint64, err error) {
	if s.reviewKV == nil {
		return true, 0, nil
	}
	entry, err := s.reviewKV.Get(ctx, kvDecisionPrefix+draftID)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return false, 0, nil
		}
		return false, 0, err
	}
	var live reviewDecisionRecord
	if err := json.Unmarshal(entry.Value(), &live); err != nil {
		return false, 0, fmt.Errorf("unmarshal decision %s: %w", draftID, err)
	}
	return live.PendingPublish, entry.Revision(), nil
}

// runOutboxHeal performs the actual heal for one draft and returns true when the
// draft is settled (no longer pending in KV or successfully marked published). The live
// KV claim is re-checked FIRST (the caller's snapshot may be stale): if the key is gone
// or already confirmed by another replica, clean up and skip both publish and mark —
// never resurrect an expired or deleted key. Otherwise publish (unless already
// publish-confirmed in this process) and then confirm in KV, recording backoff on failure.
func (s *Server) runOutboxHeal(healCtx context.Context, draftID, status string, ev bus.Envelope, publishConfirmed bool, pubFn func(context.Context, jetstream.JetStream, *bus.Envelope) (string, *jetstream.PubAck, error), markFn func(context.Context, string, string, bus.Envelope) error) bool {
	pending, rev, err := s.outboxClaimStillPending(healCtx, draftID)
	if err != nil {
		s.recordOutboxFailure(draftID, "kv recheck", err)
		return false
	}
	if !pending {
		s.recordOutboxSuccess(draftID)
		return true
	}
	if !publishConfirmed {
		if _, _, err := s.publishStreamEnvelope(healCtx, &ev, pubFn); err != nil {
			// An exhausted hop budget can never heal: retrying would fail identically on
			// every attempt and pin the draft in outbox-pending forever. Settle it by
			// rolling back the claim (returning the draft to pending) and clearing the
			// retry, exactly like the direct decision path.
			var hopErr *hopLimitError
			if errors.As(err, &hopErr) {
				s.rollbackReviewCAS(context.WithoutCancel(healCtx), kvDecisionPrefix, draftID, rev)
				s.recordOutboxSuccess(draftID)
				bridgeLog().Warn("reviews.outbox_rejected", "draft_id", draftID, errAttr(hopErr))
				return true
			}
			s.recordOutboxFailure(draftID, "publish", err)
			return false
		}
		s.setOutboxPublishConfirmed(draftID)
	}
	if err := markFn(healCtx, draftID, status, ev); err != nil {
		s.recordOutboxFailure(draftID, "mark", err)
		return false
	}
	s.recordOutboxSuccess(draftID)
	return true
}

func (s *Server) popNextOutboxPending() (string, outboxEntry, bool) {
	s.reviews.reconcileMu.Lock()
	defer s.reviews.reconcileMu.Unlock()
	if len(s.reviews.outboxPending) == 0 {
		s.reviews.outboxRunning = false
		return "", outboxEntry{}, false
	}
	ids := make([]string, 0, len(s.reviews.outboxPending))
	for id := range s.reviews.outboxPending {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	id := ids[0]
	entry := s.reviews.outboxPending[id]
	delete(s.reviews.outboxPending, id)
	return id, entry, true
}

func (s *Server) drainOutboxQueue(baseCtx context.Context) {
	defer s.reviews.reconcileWG.Done()
	for {
		if baseCtx.Err() != nil {
			s.reviews.reconcileMu.Lock()
			s.reviews.outboxRunning = false
			s.reviews.reconcileMu.Unlock()
			return
		}
		draftID, entry, ok := s.popNextOutboxPending()
		if !ok {
			return
		}
		dec := reviewDecisionRecord{Status: entry.status, PendingPublish: true, Event: entry.event}
		if !s.shouldAttemptReconcile(draftID, &dec, time.Now()) {
			continue
		}
		pubFn := s.reviews.publishFn
		if pubFn == nil {
			pubFn = bus.PublishEnvelope
		}
		markFn := s.reviews.markFn
		if markFn == nil {
			markFn = s.markReviewPublished
		}
		publishConfirmed := s.outboxPublishConfirmed(draftID)
		healCtx, cancel := context.WithTimeout(baseCtx, kvOpTimeout)
		settled := s.runOutboxHeal(healCtx, draftID, entry.status, entry.event, publishConfirmed, pubFn, markFn)
		cancel()
		if !settled {
			s.trackOutboxRetry(draftID, entry.status, entry.event)
		}
	}
}

// reconcileDueRetries re-enqueues failed outbox decisions whose backoff window has
// elapsed, so transient startup or publish/mark failures self-heal without HTTP polling.
func (s *Server) reconcileDueRetries(ctx context.Context, now time.Time) {
	type dueItem struct {
		id  string
		dec reviewDecisionRecord
	}
	var due []dueItem
	s.reviews.reconcileMu.Lock()
	for id, entry := range s.reviews.outboxRetry {
		bo := s.reviews.reconcileAt[id]
		if bo != nil && now.Sub(bo.lastAttempt) < bo.delay {
			continue
		}
		due = append(due, dueItem{
			id:  id,
			dec: reviewDecisionRecord{Status: entry.status, PendingPublish: true, Event: entry.event},
		})
	}
	s.reviews.reconcileMu.Unlock()
	for i := range due {
		s.reconcileOutboxDecision(ctx, due[i].id, &due[i].dec)
	}
}

func (s *Server) startOutboxRetryLoop(ctx context.Context, interval time.Duration) {
	if ctx == nil || interval <= 0 {
		return
	}
	wake := make(chan struct{}, 1)
	s.reviews.reconcileMu.Lock()
	s.reviews.outboxWake = wake
	if len(s.reviews.outboxRetry) > 0 {
		wake <- struct{}{} // entries tracked before the loop started
	}
	s.reviews.reconcileMu.Unlock()
	go func() {
		// The timer exists only while a retry is pending: an idle bridge has no ticker.
		var retry idleTimer
		defer retry.disarm()
		for {
			select {
			case <-ctx.Done():
				return
			case <-wake:
			case now := <-retry.C:
				retry.fired()
				s.reconcileDueRetries(ctx, now)
			}
			s.reviews.reconcileMu.Lock()
			pending := len(s.reviews.outboxRetry) > 0
			s.reviews.reconcileMu.Unlock()
			if pending {
				retry.arm(interval)
			}
		}
	}()
}

// reconcileOutboxDecision queues a claimed-but-unconfirmed decision for serialized
// background healing off the HTTP read path. A single drain worker processes all queued
// due drafts sequentially (preventing multi-draft starvation while keeping publish
// concurrency at 1), records failed drafts in outboxRetry for periodic retry, and exits
// as soon as the current due batch completes so reconcileWG.Wait() never blocks on
// backoff delays.
func (s *Server) reconcileOutboxDecision(ctx context.Context, draftID string, dec *reviewDecisionRecord) {
	if !dec.PendingPublish || !publishableClaim(dec.Status, dec.Event.ID) || s.js == nil {
		return
	}
	baseCtx := context.WithoutCancel(ctx)
	if s.shutdownCtx != nil {
		if s.shutdownCtx.Err() != nil {
			return
		}
		baseCtx = s.shutdownCtx
	}
	s.reviews.reconcileMu.Lock()
	if s.reviews.outboxPending == nil {
		s.reviews.outboxPending = make(map[string]outboxEntry)
	}
	s.reviews.outboxPending[draftID] = outboxEntry{status: dec.Status, event: dec.Event}
	if s.reviews.outboxRunning {
		s.reviews.reconcileMu.Unlock()
		return
	}
	s.reviews.outboxRunning = true
	s.reviews.reconcileWG.Add(1)
	s.reviews.reconcileMu.Unlock()
	go s.drainOutboxQueue(baseCtx)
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
		return nil, false, &corruptRecordError{id: draftID, err: err}
	}
	rec := &api.ReviewItem{DraftID: draftID, Draft: draft, Status: "pending"}
	decEntry, err := s.reviewKV.Get(ctx, kvDecisionPrefix+draftID)
	if err == nil {
		var dec reviewDecisionRecord
		if uerr := json.Unmarshal(decEntry.Value(), &dec); uerr != nil {
			// Corrupt decision JSON must not be silently swallowed: surface it as an error
			// so the draft is not shown as pending with a missing decision.
			bridgeLog().Warn("reviews.corrupt_decision", "id", draftID, errAttr(uerr))
			return nil, false, &corruptRecordError{id: draftID, err: fmt.Errorf("unmarshal decision: %w", uerr)}
		}
		if dec.Status != "" {
			s.reconcileOutboxDecision(ctx, draftID, &dec)
			applyDecisionToReview(rec, dec)
		}
	} else if !errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, false, err
	}
	return rec, true, nil
}

// applyKVReviewEntry returns the draft id of a corrupt record ("" when the key is readable)
// so the list can hide it, matching the clear error the actions return.
func applyKVReviewEntry(key string, val []byte, reviews map[string]*api.ReviewItem, decisions map[string]reviewDecisionRecord) (corruptID string) {
	if id, ok := strings.CutPrefix(key, kvDraftPrefix); ok {
		var draft bus.Envelope
		if err := json.Unmarshal(val, &draft); err != nil {
			// Log and skip so one corrupt draft key does not break the whole review list.
			bridgeLog().Warn("reviews.corrupt_draft", "id", id, errAttr(err))
			return id
		}
		reviews[id] = &api.ReviewItem{DraftID: id, Draft: draft, Status: "pending"}
		return ""
	}
	if id, ok := strings.CutPrefix(key, kvDecisionPrefix); ok {
		var dec reviewDecisionRecord
		if err := json.Unmarshal(val, &dec); err != nil {
			// Log and skip so one corrupt decision key does not break the whole review list.
			bridgeLog().Warn("reviews.corrupt_decision", "id", id, errAttr(err))
			return id
		}
		decisions[id] = dec
	}
	return ""
}

func (s *Server) mergeKVDecisions(ctx context.Context, reviews map[string]*api.ReviewItem, decisions map[string]reviewDecisionRecord) {
	for id, dec := range decisions {
		if dec.PendingPublish {
			s.reconcileOutboxDecision(ctx, id, &dec)
		}
		if rec, ok := reviews[id]; ok {
			applyDecisionToReview(rec, dec)
		}
	}
}

// sweepDecisionOutbox queues every decision claim still marked PendingPublish for healing.
// It reads only dec.* keys and makes no HTTP request, so a crash between claim and publish
// heals on boot without anyone listing reviews. One unreadable record is logged and skipped,
// never aborting the sweep. Returns the number of claims handed to the heal queue; claims
// with no event to publish (withdrawn, empty event) are not counted. A claim with a missing
// or unparseable event ts is still queued but fails closed in the drain (no auto-republish).
func (s *Server) sweepDecisionOutbox(ctx context.Context) (int, error) {
	if s.reviewKV == nil {
		return 0, nil
	}
	lister, err := s.reviewKV.ListKeysFiltered(ctx, kvDecisionPrefix+">")
	if err != nil {
		if errors.Is(err, jetstream.ErrNoKeysFound) {
			return 0, nil
		}
		return 0, err
	}
	defer func() { _ = lister.Stop() }()
	queued := 0
	for key := range lister.Keys() {
		entry, err := s.reviewKV.Get(ctx, key)
		if err != nil {
			bridgeLog().Warn("reviews.outbox_sweep_skipped", "key", key, errAttr(err))
			continue
		}
		var dec reviewDecisionRecord
		if err := json.Unmarshal(entry.Value(), &dec); err != nil {
			bridgeLog().Warn("reviews.outbox_sweep_corrupt", "key", key, errAttr(err))
			continue
		}
		if dec.PendingPublish && publishableClaim(dec.Status, dec.Event.ID) {
			s.reconcileOutboxDecision(ctx, strings.TrimPrefix(key, kvDecisionPrefix), &dec)
			queued++
		}
	}
	return queued, ctx.Err()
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
	defer func() { _ = lister.Stop() }()

	decisions := make(map[string]reviewDecisionRecord)
	corrupt := make(map[string]bool)
	for key := range lister.Keys() {
		entry, err := s.reviewKV.Get(ctx, key)
		if err != nil {
			if errors.Is(err, jetstream.ErrKeyNotFound) {
				continue
			}
			return nil, err
		}
		if id := applyKVReviewEntry(key, entry.Value(), reviews, decisions); id != "" {
			corrupt[id] = true
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("incomplete review kv scan: %w", err)
	}
	for id := range corrupt {
		delete(reviews, id) // never list a draft whose record cannot be read as pending
	}
	s.mergeKVDecisions(ctx, reviews, decisions)
	return reviews, nil
}
