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
	kvDraftPrefix           = "draft."
	kvDecisionPrefix        = "dec."
	kvOpTimeout             = 5 * time.Second
	outboxReconcileCooldown = 30 * time.Second
)

type reviewDecisionRecord struct {
	Status         string       `json:"status"`                    // "approved" | "rejected"
	PendingPublish bool         `json:"pending_publish,omitempty"` // true until JetStream publish succeeds (outbox); false/omitted for published and legacy records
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

func (s *Server) markReviewPublished(ctx context.Context, draftID, status string, decisionEnv bus.Envelope) {
	if s.reviewKV == nil {
		return
	}
	data, err := json.Marshal(reviewDecisionRecord{Status: status, PendingPublish: false, Event: decisionEnv})
	if err != nil {
		return
	}
	putCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), kvOpTimeout)
	defer cancel()
	if _, err := s.reviewKV.Put(putCtx, kvDecisionPrefix+draftID, data); err != nil {
		log.Printf("reviews: mark published %s failed: %v", draftID, err)
		return
	}
	s.reviews.snapshotCache().Invalidate()
}

// shouldAttemptReconcile prunes stale cooldown entries, enforces a per-draft cooldown,
// and fails closed if dec.Event.TS is missing, unparseable, or older than JetStream's
// 5-minute DuplicatesWindow (ADR-0014 S1.2).
func (s *Server) shouldAttemptReconcile(draftID string, dec *reviewDecisionRecord, now time.Time) bool {
	s.reviews.reconcileMu.Lock()
	defer s.reviews.reconcileMu.Unlock()
	if s.reviews.reconcileAt == nil {
		s.reviews.reconcileAt = make(map[string]time.Time)
	}
	for id, last := range s.reviews.reconcileAt {
		if now.Sub(last) >= outboxReconcileCooldown {
			delete(s.reviews.reconcileAt, id)
		}
	}
	if _, active := s.reviews.reconcileAt[draftID]; active {
		return false
	}
	s.reviews.reconcileAt[draftID] = now
	if dec.Event.TS == "" {
		log.Printf("reviews: outbox entry %s missing timestamp; skipping auto-republish", draftID)
		return false
	}
	ts, err := time.Parse(time.RFC3339Nano, dec.Event.TS)
	if err != nil {
		log.Printf("reviews: outbox entry %s has invalid timestamp %q; skipping auto-republish", draftID, dec.Event.TS)
		return false
	}
	if now.Sub(ts) > bus.DuplicatesWindow {
		log.Printf("reviews: outbox entry %s exceeds dedup window (%s); skipping auto-republish", draftID, bus.DuplicatesWindow)
		return false
	}
	return true
}

func (r *reviewState) sem() chan struct{} {
	r.reconcileOnce.Do(func() {
		r.reconcileSem = make(chan struct{}, 1)
	})
	return r.reconcileSem
}

// reconcileOutboxDecision finishes publishing a claimed-but-unpublished decision asynchronously
// off the HTTP read path using a try-acquire semaphore=1, WithoutCancel+kvOpTimeout, and WG tracking.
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
	s.reviews.reconcileWG.Add(1)
	go func() {
		defer s.reviews.reconcileWG.Done()
		defer func() { <-sem }()
		healCtx, cancel := context.WithTimeout(baseCtx, kvOpTimeout)
		defer cancel()
		if _, _, err := pubFn(healCtx, s.js, &ev); err != nil {
			log.Printf("reviews: outbox replay %s failed: %v", draftID, err)
			return
		}
		s.markReviewPublished(healCtx, draftID, status, ev)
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
		if uerr := json.Unmarshal(decEntry.Value(), &dec); uerr == nil && dec.Status != "" {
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
		if json.Unmarshal(val, &draft) == nil {
			reviews[id] = &api.ReviewItem{DraftID: id, Draft: draft, Status: "pending"}
		}
		return
	}
	if id, ok := strings.CutPrefix(key, kvDecisionPrefix); ok {
		var dec reviewDecisionRecord
		if json.Unmarshal(val, &dec) == nil {
			decisions[id] = dec
		}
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
