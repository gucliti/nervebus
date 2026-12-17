package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/gucliti/nervebus/internal/bus"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	kvDraftPrefix    = "draft."
	kvDecisionPrefix = "dec."
	kvOpTimeout      = 5 * time.Second
)

type reviewDecisionRecord struct {
	Status         string       `json:"status"`                    // "approved" | "rejected"
	PendingPublish bool         `json:"pending_publish,omitempty"` // true until JetStream publish succeeds (outbox); false/omitted for published and legacy records
	Event          bus.Envelope `json:"event"`
}

func (s *Server) storeReviewDraft(ctx context.Context, env *bus.Envelope) error {
	if s.reviewKV == nil || env.ID == "" {
		return nil
	}
	data, err := json.Marshal(env)
	if err != nil {
		return err
	}
	if _, err := s.reviewKV.Create(ctx, kvDraftPrefix+env.ID, data); err != nil {
		if errors.Is(err, jetstream.ErrKeyExists) {
			return nil
		}
		return fmt.Errorf("store review draft: %w", err)
	}
	return nil
}

// claimReviewDecision atomically claims a draft decision in JetStream KV via Create (CAS)
// with PendingPublish=true (outbox intent). Returns alreadyDecided=true on concurrent/repeat claim.
func (s *Server) claimReviewDecision(ctx context.Context, draftID, status string, decisionEnv bus.Envelope) (alreadyDecided bool, err error) {
	if s.reviewKV == nil {
		return false, nil
	}
	data, err := json.Marshal(reviewDecisionRecord{Status: status, PendingPublish: true, Event: decisionEnv})
	if err != nil {
		return false, err
	}
	if _, err := s.reviewKV.Create(ctx, kvDecisionPrefix+draftID, data); err != nil {
		if errors.Is(err, jetstream.ErrKeyExists) {
			return true, nil
		}
		return false, fmt.Errorf("claim review decision: %w", err)
	}
	return false, nil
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
	}
}

// reconcileOutboxDecision finishes publishing a claimed-but-unpublished decision
// left behind by a crash or transient publish failure between KV claim and JetStream publish.
func (s *Server) reconcileOutboxDecision(ctx context.Context, draftID string, dec *reviewDecisionRecord) {
	if !dec.PendingPublish || s.js == nil || dec.Event.ID == "" {
		return
	}
	healCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), kvOpTimeout)
	defer cancel()
	ev := dec.Event
	if _, _, err := bus.PublishEnvelope(healCtx, s.js, &ev); err != nil {
		log.Printf("reviews: outbox replay %s failed: %v", draftID, err)
		return
	}
	dec.PendingPublish = false
	s.markReviewPublished(healCtx, draftID, dec.Status, ev)
}

func (s *Server) loadReviewFromKV(ctx context.Context, draftID string) (*reviewItem, bool, error) {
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
	rec := &reviewItem{DraftID: draftID, Draft: draft, Status: "pending"}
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

func applyKVReviewEntry(key string, val []byte, reviews map[string]*reviewItem, decisions map[string]reviewDecisionRecord) {
	if id, ok := strings.CutPrefix(key, kvDraftPrefix); ok {
		var draft bus.Envelope
		if json.Unmarshal(val, &draft) == nil {
			reviews[id] = &reviewItem{DraftID: id, Draft: draft, Status: "pending"}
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

func (s *Server) mergeKVDecisions(ctx context.Context, reviews map[string]*reviewItem, decisions map[string]reviewDecisionRecord) {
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

func (s *Server) loadAllReviewsFromKV(ctx context.Context) (map[string]*reviewItem, error) {
	reviews := make(map[string]*reviewItem)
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
