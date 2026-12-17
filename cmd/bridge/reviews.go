package main

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/gucliti/nervebus/internal/bus"

	"github.com/nats-io/nats.go/jetstream"
)

type reviewItem struct {
	DraftID       string        `json:"draft_id"`
	Draft         bus.Envelope  `json:"draft"`
	Status        string        `json:"status"` // "pending" | "approved" | "rejected"
	DecisionEvent *bus.Envelope `json:"decision_event,omitempty"`
}

func decodeSnapshotMsg(msg jetstream.Msg) (env bus.Envelope, pending uint64, ok bool) {
	meta, merr := msg.Metadata()
	if merr == nil {
		pending = meta.NumPending
	}
	if err := json.Unmarshal(msg.Data(), &env); err != nil {
		return env, pending, false
	}
	if env.ID == "" && merr == nil {
		env.ID = fmt.Sprintf("seq_%d", meta.Sequence.Stream)
	}
	if env.TS == "" && merr == nil && !meta.Timestamp.IsZero() {
		env.TS = meta.Timestamp.UTC().Format("2006-01-02T15:04:05.000Z")
	}
	return env, pending, true
}

// readSubjectSnapshot reads all currently stored messages matching filterSubjects
// using a short-lived ephemeral OrderedConsumer without blocking on live tail.
func (s *Server) readSubjectSnapshot(ctx context.Context, filterSubjects []string) ([]bus.Envelope, error) {
	scanCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	cons, err := s.stream.OrderedConsumer(scanCtx, jetstream.OrderedConsumerConfig{
		FilterSubjects: filterSubjects,
		DeliverPolicy:  jetstream.DeliverAllPolicy,
	})
	if err != nil {
		return nil, err
	}
	info, err := cons.Info(scanCtx)
	if err != nil || info.NumPending == 0 {
		return nil, err
	}

	iter, err := cons.Messages()
	if err != nil {
		return nil, err
	}
	defer iter.Stop()

	out := make([]bus.Envelope, 0, info.NumPending)
	for remaining := info.NumPending; remaining > 0; remaining-- {
		msg, err := iter.Next(jetstream.NextMaxWait(2 * time.Second))
		if err != nil {
			// Never silently return a partial snapshot on timeout or premature close.
			return nil, fmt.Errorf("incomplete snapshot (%d remaining): %w", remaining, err)
		}
		env, pending, valid := decodeSnapshotMsg(msg)
		if valid {
			out = append(out, env)
		}
		if pending == 0 {
			break
		}
	}
	return out, nil
}

func applyDecisionToReviews(reviews map[string]*reviewItem, ev bus.Envelope) {
	draftID := cmp.Or(ev.DraftID, ev.CorrID)
	if draftID == "" {
		return
	}
	rec, ok := reviews[draftID]
	if !ok || rec.Status != "pending" {
		return
	}
	cp := ev
	if ev.Kind == bus.KindArtifact && ev.ApprovedBy != "" {
		rec.Status = "approved"
		rec.DecisionEvent = &cp
	} else if ev.Kind == bus.KindResponse && ev.State == bus.StateRejected && ev.RejectedBy != "" {
		rec.Status = "rejected"
		rec.DecisionEvent = &cp
	}
}

func (s *Server) deriveReviews(ctx context.Context) (map[string]*reviewItem, error) {
	reviews, err := s.loadAllReviewsFromKV(ctx)
	if err != nil {
		return nil, err
	}

	// Merge any direct-NATS drafts (e.g., cmd/sim) still retained in AGENTS_STREAM.
	streamDrafts, err := s.readSubjectSnapshot(ctx, []string{"agents.*.review.>"})
	if err != nil {
		return nil, err
	}
	streamOnly := make(map[string]*reviewItem)
	for _, d := range streamDrafts {
		if d.Kind != bus.KindArtifact || d.State != bus.StatePendingReview || d.ID == "" {
			continue
		}
		if _, exists := reviews[d.ID]; !exists {
			cp := d
			rec := &reviewItem{DraftID: d.ID, Draft: cp, Status: "pending"}
			reviews[d.ID] = rec
			streamOnly[d.ID] = rec
		}
	}
	if len(streamOnly) == 0 {
		return reviews, nil
	}

	decisions, err := s.readSubjectSnapshot(ctx, []string{"agents.inbox.>", "agents.*.msg.>"})
	if err != nil {
		return nil, err
	}
	for _, ev := range decisions {
		applyDecisionToReviews(streamOnly, ev)
	}
	return reviews, nil
}

func (s *Server) handleListReviews(w http.ResponseWriter, r *http.Request) {
	principal, ok := s.auth.Authenticate(r)
	if !ok {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	teamFilter := s.auth.StreamTeamFilter(principal)

	reviews, err := s.deriveReviews(r.Context())
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("read reviews failed: %v", err))
		return
	}

	list := make([]*reviewItem, 0, len(reviews))
	for _, rec := range reviews {
		if teamFilter != "" && rec.Draft.Team != teamFilter {
			continue
		}
		list = append(list, rec)
	}

	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{"reviews": list})
}

// loadReviewForOperator validates operator auth, JSON Content-Type, draftId,
// and fetches the immutable draft from JetStream. Only drafts still pending may be decided (409 otherwise).
func (s *Server) loadReviewForOperator(w http.ResponseWriter, r *http.Request) (*Principal, *reviewItem, bool) {
	principal, ok := s.auth.Authenticate(r)
	if !ok {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return nil, nil, false
	}
	if err := s.auth.AuthorizeOperator(principal); err != nil {
		writeJSONError(w, http.StatusForbidden, err.Error())
		return nil, nil, false
	}
	if !isJSONContentType(r) {
		writeJSONError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
		return nil, nil, false
	}

	draftID := r.PathValue("draftId")
	if !bus.IsValidToken(draftID) {
		writeJSONError(w, http.StatusBadRequest, "invalid draftId")
		return nil, nil, false
	}

	rec, found, err := s.loadReviewFromKV(r.Context(), draftID)
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("load draft failed: %v", err))
		return nil, nil, false
	}
	if !found {
		reviews, derr := s.deriveReviews(r.Context())
		if derr != nil {
			writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("load draft failed: %v", derr))
			return nil, nil, false
		}
		rec, found = reviews[draftID]
	}
	if !found {
		writeJSONError(w, http.StatusNotFound, "review draft not found")
		return nil, nil, false
	}
	if rec.Status != "pending" {
		writeJSONError(w, http.StatusConflict, fmt.Sprintf("review draft was already %s", rec.Status))
		return nil, nil, false
	}
	return principal, rec, true
}

type reviewDecisionSpec struct {
	draft    *bus.Envelope
	env      *bus.Envelope
	status   string
	actorKey string
	actor    string
}

func (s *Server) publishReviewDecision(w http.ResponseWriter, r *http.Request, dec reviewDecisionSpec) {
	dec.env.FillDefaults(time.Now())
	if err := s.storeReviewDraft(r.Context(), dec.draft); err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("persist draft failed: %v", err))
		return
	}
	alreadyDecided, err := s.claimReviewDecision(r.Context(), dec.draft.ID, dec.status, *dec.env)
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("review claim failed: %v", err))
		return
	}
	if alreadyDecided {
		writeJSONError(w, http.StatusConflict, "review draft was already decided")
		return
	}
	pubCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), kvOpTimeout)
	defer cancel()
	subj, ack, err := bus.PublishEnvelope(pubCtx, s.js, dec.env)
	if err != nil {
		// Keep the pending_publish=true outbox claim rather than unconditionally deleting it;
		// startup or subsequent review reads will reconcile delivery via deterministic Nats-Msg-Id.
		writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("review publish failed (queued for outbox retry): %v", err))
		return
	}
	s.markReviewPublished(pubCtx, dec.draft.ID, dec.status, *dec.env)
	writeJSON(w, http.StatusAccepted, map[string]any{
		"id":         dec.env.ID,
		"draft_id":   dec.draft.ID,
		"subject":    subj,
		"seq":        ack.Sequence,
		"duplicate":  ack.Duplicate,
		dec.actorKey: dec.actor,
	})
}

func (s *Server) handleApproveReview(w http.ResponseWriter, r *http.Request) {
	principal, rec, ok := s.loadReviewForOperator(w, r)
	if !ok {
		return
	}

	draft := rec.Draft
	approver := principal.OperatorName()
	promoted := bus.Envelope{
		ID: "evt_apv_" + draft.ID, TraceID: draft.TraceID, CorrID: cmp.Or(draft.CorrID, draft.ID), DraftID: draft.ID,
		Team: draft.Team, ToTeam: draft.ToTeam, WS: draft.WS, ToWS: draft.ToWS,
		From: draft.From, To: draft.To, Kind: bus.KindArtifact,
		ArtifactType: draft.ArtifactType, ApprovedBy: approver,
		Summary: draft.Summary, Payload: draft.Payload, Refs: draft.Refs,
	}
	s.publishReviewDecision(w, r, reviewDecisionSpec{
		draft: &draft, env: &promoted, status: "approved", actorKey: "approved_by", actor: approver,
	})
}

type rejectReviewRequest struct {
	Feedback string `json:"feedback"`
}

func (s *Server) handleRejectReview(w http.ResponseWriter, r *http.Request) {
	principal, rec, ok := s.loadReviewForOperator(w, r)
	if !ok {
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, 8192)
	var req rejectReviewRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Feedback == "" {
		writeJSONError(w, http.StatusBadRequest, "feedback is required")
		return
	}

	draft := rec.Draft
	reviewer := principal.OperatorName()
	payloadBytes, _ := json.Marshal(map[string]any{
		"action": "reject", "feedback": req.Feedback, "draft_id": draft.ID, "rejected_by": reviewer,
	})
	rejection := bus.Envelope{
		ID: "evt_rej_" + draft.ID, TraceID: draft.TraceID, CorrID: cmp.Or(draft.CorrID, draft.ID), DraftID: draft.ID,
		Team: draft.Team, WS: draft.WS, From: reviewer, To: draft.From,
		Kind: bus.KindResponse, State: bus.StateRejected, RejectedBy: reviewer,
		Summary: req.Feedback, Payload: payloadBytes,
	}
	s.publishReviewDecision(w, r, reviewDecisionSpec{
		draft: &draft, env: &rejection, status: "rejected", actorKey: "rejected_by", actor: reviewer,
	})
}
