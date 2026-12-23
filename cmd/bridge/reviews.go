package main

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
)

const defaultReviewsCacheTTL = 2 * time.Second

func cloneReviewMap(src map[string]*api.ReviewItem) map[string]*api.ReviewItem {
	dst := make(map[string]*api.ReviewItem, len(src))
	for k, v := range src {
		cp := *v
		dst[k] = &cp
	}
	return dst
}

func (r *reviewState) snapshotCache() *genCache[map[string]*api.ReviewItem] {
	r.cache.initOnce(defaultReviewsCacheTTL, nil, cloneReviewMap)
	return &r.cache
}

func (s *Server) deriveReviews(ctx context.Context) (map[string]*api.ReviewItem, error) {
	cache := s.reviews.snapshotCache()
	cached, gen, ok := cache.Get()
	if ok {
		return cached, nil
	}

	reviews, err := s.loadAllReviewsFromKV(ctx)
	if err != nil {
		return nil, err
	}
	cache.StoreIfCurrent(gen, reviews)
	return reviews, nil
}

func (s *Server) handleListReviews(w http.ResponseWriter, r *http.Request, principal *Principal) {
	teamFilter := s.auth.StreamTeamFilter(principal)

	reviews, err := s.deriveReviews(r.Context())
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("read reviews failed: %v", err))
		return
	}

	list := make([]*api.ReviewItem, 0, len(reviews))
	for _, rec := range reviews {
		if teamFilter != "" && rec.Draft.Team != teamFilter {
			continue
		}
		list = append(list, rec)
	}

	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, api.ReviewsResponse{Reviews: list})
}

// loadReviewForOperator validates JSON Content-Type, draftId, and fetches the immutable draft
// from JetStream. Only drafts still pending may be decided (409 otherwise).
func (s *Server) loadReviewForOperator(w http.ResponseWriter, r *http.Request) (*api.ReviewItem, bool) {
	if !isJSONContentType(r) {
		writeJSONError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
		return nil, false
	}

	draftID := r.PathValue("draftId")
	if !bus.IsValidToken(draftID) {
		writeJSONError(w, http.StatusBadRequest, "invalid draftId")
		return nil, false
	}

	rec, found, err := s.loadReviewFromKV(r.Context(), draftID)
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("load draft failed: %v", err))
		return nil, false
	}
	if !found {
		writeJSONError(w, http.StatusNotFound, "review draft not found")
		return nil, false
	}
	if rec.Status != "pending" {
		writeJSONError(w, http.StatusConflict, fmt.Sprintf("review draft was already %s", rec.Status))
		return nil, false
	}
	return rec, true
}

type reviewDecisionSpec struct {
	draft      *bus.Envelope
	env        *bus.Envelope
	status     string
	approvedBy string
	rejectedBy string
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
	writeJSON(w, http.StatusAccepted, api.ReviewDecisionResponse{
		ID:         dec.env.ID,
		DraftID:    dec.draft.ID,
		Subject:    subj,
		Seq:        ack.Sequence,
		Duplicate:  ack.Duplicate,
		ApprovedBy: dec.approvedBy,
		RejectedBy: dec.rejectedBy,
	})
}

func (s *Server) handleApproveReview(w http.ResponseWriter, r *http.Request, principal *Principal) {
	rec, ok := s.loadReviewForOperator(w, r)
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
		draft: &draft, env: &promoted, status: "approved", approvedBy: approver,
	})
}

func (s *Server) handleRejectReview(w http.ResponseWriter, r *http.Request, principal *Principal) {
	rec, ok := s.loadReviewForOperator(w, r)
	if !ok {
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, 8192)
	var req api.RejectReviewRequest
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
		draft: &draft, env: &rejection, status: "rejected", rejectedBy: reviewer,
	})
}
