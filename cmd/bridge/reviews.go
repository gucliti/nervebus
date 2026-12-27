package main

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
)

func reviewDecisionID(prefix, draftID string) string {
	id := prefix + draftID
	if len(id) <= 64 {
		return id
	}
	sum := sha256.Sum256([]byte(draftID))
	return prefix + hex.EncodeToString(sum[:16])
}

const defaultReviewsCacheTTL = 2 * time.Second

// reviewsScanTimeout bounds a shared KV scan; the scan is detached from any single
// caller's context (see deriveReviews) so one disconnect cannot fail every waiter.
const reviewsScanTimeout = 10 * time.Second

// reviewsFlight represents an in-flight KV scan; concurrent deriveReviews callers
// share one scan (singleflight).
type reviewsFlight struct {
	done    chan struct{}
	reviews map[string]*api.ReviewItem
	err     error
}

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

	// Singleflight: when the snapshot is cold/expired, one KV scan
	// serves all concurrent readers instead of an N-way scan stampede.
	s.reviews.reviewMu.Lock()
	if f := s.reviews.reviewFlight; f != nil {
		s.reviews.reviewMu.Unlock()
		select {
		case <-f.done:
			return f.reviews, f.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	f := &reviewsFlight{done: make(chan struct{})}
	s.reviews.reviewFlight = f
	s.reviews.reviewMu.Unlock()

	defer func() {
		// Clear the flight slot BEFORE closing done, so a caller that observes
		// completion and immediately re-reads never joins a finished flight.
		s.reviews.reviewMu.Lock()
		if s.reviews.reviewFlight == f {
			s.reviews.reviewFlight = nil
		}
		s.reviews.reviewMu.Unlock()
		close(f.done)
	}()

	// The scan is shared by every waiter, so it must not inherit the first
	// caller's request context (a disconnect would cancel all of them).
	scanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reviewsScanTimeout)
	defer cancel()
	reviews, err := s.loadAllReviewsFromKV(scanCtx)
	if err != nil {
		f.err = err
		return nil, err
	}
	f.reviews = reviews
	cache.StoreIfCurrent(gen, reviews)
	return reviews, nil
}

func (s *Server) handleListReviews(w http.ResponseWriter, r *http.Request, principal *Principal) {
	teamFilter := s.auth.StreamTeamFilterSet(principal)
	wsFilter := s.auth.StreamWSFilterSet(principal)

	reviews, err := s.deriveReviews(r.Context())
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("read reviews failed: %v", err))
		return
	}

	now := time.Now()
	list := make([]*api.ReviewItem, 0, len(reviews))
	for _, rec := range reviews {
		if !teamAllowed(teamFilter, rec.Draft.Team) || !wsAllowed(wsFilter, rec.Draft.WS) {
			continue
		}
		list = append(list, markExpired(sanitizeReviewForEgress(rec), now))
	}

	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, api.ReviewsResponse{Reviews: list})
}

// markExpired returns rec, or a flagged copy when it is still pending past its draft expiry.
// The cached rec is never mutated because expiry depends on the request time.
func markExpired(rec *api.ReviewItem, now time.Time) *api.ReviewItem {
	if rec.Status != "pending" || !rec.Draft.IsExpired(now) {
		return rec
	}
	cp := *rec
	cp.Expired = true
	return &cp
}

// sanitizeReviewForEgress returns rec, or a clone with marker payloads when the draft or
// decision event carries an invalid/deep payload. The cached rec is never mutated.
func sanitizeReviewForEgress(rec *api.ReviewItem) *api.ReviewItem {
	draft := sanitizeEnvelopeForEgress(&rec.Draft)
	var decision *bus.Envelope
	if rec.DecisionEvent != nil {
		decision = sanitizeEnvelopeForEgress(rec.DecisionEvent)
	}
	if draft == &rec.Draft && decision == rec.DecisionEvent {
		return rec
	}
	cp := *rec
	cp.Draft = *draft
	cp.DecisionEvent = decision
	return &cp
}

// loadReviewForOperator validates JSON Content-Type, draftId, and fetches the immutable draft
// from JetStream. Only drafts still pending may be decided (409 otherwise).
func (s *Server) loadReviewForOperator(w http.ResponseWriter, r *http.Request, principal *Principal) (*api.ReviewItem, bool) {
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
		writeReviewLoadError(w, draftID, err)
		return nil, false
	}
	if !found {
		writeJSONError(w, http.StatusNotFound, "review draft not found")
		return nil, false
	}
	if !teamAllowed(s.auth.StreamTeamFilterSet(principal), rec.Draft.Team) {
		writeJSONError(w, http.StatusForbidden, "forbidden: operator allowed_teams does not include this draft's team")
		return nil, false
	}
	if !wsAllowed(s.auth.StreamWSFilterSet(principal), rec.Draft.WS) {
		writeJSONError(w, http.StatusForbidden, "forbidden: operator allowed_workspaces does not include this draft's workspace")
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
	if err := dec.env.Validate(); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid review decision envelope: %v", err))
		return
	}
	// The draft was loaded from the review KV by the caller, so it is not re-stored here:
	// re-marshaling a legacy draft could fail and make reject/approve of it impossible.
	preauth := false
	if dec.env.Delivery == bus.DeliveryBroadcast && s.hub != nil {
		if !s.hub.allowBroadcast(dec.env.ToTeam) {
			writeJSONError(w, http.StatusTooManyRequests, "broadcast rate limit: max 10/s per team")
			return
		}
		preauth = true
	}
	claimRev, alreadyDecided, err := s.claimReviewDecision(r.Context(), dec.draft.ID, dec.status, *dec.env)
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
	if preauth {
		pubCtx = context.WithValue(pubCtx, broadcastPreauthKey{}, true)
	}
	subj, ack, err := s.publishStreamEnvelope(pubCtx, dec.env, bus.PublishEnvelope)
	if err != nil {
		// An exhausted hop budget is permanent, not transient: retrying can never succeed.
		// Roll back the decision claim (CAS on the revision this request created, so a claim
		// another path already settled is never deleted) so the draft returns to pending instead of staying forever claimed with an unhealable outbox intent.
		var hopErr *hopLimitError
		if errors.As(err, &hopErr) {
			s.rollbackReviewCAS(context.WithoutCancel(r.Context()), kvDecisionPrefix, dec.draft.ID, claimRev)
			writeJSONError(w, http.StatusBadRequest, hopErr.Error())
			return
		}
		var rateErr *broadcastRateError
		if errors.As(err, &rateErr) {
			// Broadcast rate funnels reject before publish; roll back the decision
			// claim so the draft is not left pending/decided without an event.
			s.rollbackReviewCAS(context.WithoutCancel(r.Context()), kvDecisionPrefix, dec.draft.ID, claimRev)
			writeJSONError(w, http.StatusTooManyRequests, rateErr.Error())
			return
		}
		// Keep the pending_publish=true outbox claim rather than unconditionally deleting it,
		// and register it in outboxRetry so the background retry loop heals delivery even if
		// no subsequent GET /api/reviews runs (at-least-once; consumers requiring exact-once
		// effects dedup by envelope.id).
		bridgeLog().Warn("reviews.outbox_publish_failed", "draft_id", dec.draft.ID, errAttr(err))
		s.trackOutboxRetry(dec.draft.ID, dec.status, *dec.env)
		writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("review publish failed (queued for outbox retry): %v", err))
		return
	}
	// Publish confirmed; if the KV mark below fails, outbox retries re-mark only and never
	// re-publish (publish-confirmed is tracked in memory per process). The decision is
	// already on AGENTS_STREAM, so still report 202 Accepted — a 503 would make the client
	// retry approve/reject and hit 409 on the already-decided draft.
	s.setOutboxPublishConfirmed(dec.draft.ID)
	markFn := s.reviews.markFn
	if markFn == nil {
		markFn = s.markReviewPublished
	}
	if err := markFn(pubCtx, dec.draft.ID, dec.status, *dec.env); err != nil {
		s.recordOutboxFailure(dec.draft.ID, "mark", err)
		s.trackOutboxRetry(dec.draft.ID, dec.status, *dec.env)
	} else {
		s.recordOutboxSuccess(dec.draft.ID)
	}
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

// canWithdrawReview reports whether principal may withdraw a draft belonging to team:
// agents only their own team's drafts inside their allowed workspaces; operators only teams
// in their allowed_teams scope.
func (s *Server) canWithdrawReview(principal *Principal, team, ws string) bool {
	if principal == nil {
		return false
	}
	if principal.Role == RoleOperator {
		return teamAllowed(s.auth.StreamTeamFilterSet(principal), team) &&
			wsAllowed(s.auth.StreamWSFilterSet(principal), ws)
	}
	return principal.Team != "" && principal.Team == team && principal.allowsWorkspace(ws)
}

// withdrawerIdentity names the actor stored in withdrawn_by: the authenticated
// principal name; an unnamed agent token is recorded as "team:<team>" (never
// attributed to a human operator); operators and --no-auth mode fall back to "human".
func withdrawerIdentity(principal *Principal) string {
	if principal == nil {
		return "human"
	}
	if principal.Name != "" {
		return principal.Name
	}
	if principal.Role == RoleAgent {
		return "team:" + principal.Team
	}
	return principal.OperatorName()
}

func (s *Server) handleWithdrawReview(w http.ResponseWriter, r *http.Request, principal *Principal) {
	draftID := r.PathValue("draftId")
	if !bus.IsValidToken(draftID) {
		writeJSONError(w, http.StatusBadRequest, "invalid draftId")
		return
	}
	rec, found, err := s.loadReviewFromKV(r.Context(), draftID)
	if err != nil {
		writeReviewLoadError(w, draftID, err)
		return
	}
	if !found {
		writeJSONError(w, http.StatusNotFound, "review draft not found")
		return
	}
	// Authorization precedes the pending/409 check so out-of-scope callers cannot
	// probe another team's draft status.
	if !s.canWithdrawReview(principal, rec.Draft.Team, rec.Draft.WS) {
		writeJSONError(w, http.StatusForbidden, "forbidden: only the draft's team or an in-scope operator may withdraw this draft")
		return
	}
	if rec.Status != "pending" {
		writeJSONError(w, http.StatusConflict, fmt.Sprintf("review draft was already %s", rec.Status))
		return
	}
	by := withdrawerIdentity(principal)
	at := time.Now().UTC().Format(time.RFC3339)
	// Withdraw claims the same dec.<draftId> KV key via Create (CAS) as approve/reject,
	// with no event payload and no outbox publish, so exactly one side wins the race.
	decRec := reviewDecisionRecord{
		Status:         "withdrawn",
		withdrawalInfo: withdrawalInfo{WithdrawnBy: by, WithdrawnAt: at},
	}
	alreadyDecided, err := s.createReviewKVOnce(r.Context(), kvDecisionPrefix+draftID, decRec, "withdraw review decision")
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("review withdraw failed: %v", err))
		return
	}
	if alreadyDecided {
		writeJSONError(w, http.StatusConflict, "review draft was already decided")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, api.WithdrawReviewResponse{
		OK:          true,
		DraftID:     draftID,
		Status:      "withdrawn",
		WithdrawnBy: by,
		WithdrawnAt: at,
	})
}

func (s *Server) handleApproveReview(w http.ResponseWriter, r *http.Request, principal *Principal) {
	rec, ok := s.loadReviewForOperator(w, r, principal)
	if !ok {
		return
	}

	draft := rec.Draft
	if draft.IsExpired(time.Now()) {
		writeJSONError(w, http.StatusConflict, "review draft has expired")
		return
	}
	approver := principal.OperatorName()
	// Copy the entire draft so future Envelope fields (relay, expiry, metadata)
	// cannot be silently dropped on approval promotion.
	promoted := draft
	promoted.ID = reviewDecisionID("evt_apv_", draft.ID)
	promoted.TS = ""
	promoted.CorrID = cmp.Or(draft.CorrID, draft.ID)
	promoted.DraftID = draft.ID
	promoted.Kind = bus.KindArtifact
	promoted.State = ""
	promoted.EventType = ""
	promoted.ApprovedBy = approver
	promoted.RejectedBy = ""
	s.publishReviewDecision(w, r, reviewDecisionSpec{
		draft: &draft, env: &promoted, status: "approved", approvedBy: approver,
	})
}

func (s *Server) handleRejectReview(w http.ResponseWriter, r *http.Request, principal *Principal) {
	rec, ok := s.loadReviewForOperator(w, r, principal)
	if !ok {
		return
	}

	release, ok := s.acquireBody(w, principal)
	if !ok {
		return
	}
	defer release()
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
		ID: reviewDecisionID("evt_rej_", draft.ID), TraceID: draft.TraceID, CorrID: cmp.Or(draft.CorrID, draft.ID), DraftID: draft.ID,
		Team: draft.Team, WS: draft.WS, From: reviewer,
		Delivery: bus.DeliveryDirect, ToTeam: draft.Team, ToWS: draft.WS, To: draft.From,
		Kind: bus.KindResponse, State: bus.StateRejected, RejectedBy: reviewer,
		Summary: req.Feedback, Payload: payloadBytes,
	}
	s.publishReviewDecision(w, r, reviewDecisionSpec{
		draft: &draft, env: &rejection, status: "rejected", rejectedBy: reviewer,
	})
}
