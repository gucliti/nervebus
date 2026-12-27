package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/nats-io/nats.go/jetstream"
)

const presenceTTLSeconds = int(bus.PresenceMaxAge / time.Second)

// presenceSubject is the synthetic, non-stream subject reported to a heartbeat caller.
// Heartbeats now renew the in-memory lease only; they are never published.
func presenceSubject(ws, agent string) (string, error) {
	if !bus.IsValidToken(ws) {
		return "", fmt.Errorf("invalid presence ws token %q", ws)
	}
	if !bus.IsValidToken(agent) {
		return "", fmt.Errorf("invalid presence agent token %q", agent)
	}
	return "presence." + ws + "." + agent, nil
}

func (s *Server) routeAndPublishEvent(ctx context.Context, env *bus.Envelope) (string, *jetstream.PubAck, error) {
	if env.Kind == bus.KindEvent && env.IsHeartbeat() {
		return s.publishHeartbeat(ctx, env)
	}
	if s.joinBlockedByCap(env) {
		return "", nil, &heartbeatTeamCapError{cap: s.teamCap()}
	}
	if env.Kind == bus.KindArtifact && env.State == bus.StatePendingReview {
		return s.publishPendingDraft(ctx, env)
	}
	subj, ack, err := s.publishStreamEnvelope(ctx, env, bus.PublishEnvelope)
	if err != nil {
		return "", nil, err
	}
	// A duplicate is a replay of an already-applied event; applyPresenceLifecycle is
	// sequence-monotonic, so replaying is inert without needing a special case here.
	if err := s.applyPresenceLifecycle(ctx, env, ack.Sequence); err != nil {
		return "", nil, err
	}
	logPresenceEvent(env, ack.Sequence, ack.Duplicate)
	return subj, ack, nil
}

func (s *Server) publishPendingDraft(ctx context.Context, env *bus.Envelope) (string, *jetstream.PubAck, error) {
	// MSGBUS_REVIEWS KV is the source of truth for review lifecycle: fill defaults and
	// apply parent hop budget ONCE before persisting in KV. Never delete the KV draft on
	// an ambiguous stream publish failure (avoids TOCTOU deletion of a live/decided draft
	// or creating an un-approvable ghost draft); the caller can retry with the returned ID.
	env.FillDefaults(time.Now())
	s.hops.applyParentHop(env)
	// Gate BEFORE persistence: an over-budget draft must never reach the review KV,
	// where it would surface as a pending draft that can never be approved.
	if err := enforceHopBudget(env); err != nil {
		return "", nil, err
	}
	rev, err := s.storeReviewDraft(ctx, env)
	if err != nil {
		return "", nil, fmt.Errorf("persist review draft failed: %w", err)
	}
	subj, ack, err := s.publishPreparedEnvelope(ctx, env, bus.PublishEnvelope)
	var conflict *idConflictError
	var rateErr *broadcastRateError
	if errors.As(err, &conflict) || errors.As(err, &rateErr) {
		// Deterministic rejection (id conflict or broadcast funnel): do not leave a ghost
		// pending draft behind.
		s.rollbackReviewCAS(context.WithoutCancel(ctx), kvDraftPrefix, env.ID, rev)
		return "", nil, err
	}
	if err != nil {
		return "", nil, fmt.Errorf("publish review draft %s failed (draft persisted in KV; retry with id=%s or withdraw): %w", env.ID, env.ID, err)
	}
	logPresenceEvent(env, ack.Sequence, ack.Duplicate)
	return subj, ack, nil
}

// publishHeartbeat renews the in-memory lease only. It is not a stream event: the
// synthetic PubAck advances no stream and the subject is non-stream.
func (s *Server) publishHeartbeat(_ context.Context, env *bus.Envelope) (string, *jetstream.PubAck, error) {
	switch s.renewPresenceLease(env) {
	case renewOK:
	case renewTeamFull:
		return "", nil, &heartbeatTeamCapError{cap: s.teamCap()}
	case renewReleased:
		return "", nil, newReleasedLeaseError()
	default:
		return "", nil, newStaleLeaseError(env.ID, env.WS, env.From)
	}
	subj, err := presenceSubject(env.WS, env.From)
	if err != nil {
		return "", nil, err
	}
	return subj, &jetstream.PubAck{Sequence: 0}, nil
}

// applyPresenceLifecycle updates the in-memory lease registry after a state or leave
// event was published. Hub agents are admitted by /hub/join; an event_type=join or rejoin
// opens a plain lease under the team cap, and the only error is a team that filled
// after the pre-publish check.
func (s *Server) applyPresenceLifecycle(_ context.Context, env *bus.Envelope, seq uint64) error {
	if env.Kind != bus.KindEvent || !hasLeaseIdentity(env) {
		return nil
	}
	leases := s.presenceLeases()
	switch {
	case env.EventType == bus.EventTypeLeave || env.State == bus.StateOffline:
		leases.ApplyLifecycleTeamState(env.Team, env.WS, env.From, seq, false, env.State, env.Summary)
	case isJoinEvent(env):
		// The pre-publish check can lose a race for the last slot; refuse it here too.
		if _, teamFull := leases.ApplyLifecycleTeamStateCapped(env.Team, env.WS, env.From, seq, true, env.State, env.Summary, s.teamCap()); teamFull {
			return &heartbeatTeamCapError{cap: s.teamCap()}
		}
	default:
		s.updatePresenceState(env, seq)
	}
	return nil
}

func (s *Server) listPresenceFor(_ context.Context, principal *Principal) []api.PresenceEntry {
	entries := s.presenceLeases().snapshot()
	teamFilter := s.auth.StreamTeamFilterSet(principal)
	wsFilter := s.auth.StreamWSFilterSet(principal)
	if teamFilter == nil && wsFilter == nil {
		return entries
	}
	filtered := make([]api.PresenceEntry, 0, len(entries))
	for _, e := range entries {
		wsOK := wsAllowed(wsFilter, e.WS)
		if principal != nil && principal.Role == RoleAgent {
			wsOK = principal.allowsWorkspace(e.WS)
		}
		if teamAllowed(teamFilter, e.Team) && wsOK {
			filtered = append(filtered, e)
		}
	}
	return filtered
}

func (s *Server) handleGetPresence(w http.ResponseWriter, r *http.Request, principal *Principal) {
	agents := s.listPresenceFor(r.Context(), principal)
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, api.PresenceResponse{
		ServerTS:   time.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
		TTLSeconds: presenceTTLSeconds,
		Agents:     agents,
	})
}
