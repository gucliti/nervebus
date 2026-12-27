package main

import (
	"fmt"

	"github.com/gucliti/nervebus/internal/bus"
)

// staleLeaseError rejects a heartbeat whose presence lease generation is no longer
// current. Like an exhausted hop budget, it is a permanent client error: replaying the
// same stale heartbeat can never succeed.
type staleLeaseError struct {
	msg string
}

// newReleasedLeaseError rejects a heartbeat for an agent that explicitly left.
func newReleasedLeaseError() *staleLeaseError {
	return &staleLeaseError{msg: "presence lease was released (agent left); send event_type=join or rejoin"}
}

func newStaleLeaseError(envID, ws, agent string) *staleLeaseError {
	return &staleLeaseError{msg: fmt.Sprintf(
		"stale presence lease for %s (ws=%s agent=%s): heartbeat does not match an active join generation; rejoin with event_type=join",
		envID, ws, agent)}
}

func (e *staleLeaseError) Error() string { return e.msg }

// heartbeatTeamCapError is the 400 returned when a generation-less heartbeat or a join
// would open a new/expired lease for a team that is already at its cap.
type heartbeatTeamCapError struct {
	cap int
}

func (e *heartbeatTeamCapError) Error() string {
	return teamFullMessage(e.cap)
}

func (s *Server) presenceLeases() *presenceLeaseRegistry {
	s.presence.leasesOnce.Do(func() {
		if s.presence.leases == nil {
			s.presence.leases = newPresenceLeaseRegistry(nil)
		}
	})
	return s.presence.leases
}

// hasLeaseIdentity reports whether env names the (ws, agent) a lease is keyed by.
func hasLeaseIdentity(env *bus.Envelope) bool { return env.WS != "" && env.From != "" }

func (s *Server) renewPresenceLease(env *bus.Envelope) renewResult {
	if !hasLeaseIdentity(env) {
		return renewStale
	}
	return s.presenceLeases().RenewLease(env.Team, env.WS, env.From, env.PresenceGen, env.State, env.Summary, s.teamCap())
}

// isJoinEvent reports whether env asks to open (or reopen) a presence lease.
func isJoinEvent(env *bus.Envelope) bool {
	return env.Kind == bus.KindEvent && (env.EventType == bus.EventTypeJoin || env.EventType == bus.EventTypeRejoin)
}

// joinBlockedByCap is checked before a join is published, so a refused join leaves no
// event in the stream.
func (s *Server) joinBlockedByCap(env *bus.Envelope) bool {
	return isJoinEvent(env) && hasLeaseIdentity(env) &&
		s.presenceLeases().JoinBlockedByCap(env.Team, env.WS, env.From, s.teamCap())
}

// updatePresenceState stores a state/summary event on an existing live lease.
func (s *Server) updatePresenceState(env *bus.Envelope, seq uint64) bool {
	if !hasLeaseIdentity(env) || env.State == "" {
		return false
	}
	return s.presenceLeases().UpdateState(env.Team, env.WS, env.From, seq, env.State, env.Summary)
}
