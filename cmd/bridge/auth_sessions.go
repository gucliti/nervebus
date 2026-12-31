package main

import (
	"slices"
	"sync"
)

// authSession is one long-lived authenticated connection (hub agent stream or Board
// SSE). kick ends it; it is idempotent and safe to call from any goroutine.
type authSession struct {
	principal Principal
	kind      string // sessionHub or sessionSSE
	kick      func()
}

const (
	sessionHub = "hub"
	sessionSSE = "sse"
)

// kicks counts the sessions an auth reload ended, by kind.
type kicks struct{ hub, sse int }

func (k kicks) total() int { return k.hub + k.sse }

// authSessions tracks live sessions (keyed by *authSession) so an auth reload can end the
// ones whose token was removed or whose scope changed. The zero value is ready to use.
type authSessions = sync.Map

// principalEqual compares every authorization-relevant field of two principals.
func principalEqual(a, b Principal) bool {
	return a.Role == b.Role && a.Team == b.Team && a.Name == b.Name &&
		slices.Equal(a.AllowedTeams, b.AllowedTeams) &&
		slices.Equal(a.AllowedWorkspaces, b.AllowedWorkspaces) &&
		slices.Equal(a.AllowedTargetTeams, b.AllowedTargetTeams) &&
		(a.AllowedTargetTeams == nil) == (b.AllowedTargetTeams == nil)
}

// lookup returns the principal currently registered for token.
func (a *AuthStore) lookup(token string) (Principal, bool) {
	snap := a.tokens.Load()
	if snap == nil {
		return Principal{}, false
	}
	p, ok := (*snap)[token]
	return p, ok
}

// trackAuthSession registers a long-lived connection owned by p and returns the function
// that unregisters it. With auth disabled there is nothing to revoke, so nothing is tracked.
func (s *Server) trackAuthSession(p *Principal, kind string, kick func()) (done func()) {
	if !s.auth.Enabled() || p == nil || p.Token == "" {
		return func() {}
	}
	sess := &authSession{principal: *p, kind: kind, kick: kick}
	s.authSessions.Store(sess, struct{}{})
	// A reload that ran between authenticating and registering would have missed this
	// session, so check it once against the current tokens.
	if s.sessionRevoked(sess) {
		kick()
	}
	return func() { s.authSessions.Delete(sess) }
}

// applyAuthReload ends every tracked session whose token is gone from the active auth
// snapshot or whose principal no longer matches the one it connected with. Unchanged
// sessions are untouched.
func (s *Server) applyAuthReload() (kicked kicks) {
	s.authSessions.Range(func(k, _ any) bool {
		if sess := k.(*authSession); s.sessionRevoked(sess) {
			sess.kick()
			if sess.kind == sessionSSE {
				kicked.sse++
			} else {
				kicked.hub++
			}
		}
		return true
	})
	return kicked
}

// sessionRevoked reports whether the session's token is gone or its principal changed.
func (s *Server) sessionRevoked(sess *authSession) bool {
	cur, ok := s.auth.lookup(sess.principal.Token)
	return !ok || !principalEqual(cur, sess.principal)
}

// hubStreamKick ends one hub stream by generation: it closes the stream and releases the
// lease and queue ownership only while that stream is still the agent's current one. A
// session whose stream was replaced by a newer connection becomes a no-op, so it can never
// close or release the replacement.
func (s *Server) hubStreamKick(team, ws, name string, gen int) func() {
	key := team + "." + ws + "." + name
	return func() {
		closed := s.hub.closeStreamGen(key, gen, func() { s.presenceLeases().HubLeave(team, ws, name) })
		if closed {
			s.hub.onAgentLeave(key)
		}
	}
}

// leaveHubAgent releases an agent's lease, queue ownership and open stream. It is the
// shared path of an explicit /hub/leave and of an auth revocation.
func (s *Server) leaveHubAgent(team, ws, name string) {
	key := team + "." + ws + "." + name
	s.presenceLeases().HubLeave(team, ws, name)
	s.hub.onAgentLeave(key)
	s.hub.closeAgentStream(key)
}
