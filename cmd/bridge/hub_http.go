package main

import (
	"errors"
	"net/http"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
)

// hubAuthRequiredMessage is the 403 body for every hub route when the bridge runs
// without token authentication. The no-auth principal is the shared local operator, so
// there is no per-agent identity to bind a hub stream to, and none is synthesized.
const hubAuthRequiredMessage = "hub v2 requires token authentication; restart with -auth-file"

// hubTouchInterval renews an admitted hub stream's presence lease; it stays well under
// bus.PresenceMaxAge so one missed touch never expires the lease.
const hubTouchInterval = 90 * time.Second

// hubAuthed wraps a hub route so it is served only when token authentication is on.
func (s *Server) hubAuthed(fn authedHandler) http.HandlerFunc {
	return s.guarded(func(*Principal) error {
		if !s.auth.Enabled() {
			return errors.New(hubAuthRequiredMessage)
		}
		return nil
	}, fn)
}

// hubIdentity derives the hub identity from the authenticated Principal, never from the
// request body or query. Agent tokens are scoped to exactly one team and workspace.
func hubIdentity(p *Principal) (team, ws, name string, ok bool) {
	if p == nil || p.Role != RoleAgent || p.Team == "" || p.Name == "" {
		return "", "", "", false
	}
	ws = p.DefaultWorkspace()
	if ws == "" {
		return "", "", "", false
	}
	return p.Team, ws, p.Name, true
}

func (s *Server) handleHubJoin(w http.ResponseWriter, r *http.Request, p *Principal) {
	team, ws, name, ok := hubIdentity(p)
	if !ok {
		writeJSONError(w, http.StatusForbidden, "hub join requires an agent token with one workspace")
		return
	}
	code, msg := s.presenceLeases().HubJoin(team, ws, name, s.hub.teamCap)
	if code != http.StatusAccepted {
		bridgeLog().Info("hub.join_rejected", "team", team, "ws", ws, "agent", name, "code", code)
		writeJSONError(w, code, msg)
		return
	}
	bridgeLog().Info("hub.join", "team", team, "ws", ws, "agent", name, "ttl_ms", bus.PresenceMaxAge.Milliseconds())
	writeJSON(w, http.StatusAccepted, map[string]any{"joined": true, "team": team, "ws": ws, "agent": name, "ttl_ms": bus.PresenceMaxAge.Milliseconds()})
}

func (s *Server) handleHubLeave(w http.ResponseWriter, r *http.Request, p *Principal) {
	team, ws, name, ok := hubIdentity(p)
	if !ok {
		writeJSONError(w, http.StatusForbidden, "hub leave requires an agent token with one workspace")
		return
	}
	s.leaveHubAgent(team, ws, name)
	bridgeLog().Info("hub.leave", "team", team, "ws", ws, "agent", name)
	writeJSON(w, http.StatusOK, map[string]any{"left": true})
}

func (s *Server) handleHubAgent(w http.ResponseWriter, r *http.Request, p *Principal) {
	team, ws, name, ok := hubIdentity(p)
	if !ok {
		writeJSONError(w, http.StatusForbidden, "hub agent stream requires an agent token with one workspace")
		return
	}
	if !s.presenceLeases().HubActive(team, ws, name) {
		writeJSONError(w, http.StatusForbidden, "join required before hub agent stream")
		return
	}
	untrack := func() {}
	defer func() { untrack() }()
	done := make(chan struct{})
	defer close(done)
	go func() {
		t := time.NewTicker(hubTouchInterval)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				s.presenceLeases().HubTouch(team, ws, name)
			}
		}
	}()
	s.hub.serveAgent(w, r, team, ws, name, func(gen int) {
		untrack = s.trackAuthSession(p, sessionHub, s.hubStreamKick(team, ws, name, gen))
	})
}

func (s *Server) handleHubAck(w http.ResponseWriter, r *http.Request, p *Principal) {
	team, ws, name, ok := hubIdentity(p)
	if !ok {
		writeJSONError(w, http.StatusForbidden, "hub ack requires an agent token with one workspace")
		return
	}
	if !s.presenceLeases().HubActive(team, ws, name) {
		writeJSONError(w, http.StatusForbidden, "join required before hub ack")
		return
	}
	s.hub.serveAck(w, r, team+"."+ws+"."+name)
}

func (s *Server) handleHubStats(w http.ResponseWriter, r *http.Request, p *Principal) {
	s.hub.serveStats(w, r)
}
