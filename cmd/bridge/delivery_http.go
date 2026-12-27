package main

import (
	"net/http"

	"github.com/gucliti/nervebus/internal/bus"
)

// handleDelivery serves GET /api/delivery/{eventID}: a read-only receipt for one delivery
// the hub routed recently. A missing, evicted, out-of-scope or non-delivery id is one
// uniform 404, so the endpoint never reveals whether an id exists outside the caller's scope.
func (s *Server) handleDelivery(w http.ResponseWriter, r *http.Request, principal *Principal) {
	w.Header().Set("Cache-Control", "no-store")
	if !s.auth.Enabled() {
		writeJSONError(w, http.StatusForbidden, "forbidden: delivery receipts need token auth")
		return
	}
	id := r.PathValue("eventID")
	if !bus.IsValidToken(id) {
		writeJSONError(w, http.StatusBadRequest, "invalid event id")
		return
	}
	notFound := func() { writeJSONError(w, http.StatusNotFound, "delivery not found") }
	if s.hub == nil || s.hub.delivery == nil {
		notFound()
		return
	}
	rec, ok := s.hub.delivery.lookup(id)
	if !ok {
		notFound()
		return
	}
	teamFilter, wsFilter := s.auth.StreamTeamFilterSet(principal), s.auth.StreamWSFilterSet(principal)
	env := bus.Envelope{Team: rec.team, WS: rec.ws, ToTeam: rec.toTeam, ToWS: rec.toWS}
	if !envMatchesViewerScope(&env, teamFilter, wsFilter) {
		notFound()
		return
	}
	covers := func(team, ws string) bool { return teamAllowed(teamFilter, team) && wsAllowed(wsFilter, ws) }
	writeJSON(w, http.StatusOK, s.hub.deliverySnapshot(rec, covers))
}
