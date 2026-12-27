package main

import (
	"errors"
	"net/http"
	"strings"
	"time"
)

type routePolicy string

const (
	policyPublic   routePolicy = "public"
	policyAuthed   routePolicy = "authed" // agents and operators; observers are refused
	policyRead     routePolicy = "read"   // read-only routes every authenticated role may use
	policyOperator routePolicy = "operator"
	policyMetrics  routePolicy = "metrics"
	policyAny      routePolicy = "any"    // whoami: every authenticated role, admin included
	policyAdmin    routePolicy = "admin"  // control plane: admin tokens only
	policyEnroll   routePolicy = "enroll" // authenticated by a one-time enrollment code, not a token
)

type authedHandler func(http.ResponseWriter, *http.Request, *Principal)

type routeSpec struct {
	method    string
	pattern   string
	probePath string
	policy    routePolicy
	handler   http.HandlerFunc
}

// authenticated runs fn for any valid token, whatever its role.
func (s *Server) authenticated(fn authedHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		principal, ok := s.auth.Authenticate(r)
		if !ok {
			writeJSONError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		fn(w, r, principal)
	}
}

// checked authenticates the caller, then runs fn only when check passes; a failed check
// answers 403 with the check's error text.
func (s *Server) checked(check func(*Principal) error, fn authedHandler) http.HandlerFunc {
	return s.authenticated(func(w http.ResponseWriter, r *http.Request, principal *Principal) {
		if err := check(principal); err != nil {
			writeJSONError(w, http.StatusForbidden, err.Error())
			return
		}
		fn(w, r, principal)
	})
}

// refuseObserver closes a route to the roles that must not write data: observers are
// read-only and admins only manage principals.
func refuseObserver(p *Principal) error {
	switch p.Role {
	case RoleObserver:
		return errors.New("forbidden: observer tokens are read-only")
	case RoleAdmin:
		return errors.New("forbidden: admin tokens only reach /api/admin, /api/whoami and /healthz")
	}
	return nil
}

// authed is the default for a route: it refuses observers and admins, so a newly added route
// is closed to both until it is registered through readable or adminOnly.
func (s *Server) authed(fn authedHandler) http.HandlerFunc {
	return s.checked(refuseObserver, fn)
}

// guarded is authed plus an extra check.
func (s *Server) guarded(check func(*Principal) error, fn authedHandler) http.HandlerFunc {
	return s.checked(func(p *Principal) error {
		if err := refuseObserver(p); err != nil {
			return err
		}
		return check(p)
	}, fn)
}

// readable registers a read-only route that observers may call (their scope is applied by
// the handler's team and workspace filters).
func (s *Server) readable(fn authedHandler) http.HandlerFunc {
	return s.checked(s.auth.AuthorizeRead, fn)
}

func (s *Server) operator(fn authedHandler) http.HandlerFunc {
	return s.guarded(func(p *Principal) error { return s.auth.AuthorizeOperator(p) }, fn)
}

func (s *Server) metricsPolicy(fn authedHandler) http.HandlerFunc {
	opHandler := s.checked(s.auth.AuthorizeMetrics, fn)
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if !s.auth.Enabled() && !isLoopbackRemote(r.RemoteAddr) {
			writeJSONError(w, http.StatusForbidden, "forbidden: loopback required in --no-auth mode")
			return
		}
		opHandler(w, r)
	}
}

func (s *Server) routes() []routeSpec {
	routes := []routeSpec{
		{http.MethodPost, "POST /api/events", "/api/events", policyAuthed, s.authed(s.handlePostEvent)},
		{http.MethodGet, "GET /api/stream", "/api/stream", policyRead, s.readable(s.handleStream)},
		{http.MethodGet, "GET /api/history", "/api/history", policyRead, s.readable(s.handleHistory)},
		{http.MethodGet, "GET /api/presence", "/api/presence", policyRead, s.readable(s.handleGetPresence)},
		{http.MethodGet, "GET /api/reviews", "/api/reviews", policyRead, s.readable(s.handleListReviews)},
		{http.MethodDelete, "DELETE /api/reviews/{draftId}", "/api/reviews/d_probe", policyAuthed, s.authed(s.handleWithdrawReview)},
		{http.MethodPost, "POST /api/reviews/{draftId}/approve", "/api/reviews/d_probe/approve", policyOperator, s.operator(s.handleApproveReview)},
		{http.MethodPost, "POST /api/reviews/{draftId}/reject", "/api/reviews/d_probe/reject", policyOperator, s.operator(s.handleRejectReview)},
		{http.MethodGet, "GET /api/delivery/{eventID}", "/api/delivery/evt_probe", policyRead, s.readable(s.handleDelivery)},
		{http.MethodGet, "GET /api/whoami", "/api/whoami", policyAny, s.authenticated(s.handleWhoAmI)},
		{http.MethodGet, "GET /healthz", "/healthz", policyPublic, s.handleHealthz},
		{http.MethodGet, "/metrics", "/metrics", policyMetrics, s.metricsPolicy(s.handleMetrics)},
		{http.MethodPost, "POST /hub/join", "/hub/join", policyAuthed, s.hubAuthed(s.handleHubJoin)},
		{http.MethodPost, "POST /hub/leave", "/hub/leave", policyAuthed, s.hubAuthed(s.handleHubLeave)},
		{http.MethodGet, "GET /hub/agent", "/hub/agent", policyAuthed, s.hubAuthed(s.handleHubAgent)},
		{http.MethodPost, "POST /hub/ack", "/hub/ack", policyAuthed, s.hubAuthed(s.handleHubAck)},
		{http.MethodGet, "GET /hub/stats", "/hub/stats", policyAuthed, s.hubAuthed(s.handleHubStats)},
	}
	return append(routes, s.adminRoutes()...)
}

func (s *Server) adminRoutes() []routeSpec {
	return []routeSpec{
		{http.MethodGet, "GET /api/admin/entries", "/api/admin/entries", policyAdmin, s.adminOnly(s.handleListEntries)},
		{http.MethodPost, "POST /api/admin/entries", "/api/admin/entries", policyAdmin, s.adminOnly(s.handleCreateEntry)},
		{http.MethodDelete, "DELETE /api/admin/entries/{id}", "/api/admin/entries/probe", policyAdmin, s.adminOnly(s.handleDeleteEntry)},
		{http.MethodGet, "GET /api/admin/enrollments", "/api/admin/enrollments", policyAdmin, s.adminOnly(s.handleListEnrollments)},
		{http.MethodPost, "POST /api/admin/enrollments", "/api/admin/enrollments", policyAdmin, s.adminOnly(s.handleCreateEnrollment)},
		{http.MethodDelete, "DELETE /api/admin/enrollments/{id}", "/api/admin/enrollments/probe", policyAdmin, s.adminOnly(s.handleDeleteEnrollment)},
		{http.MethodPost, "POST /api/enroll", "/api/enroll", policyEnroll, s.handleEnroll},
	}
}

// registerRoutes sorts the route table onto two muxes: CORS-wrapped routes, and raw routes
// (metrics and the control plane) that never see a browser origin.
func (s *Server) registerRoutes(mux, rawMux *http.ServeMux) {
	for _, rt := range s.routes() {
		switch {
		case rt.policy == policyMetrics:
			// /metrics self-scrapes are excluded from counters.
			rawMux.HandleFunc(rt.pattern, rt.handler)
			rawMux.HandleFunc(rt.pattern+"/", http.NotFound)
		case isRawPolicy(rt.policy):
			rawMux.HandleFunc(rt.pattern, s.instrumentRoute(rt.pattern, rt.handler))
		default:
			mux.HandleFunc(rt.pattern, s.instrumentRoute(rt.pattern, rt.handler))
		}
	}
}

func (s *Server) newHandler(allowedOrigins []string) http.Handler {
	mux := http.NewServeMux()
	rawMux := http.NewServeMux()
	s.registerRoutes(mux, rawMux)

	// CORS preflight OPTIONS 204 responses are answered in corsMiddleware before this mux,
	// and ServeMux-generated 405s on non-API routes (e.g. POST /healthz) are served outside
	// the per-route wrappers, so neither passes through the route metrics.
	authedMux := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, pattern := mux.Handler(r); pattern == "" &&
			(isBridgeControlPath(r.URL.Path) || isHubControlPath(r.URL.Path)) {
			s.serveAPIFallback(mux, w, r)
			return
		}
		mux.ServeHTTP(w, r)
	})
	authed := corsMiddleware(allowedOrigins, authedMux)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" || strings.HasPrefix(r.URL.Path, "/metrics/") {
			rawMux.ServeHTTP(w, r)
			return
		}
		if isAdminPath(r.URL.Path) {
			// Control-plane routes bypass CORS: no browser origin is ever allowed to call them.
			if _, pattern := rawMux.Handler(r); pattern == "" {
				s.serveAPIFallback(rawMux, w, r)
				return
			}
			rawMux.ServeHTTP(w, r)
			return
		}
		if s.webUI != nil && !isBridgeControlPath(r.URL.Path) && !isHubControlPath(r.URL.Path) {
			s.webUI.ServeHTTP(w, r)
			return
		}
		authed.ServeHTTP(w, r)
	})
}

type apiStatusProbe struct {
	header http.Header
	code   int
	body   []byte
}

func (p *apiStatusProbe) Header() http.Header        { return p.header }
func (p *apiStatusProbe) WriteHeader(statusCode int) { p.code = statusCode }
func (p *apiStatusProbe) Write(b []byte) (int, error) {
	p.body = append(p.body, b...)
	return len(b), nil
}

func (s *Server) serveAPIFallback(mux *http.ServeMux, w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	probe := &apiStatusProbe{header: make(http.Header), code: http.StatusOK}
	mux.ServeHTTP(probe, r)
	route := "unmatched"
	if probe.code == http.StatusMethodNotAllowed {
		route = "method_not_allowed"
	}
	s.metrics.observeHTTP(route, probe.code, time.Since(start))
	if probe.code == http.StatusNotFound {
		writeJSONError(w, http.StatusNotFound, "not found")
		return
	}
	for k, vals := range probe.header {
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(probe.code)
	_, _ = w.Write(probe.body)
}

func isBridgeControlPath(p string) bool {
	return p == "/api" || strings.HasPrefix(p, "/api/") || p == "/healthz" || strings.HasPrefix(p, "/healthz/")
}

func isHubControlPath(p string) bool {
	return p == "/hub" || strings.HasPrefix(p, "/hub/")
}
