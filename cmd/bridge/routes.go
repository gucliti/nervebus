package main

import (
	"net/http"
	"strings"
)

type routePolicy string

const (
	policyPublic   routePolicy = "public"
	policyAuthed   routePolicy = "authed"
	policyOperator routePolicy = "operator"
	policyMetrics  routePolicy = "metrics"
)

type authedHandler func(http.ResponseWriter, *http.Request, *Principal)

type routeSpec struct {
	method    string
	pattern   string
	probePath string
	policy    routePolicy
	handler   http.HandlerFunc
}

func (s *Server) authed(fn authedHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		principal, ok := s.auth.Authenticate(r)
		if !ok {
			writeJSONError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		fn(w, r, principal)
	}
}

func (s *Server) operator(fn authedHandler) http.HandlerFunc {
	return s.authed(func(w http.ResponseWriter, r *http.Request, principal *Principal) {
		if err := s.auth.AuthorizeOperator(principal); err != nil {
			writeJSONError(w, http.StatusForbidden, err.Error())
			return
		}
		fn(w, r, principal)
	})
}

func (s *Server) metricsPolicy(fn authedHandler) http.HandlerFunc {
	opHandler := s.operator(fn)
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
	return []routeSpec{
		{http.MethodPost, "POST /api/events", "/api/events", policyAuthed, s.authed(s.handlePostEvent)},
		{http.MethodGet, "GET /api/stream", "/api/stream", policyAuthed, s.authed(s.handleStream)},
		{http.MethodGet, "GET /api/inbox", "/api/inbox", policyAuthed, s.authed(s.handleInboxGet)},
		{http.MethodPost, "POST /api/inbox/ack", "/api/inbox/ack", policyAuthed, s.authed(s.handleInboxAck)},
		{http.MethodGet, "GET /api/consumers", "/api/consumers", policyAuthed, s.authed(s.handleListConsumers)},
		{http.MethodDelete, "DELETE /api/consumers/{name}", "/api/consumers/inb_4_team_default", policyOperator, s.operator(s.handleDeleteConsumer)},
		{http.MethodGet, "GET /api/presence", "/api/presence", policyAuthed, s.authed(s.handleGetPresence)},
		{http.MethodGet, "GET /api/reviews", "/api/reviews", policyAuthed, s.authed(s.handleListReviews)},
		{http.MethodPost, "POST /api/reviews/{draftId}/approve", "/api/reviews/d_probe/approve", policyOperator, s.operator(s.handleApproveReview)},
		{http.MethodPost, "POST /api/reviews/{draftId}/reject", "/api/reviews/d_probe/reject", policyOperator, s.operator(s.handleRejectReview)},
		{http.MethodGet, "GET /api/whoami", "/api/whoami", policyAuthed, s.authed(s.handleWhoAmI)},
		{http.MethodGet, "GET /healthz", "/healthz", policyPublic, s.handleHealthz},
		{http.MethodGet, "/metrics", "/metrics", policyMetrics, s.metricsPolicy(s.handleMetrics)},
	}
}

func (s *Server) newHandler(allowedOrigins []string) http.Handler {
	mux := http.NewServeMux()
	rawMux := http.NewServeMux()
	for _, rt := range s.routes() {
		if rt.policy == policyMetrics {
			rawMux.HandleFunc(rt.pattern, rt.handler)
			rawMux.HandleFunc(rt.pattern+"/", http.NotFound)
			continue
		}
		mux.HandleFunc(rt.pattern, rt.handler)
	}

	authedMux := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, pattern := mux.Handler(r); pattern == "" && (r.URL.Path == "/api" || strings.HasPrefix(r.URL.Path, "/api/")) {
			serveAPIFallback(mux, w, r)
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
		if s.webUI != nil && !isBridgeControlPath(r.URL.Path) {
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

func (p *apiStatusProbe) Header() http.Header         { return p.header }
func (p *apiStatusProbe) WriteHeader(statusCode int)  { p.code = statusCode }
func (p *apiStatusProbe) Write(b []byte) (int, error) { p.body = append(p.body, b...); return len(b), nil }

func serveAPIFallback(mux *http.ServeMux, w http.ResponseWriter, r *http.Request) {
	probe := &apiStatusProbe{header: make(http.Header), code: http.StatusOK}
	mux.ServeHTTP(probe, r)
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
