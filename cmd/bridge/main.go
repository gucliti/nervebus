package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"mime"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/gucliti/nervebus/internal/bus"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type Server struct {
	nc           *nats.Conn
	js           jetstream.JetStream
	stream       jetstream.Stream
	reviewKV     jetstream.KeyValue
	auth         *AuthStore
	shutdownCtx  context.Context
	inboxAckWait time.Duration
}

func (s *Server) newHandler(allowedOrigins []string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/events", s.handlePostEvent)
	mux.HandleFunc("GET /api/stream", s.handleStream)
	mux.HandleFunc("GET /api/inbox", s.handleInboxGet)
	mux.HandleFunc("POST /api/inbox/ack", s.handleInboxAck)
	mux.HandleFunc("GET /api/reviews", s.handleListReviews)
	mux.HandleFunc("POST /api/reviews/{draftId}/approve", s.handleApproveReview)
	mux.HandleFunc("POST /api/reviews/{draftId}/reject", s.handleRejectReview)
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	return corsMiddleware(allowedOrigins, mux)
}

func main() {
	var (
		addr        = flag.String("addr", envOrDefault("BRIDGE_ADDR", "127.0.0.1:8081"), "HTTP listen address")
		natsURL     = flag.String("nats", envOrDefault("NATS_URL", "nats://127.0.0.1:4222"), "NATS server URL")
		authFile    = flag.String("auth-file", os.Getenv("BRIDGE_AUTH_FILE"), "Optional JSON file mapping Bearer tokens to teams/roles")
		noAuth      = flag.Bool("no-auth", false, "Explicitly disable token authentication (default when -auth-file is empty)")
		corsOrigins = flag.String("cors-origins", envOrDefault("BRIDGE_CORS_ORIGINS", "http://127.0.0.1:5173,http://localhost:5173"), "Comma-separated CORS allowed origins")
		ackWait     = flag.Duration("inbox-ack-wait", inboxAckWait, "JetStream AckWait for durable inbox consumers")
		healthcheck = flag.Bool("healthcheck", false, "Probe local /healthz endpoint and exit 0 when healthy")
	)
	flag.Parse()

	if *healthcheck {
		mustRunHealthcheck(*addr)
		return
	}

	allowedOrigins := parseCORSOrigins(*corsOrigins)
	auth := loadBridgeAuth(*authFile, *noAuth)

	rootCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	nc, js, stream, err := bus.ConnectAndEnsureStream(rootCtx, *natsURL, "bus-bridge")
	if err != nil {
		log.Fatalf("connect nats: %v", err)
	}
	defer func() {
		if err := nc.Drain(); err != nil {
			nc.Close()
		}
	}()

	reviewKV, err := bus.EnsureReviewKV(rootCtx, js)
	if err != nil {
		log.Fatalf("ensure review kv: %v", err)
	}

	srv := &Server{
		nc:           nc,
		js:           js,
		stream:       stream,
		reviewKV:     reviewKV,
		auth:         auth,
		shutdownCtx:  rootCtx,
		inboxAckWait: *ackWait,
	}
	if _, err := srv.loadAllReviewsFromKV(rootCtx); err != nil {
		log.Printf("bridge: startup review outbox reconcile failed: %v", err)
	}

	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           srv.newHandler(allowedOrigins),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
		WriteTimeout:      0, // Disabled for long-lived SSE connections (ADR-0003).
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("bus-bridge listening on http://%s (nats=%s)", *addr, *natsURL)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			log.Fatalf("http server error: %v", err)
		}
	case <-rootCtx.Done():
		log.Printf("shutting down bus-bridge...")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := httpSrv.Shutdown(shutdownCtx); err != nil {
			log.Printf("http shutdown error: %v", err)
		}
	}
}

func (s *Server) handlePostEvent(w http.ResponseWriter, r *http.Request) {
	principal, ok := s.auth.Authenticate(r)
	if !ok {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !isJSONContentType(r) {
		writeJSONError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, bus.MaxMsgSize)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSONError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("body exceeds %d bytes", bus.MaxMsgSize))
			return
		}
		writeJSONError(w, http.StatusBadRequest, "failed to read request body")
		return
	}

	var env bus.Envelope
	if err := json.Unmarshal(body, &env); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid json: %v", err))
		return
	}

	if err := s.auth.AuthorizePublish(principal, &env); err != nil {
		writeJSONError(w, http.StatusForbidden, err.Error())
		return
	}

	if err := env.Validate(); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	subj, ack, err := bus.PublishEnvelope(r.Context(), s.js, &env)
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("publish failed: %v", err))
		return
	}
	if env.Kind == bus.KindArtifact && env.State == bus.StatePendingReview {
		if err := s.storeReviewDraft(r.Context(), &env); err != nil {
			writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("persist review draft failed: %v", err))
			return
		}
	}

	writeJSON(w, http.StatusAccepted, map[string]any{
		"id":        env.ID,
		"subject":   subj,
		"seq":       ack.Sequence,
		"duplicate": ack.Duplicate,
	})
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if s.nc.Status() != nats.CONNECTED {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"ok":   false,
			"nats": s.nc.Status().String(),
		})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	info, err := s.stream.Info(ctx)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"ok":     false,
			"stream": err.Error(),
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":       true,
		"nats":     "connected",
		"stream":   info.Config.Name,
		"msgs":     info.State.Msgs,
		"last_seq": info.State.LastSeq,
	})
}

func isJSONContentType(r *http.Request) bool {
	ct := r.Header.Get("Content-Type")
	if ct == "" {
		return false
	}
	mediaType, _, err := mime.ParseMediaType(ct)
	if err != nil {
		return false
	}
	return mediaType == "application/json"
}

func parseCORSOrigins(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func corsMiddleware(allowedOrigins []string, next http.Handler) http.Handler {
	allowAll := slices.Contains(allowedOrigins, "*")
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if origin != "" {
			if allowAll {
				w.Header().Set("Access-Control-Allow-Origin", "*")
			} else if slices.Contains(allowedOrigins, origin) {
				w.Header().Set("Access-Control-Allow-Origin", origin)
				w.Header().Set("Vary", "Origin")
			}
		}
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Last-Event-ID")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]any{"error": msg})
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func loadBridgeAuth(authFile string, noAuth bool) *AuthStore {
	if authFile == "" || noAuth {
		log.Printf("bridge: running in local --no-auth mode")
		return NewDisabledAuth()
	}
	auth, err := LoadAuthFile(authFile)
	if err != nil {
		log.Fatalf("load auth file: %v", err)
	}
	log.Printf("bridge: token authentication enabled (%s)", authFile)
	return auth
}

func mustRunHealthcheck(addr string) {
	if err := runHealthcheck(addr); err != nil {
		log.Fatalf("healthcheck failed: %v", err)
	}
}

func healthcheckURL(addr string) string {
	if strings.HasPrefix(addr, "http://") || strings.HasPrefix(addr, "https://") {
		return strings.TrimRight(addr, "/") + "/healthz"
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "http://" + strings.TrimRight(addr, "/") + "/healthz"
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, port) + "/healthz"
}

func runHealthcheck(addr string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, healthcheckURL(addr), nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	return nil
}
