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
	"sync"
	"syscall"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

var version = "dev"

type presenceState struct {
	mu       sync.RWMutex
	stream   jetstream.Stream
	cacheTTL time.Duration
	cache    genCache[[]api.PresenceEntry]
}

type reviewState struct {
	cache         genCache[map[string]*api.ReviewItem]
	reconcileMu   sync.Mutex
	reconcileAt   map[string]*outboxBackoff
	reconcileOnce sync.Once
	reconcileSem  chan struct{}
	reconcileWG   sync.WaitGroup
	publishFn     func(context.Context, jetstream.JetStream, *bus.Envelope) (string, *jetstream.PubAck, error)
	markFn        func(context.Context, string, string, bus.Envelope) error
	// publishConfirmed tracks draftIDs whose AGENTS_STREAM publish already succeeded in
	// this process, so outbox retries re-run only the KV mark (never re-publish).
	publishConfirmed map[string]struct{}
	// reviewFlight serializes concurrent KV scans when the snapshot cache is cold or
	// expired (singleflight): one scan serves all waiters.
	reviewMu     sync.Mutex
	reviewFlight *reviewsFlight
}

type inboxState struct {
	ackWait              time.Duration
	maxConsumersPerOwner int
	consumerInactiveTTL  time.Duration
	createMu             sync.Mutex
}

type Server struct {
	nc          *nats.Conn
	js          jetstream.JetStream
	stream      jetstream.Stream
	reviewKV    jetstream.KeyValue
	auth        *AuthStore
	shutdownCtx context.Context
	metrics     *bridgeMetrics

	presence presenceState
	reviews  reviewState
	inbox    inboxState
	webUI    http.Handler

	reconnectMu    sync.Mutex
	reconnectWired bool
	onReconnect    []func()
}

// registerReconnect installs a single NATS reconnect callback on first use and appends fn.
func (s *Server) registerReconnect(fn func()) {
	if s.nc == nil || fn == nil {
		return
	}
	s.reconnectMu.Lock()
	first := !s.reconnectWired
	s.reconnectWired = true
	s.onReconnect = append(s.onReconnect, fn)
	s.reconnectMu.Unlock()

	if first {
		s.nc.SetReconnectHandler(func(_ *nats.Conn) {
			s.dispatchReconnect()
		})
	}
}

func (s *Server) dispatchReconnect() {
	s.reconnectMu.Lock()
	handlers := slices.Clone(s.onReconnect)
	s.reconnectMu.Unlock()
	for _, fn := range handlers {
		go fn()
	}
}

func main() {
	var (
		addr                 = flag.String("addr", envOrDefault("BRIDGE_ADDR", "127.0.0.1:8081"), "HTTP listen address")
		natsURL              = flag.String("nats", envOrDefault("NATS_URL", "nats://127.0.0.1:4222"), "NATS server URL")
		authFile             = flag.String("auth-file", os.Getenv("BRIDGE_AUTH_FILE"), "Optional JSON file mapping Bearer tokens to teams/roles")
		noAuth               = flag.Bool("no-auth", false, "Explicitly disable token authentication (default when -auth-file is empty)")
		corsOrigins          = flag.String("cors-origins", envOrDefault("BRIDGE_CORS_ORIGINS", "http://127.0.0.1:5173,http://localhost:5173"), "Comma-separated CORS allowed origins")
		ackWait              = flag.Duration("inbox-ack-wait", inboxAckWait, "JetStream AckWait for durable inbox consumers")
		maxConsumersPerOwner = flag.Int("max-consumers-per-owner", defaultMaxConsumersPerOwner, "Max durable inbox consumers per team or workspace (0 = unlimited)")
		consumerInactiveTTL  = flag.Duration("consumer-inactive-ttl", defaultConsumerInactiveTTL, "InactiveThreshold for newly created durable consumers (0 = none)")
		presenceCacheTTL     = flag.Duration("presence-cache-ttl", defaultPresenceCacheTTL, "TTL for /api/presence snapshot cache")
		webDir               = flag.String("web-dir", os.Getenv("BRIDGE_WEB_DIR"), "Optional directory containing built web UI static assets")
		showVersion          = flag.Bool("version", false, "Print bus-bridge version and exit")
		healthcheck          = flag.Bool("healthcheck", false, "Probe local /healthz endpoint and exit 0 when healthy")
	)
	flag.Parse()

	if runEarlyBridgeCmd(*showVersion, *healthcheck, *addr) {
		return
	}

	webHandler, closeWeb := openBridgeWebHandler(*webDir)
	defer closeWeb()

	allowedOrigins := parseCORSOrigins(*corsOrigins)
	auth := loadBridgeAuth(*authFile, *noAuth)

	rootCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if auth.Enabled() && *authFile != "" {
		startAuthReloadListener(rootCtx, auth, *authFile)
	}

	ln, nc, js, stream, err := connectWithPrebind(rootCtx, *addr, *natsURL, bus.ConnectAndEnsureStream)
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		_ = ln.Close()
		if err := nc.Drain(); err != nil {
			nc.Close()
		}
	}()

	presenceStream, err := bus.EnsurePresenceStream(rootCtx, js)
	if err != nil {
		log.Fatalf("ensure presence stream: %v", err)
	}

	reviewKV, err := bus.EnsureReviewKV(rootCtx, js)
	if err != nil {
		log.Fatalf("ensure review kv: %v", err)
	}

	metrics := initBridgeMetrics(rootCtx, nc)

	srv := &Server{
		nc:          nc,
		js:          js,
		stream:      stream,
		reviewKV:    reviewKV,
		auth:        auth,
		shutdownCtx: rootCtx,
		metrics:     metrics,
		presence: presenceState{
			stream:   presenceStream,
			cacheTTL: *presenceCacheTTL,
		},
		inbox: inboxState{
			ackWait:              *ackWait,
			maxConsumersPerOwner: *maxConsumersPerOwner,
			consumerInactiveTTL:  *consumerInactiveTTL,
		},
		webUI: webHandler,
	}
	srv.registerPresenceReconnect(rootCtx)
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
		log.Printf("bus-bridge listening on http://%s (nats=%s)", ln.Addr().String(), bus.RedactURL(*natsURL))
		if err := httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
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
		srv.reviews.reconcileWG.Wait()
	}
}

func (s *Server) handlePostEvent(w http.ResponseWriter, r *http.Request, principal *Principal) {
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

	var rawFields map[string]json.RawMessage
	if err := json.Unmarshal(body, &rawFields); err == nil {
		if _, present := rawFields["received_at"]; present {
			writeJSONError(w, http.StatusBadRequest, "received_at is server-assigned")
			return
		}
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

	subj, ack, err := s.routeAndPublishEvent(r.Context(), &env)
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("publish failed: %v", err))
		return
	}

	writeJSON(w, http.StatusAccepted, api.PublishResponse{
		ID:        env.ID,
		Subject:   subj,
		Seq:       ack.Sequence,
		Duplicate: ack.Duplicate,
	})
}

func logPresenceEvent(env *bus.Envelope, seq uint64, duplicate bool) {
	if duplicate || env.Kind != bus.KindEvent {
		return
	}
	action := ""
	switch env.EventType {
	case bus.EventTypeJoin, bus.EventTypeRejoin, bus.EventTypeLeave:
		action = env.EventType
	case bus.EventTypeHeartbeat:
		return
	case "":
		// Legacy summary fallback for older clients during migration (ADR-0014 S1.3a).
		switch env.State {
		case bus.StateIdle:
			if strings.Contains(env.Summary, "reconnected") {
				action = bus.EventTypeRejoin
			} else if strings.Contains(env.Summary, "online") || strings.Contains(env.Summary, "join") {
				action = bus.EventTypeJoin
			}
		case bus.StateWorking:
			if strings.Contains(env.Summary, "reconnected") {
				action = bus.EventTypeRejoin
			}
		case bus.StateOffline:
			action = bus.EventTypeLeave
		}
	}
	if action == "" {
		return
	}
	// Structured fields only — never log raw untrusted env.Summary (ADR-0014 S1.4).
	log.Printf("bridge: agent %s team=%s ws=%s agent=%s state=%s seq=%d",
		action, env.Team, env.WS, env.From, env.State, seq)
}

func (s *Server) handleWhoAmI(w http.ResponseWriter, r *http.Request, principal *Principal) {
	allowedWS := principal.AllowedWorkspaces
	if allowedWS == nil {
		allowedWS = []string{}
	}
	w.Header().Set("Cache-Control", "no-store")
	resp := api.WhoAmIResponse{
		AuthEnabled:       s.auth.Enabled(),
		BridgeVersion:     version,
		ProtocolVersion:   bus.ProtocolVersion,
		Role:              principal.Role,
		Name:              principal.Name,
		Team:              principal.Team,
		AllowedTeams:      principal.AllowedTeams,
		AllowedWorkspaces: allowedWS,
		DefaultWS:         principal.DefaultWorkspace(),
	}
	if s.currentPresenceStream() != nil {
		resp.Capabilities = []string{"presence_v1"}
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	base := api.HealthResponse{
		OK:              false,
		BridgeVersion:   version,
		ProtocolVersion: bus.ProtocolVersion,
	}
	if s.nc.Status() != nats.CONNECTED {
		base.NATS = s.nc.Status().String()
		writeJSON(w, http.StatusServiceUnavailable, base)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	info, err := s.stream.Info(ctx)
	if err != nil {
		base.Stream = err.Error()
		writeJSON(w, http.StatusServiceUnavailable, base)
		return
	}
	msgs, lastSeq := info.State.Msgs, info.State.LastSeq
	base.OK = true
	base.NATS = "connected"
	base.Stream = info.Config.Name
	base.Msgs = &msgs
	base.LastSeq = &lastSeq
	if hasPres, status := s.checkPresenceHealth(ctx); hasPres {
		if status != "ok" {
			base.OK = false
			base.PresenceStream = status
			writeJSON(w, http.StatusServiceUnavailable, base)
			return
		}
		base.PresenceStream = "ok"
		base.Capabilities = []string{"presence_v1"}
	}
	if s.reviewKV != nil {
		if _, err := s.reviewKV.Status(ctx); err != nil {
			base.OK = false
			base.ReviewKV = err.Error()
			writeJSON(w, http.StatusServiceUnavailable, base)
			return
		}
		base.ReviewKV = "ok"
	}
	writeJSON(w, http.StatusOK, base)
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
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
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
	writeJSON(w, status, api.ErrorResponse{Error: msg})
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func startAuthReloadListener(ctx context.Context, auth *AuthStore, authFile string) {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGHUP)
	go func() {
		defer signal.Stop(ch)
		for {
			select {
			case <-ctx.Done():
				return
			case <-ch:
				if err := auth.Reload(authFile); err != nil {
					log.Printf("bridge: auth reload failed (keeping last-known-good): %v", err)
				} else {
					log.Printf("bridge: auth file reloaded (%s)", authFile)
				}
			}
		}
	}()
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
