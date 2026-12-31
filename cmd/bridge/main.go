package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

var version = "dev"

type presenceState struct {
	leases     *presenceLeaseRegistry
	leasesOnce sync.Once
}

type reviewState struct {
	cache         genCache[map[string]*api.ReviewItem]
	reconcileMu   sync.Mutex
	reconcileAt   map[string]*outboxBackoff
	outboxPending map[string]outboxEntry
	outboxRetry   map[string]outboxEntry
	// outboxWake (cap 1, set by startOutboxRetryLoop) wakes the idle retry loop when an
	// entry is added to outboxRetry.
	outboxWake    chan struct{}
	outboxRunning bool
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
	hops     hopIndex
	sse      sseState

	bodySlots keyedLimiter // in-flight POST body reads per principal
	webUI     http.Handler
	hub       *hub

	admin adminState // KV-backed control plane (nil kv in file mode)

	authSessions authSessions // live hub and SSE connections, ended by an auth reload

	reconnectMu sync.Mutex
	onReconnect []func()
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
		authDir              = flag.String("auth-dir", os.Getenv("BRIDGE_AUTH_DIR"), "Optional directory whose *.json files are merged with -auth-file (one all-or-nothing batch)")
		authSourceMode       = flag.String("auth-source", envOrDefault("BRIDGE_AUTH_SOURCE", authSourceFile), "Where principals live: file (-auth-file/-auth-dir, default) or kv (shared JetStream KV with the admin API; the files only seed an empty KV)")
		enrollTTL            = flag.Duration("enroll-ttl", defaultEnrollTTL, "Default lifetime of a one-time enrollment code (max 24h)")
		authReload           = flag.Duration("auth-reload-interval", defaultAuthReloadInterval, "How often to poll the auth sources for changes (0 = reload on SIGHUP only)")
		noAuth               = flag.Bool("no-auth", false, "Explicitly disable token authentication (default when -auth-file is empty)")
		corsOrigins          = flag.String("cors-origins", envOrDefault("BRIDGE_CORS_ORIGINS", "http://127.0.0.1:5173,http://localhost:5173"), "Comma-separated CORS allowed origins")
		webDir               = flag.String("web-dir", os.Getenv("BRIDGE_WEB_DIR"), "Optional directory containing built web UI static assets")
		maxSSEPerPrincipal   = flag.Int("max-sse-per-principal", defaultMaxSSEPerPrincipal, "Max concurrent /api/stream connections per principal (0 = unlimited)")
		hubLedger            = flag.String("hub-ledger", "", "Hub queue ownership ledger path (required)")
		hubCheckpoint        = flag.String("hub-checkpoint", "", "Hub direct/broadcast checkpoint path (default: ledger+'.ckpt')")
		hubAckWait           = flag.Duration("hub-ackwait", 5*time.Second, "Hub JetStream consumer AckWait")
		hubQCap              = flag.Int("hub-qcap", 4096, "Per-agent hub send queue")
		hubSndBuf            = flag.Int("hub-sndbuf", 0, "Hub TCP write buffer (0 = OS default)")
		hubGoneTimeout       = flag.Duration("hub-gonetimeout", 30*time.Second, "Hub queue reroute timeout after leave/gone")
		hubDurable           = flag.String("hub-durable", "hub", "Hub durable consumer name")
		hubGroupWindow       = flag.Duration("hub-group-window", 1500*time.Microsecond, "Hub queue ledger group-commit window")
		hubFetchMaxWait      = flag.Duration("hub-fetchmax", 50*time.Millisecond, "Hub JetStream fetch max wait")
		hubTeamMax           = flag.Int("hub-team-max", 50, "Hub per-team agent cap (mixed legacy+hub leases)")
		hubBroadcastRate     = flag.Float64("hub-broadcast-rate", 10, "Hub per-team broadcast rate limit per second")
		logFormat            = flag.String("log-format", logFormatText, "Log format on stderr: text or json")
		logLevel             = flag.String("log-level", "info", "Minimum log level: debug, info, warn or error")
		showVersion          = flag.Bool("version", false, "Print bus-bridge version and exit")
		healthcheck          = flag.Bool("healthcheck", false, "Probe local /healthz endpoint and exit 0 when healthy")
	)
	flag.Parse()

	logger, lerr := buildProcessLogger(os.Stderr, *logFormat, *logLevel)
	if lerr != nil {
		fmt.Fprintln(os.Stderr, "bus-bridge:", lerr)
		os.Exit(2)
	}
	setBridgeLogger(logger)

	if runEarlyBridgeCmd(*showVersion, *healthcheck, *addr) {
		return
	}

	ledgerPath := strings.TrimSpace(*hubLedger)
	if ledgerPath == "" {
		fatal("-hub-ledger is required", nil)
	}

	webHandler, closeWeb := openBridgeWebHandler(*webDir)
	defer closeWeb()

	allowedOrigins := parseCORSOrigins(*corsOrigins)
	authSrc := authSource{file: *authFile, dir: *authDir}
	auth := loadBridgeAuth(authSrc, *noAuth, *addr, *authSourceMode)
	kvMode := *authSourceMode == authSourceKV

	rootCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// The listener starts before the server exists so an early SIGHUP never kills the
	// process; there are no sessions to end until live is set.
	var live atomic.Pointer[Server]
	reloadLive := func() kicks {
		if s := live.Load(); s != nil {
			return s.applyAuthReload()
		}
		return kicks{}
	}
	if auth.Enabled() && !kvMode {
		startAuthReloader(rootCtx, auth, authSrc, *authReload, reloadLive)
	}

	ln, nc, js, stream, err := connectWithPrebind(rootCtx, *addr, *natsURL, bus.ConnectAndEnsureStream)
	if err != nil {
		fatal("connect", err)
	}
	defer func() {
		_ = ln.Close()
		if err := nc.Drain(); err != nil {
			nc.Close()
		}
	}()

	reviewKV, err := bus.EnsureReviewKV(rootCtx, js)
	if err != nil {
		fatal("ensure review kv", err)
	}

	kvAdmin, err := kvAuthWhenEnabled(kvMode, rootCtx, js, auth, authSrc, reloadLive)
	if err != nil {
		fatal("auth kv", err)
	}

	metrics := newBridgeMetrics()

	srv := &Server{
		admin:       adminState{kv: kvAdmin, defaultTTL: *enrollTTL},
		nc:          nc,
		js:          js,
		stream:      stream,
		reviewKV:    reviewKV,
		auth:        auth,
		shutdownCtx: rootCtx,
		metrics:     metrics,
		presence: presenceState{
			leases: newPresenceLeaseRegistry(time.Now),
		},
		sse:   sseState{maxPerPrincipal: mustSSECap(*maxSSEPerPrincipal)},
		webUI: webHandler,
	}
	srv.startOutboxRetryLoop(rootCtx, outboxRetryInterval)
	srv.warmHopIndex(rootCtx)
	srv.startSSEShared(rootCtx)
	defer srv.watchAdvisories()()

	cpPath := *hubCheckpoint
	if cpPath == "" {
		cpPath = ledgerPath + ".ckpt"
	}
	h, err := newHub(srv, hubConfig{
		ledgerPath: ledgerPath, checkpointPath: cpPath, qcap: *hubQCap, sndBuf: *hubSndBuf,
		ackWait: *hubAckWait, goneTimeout: *hubGoneTimeout, durable: *hubDurable, groupWindow: *hubGroupWindow,
		fetchMaxWait: *hubFetchMaxWait, teamCap: *hubTeamMax, broadcastRate: *hubBroadcastRate,
	})
	if err != nil {
		fatal("hub", err)
	}
	srv.hub = h
	live.Store(srv)
	// Heal crashed decision claims only now: the hop index is warm and the hub's broadcast
	// limiter is wired, so healed publishes pass the same gates as live ones.
	if n, err := srv.sweepDecisionOutbox(rootCtx); err != nil {
		bridgeLog().Warn("reviews.startup_sweep_failed", errAttr(err))
	} else if n > 0 {
		bridgeLog().Info("reviews.startup_sweep_queued", "decisions", n)
	}
	defer func() {
		if cerr := h.Close(); cerr != nil {
			bridgeLog().Warn("hub.close_failed", errAttr(cerr))
		}
	}()

	httpSrv := newHTTPServer(*addr, srv.newHandler(allowedOrigins))

	errCh := make(chan error, 1)
	go func() {
		bridgeLog().Info("bridge.listening", "addr", ln.Addr().String(), "nats", bus.RedactURL(*natsURL))
		if err := httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			fatal("http server", err)
		}
	case <-rootCtx.Done():
		bridgeLog().Info("bridge.shutdown")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := httpSrv.Shutdown(shutdownCtx); err != nil {
			bridgeLog().Warn("bridge.shutdown_failed", errAttr(err))
		}
		srv.reviews.reconcileWG.Wait()
	}
}

// rejectServerAssignedFields rejects client-supplied server-stamped fields
// (received_at and review withdrawal metadata, which only DELETE /api/reviews/{draftId} sets).
func rejectServerAssignedFields(body []byte) error {
	var rawFields map[string]json.RawMessage
	if err := json.Unmarshal(body, &rawFields); err != nil {
		return nil
	}
	for _, field := range []string{"received_at", "withdrawn_by", "withdrawn_at"} {
		if _, present := rawFields[field]; present {
			return fmt.Errorf("%s is server-assigned", field)
		}
	}
	return nil
}

func (s *Server) handlePostEvent(w http.ResponseWriter, r *http.Request, principal *Principal) {
	if !isJSONContentType(r) {
		writeJSONError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
		return
	}

	release, ok := s.acquireBody(w, principal)
	if !ok {
		return
	}
	defer release()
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

	if err := rejectServerAssignedFields(body); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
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

	// A missing schema_version means the current one; an explicit older one fails Validate.
	env.FillDefaults(time.Now())
	if err := env.Validate(); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	subj, ack, err := s.routeAndPublishEvent(r.Context(), &env)
	if err != nil {
		writePublishError(w, err)
		return
	}

	writeJSON(w, http.StatusAccepted, api.PublishResponse{
		ID:        env.ID,
		Subject:   subj,
		Seq:       ack.Sequence,
		Duplicate: ack.Duplicate,
	})
}

// writePublishError maps a publish failure to the HTTP status the client should see.
// Deterministic rejections (id conflict, exhausted hop budget, stale presence lease)
// are permanent: replaying the same envelope can never succeed, so they are 4xx rather
// than a retryable 503.
func writePublishError(w http.ResponseWriter, err error) {
	var conflict *idConflictError
	if errors.As(err, &conflict) {
		writeJSONError(w, http.StatusConflict, conflict.Error())
		return
	}
	var hopErr *hopLimitError
	if errors.As(err, &hopErr) {
		writeJSONError(w, http.StatusBadRequest, hopErr.Error())
		return
	}
	var staleErr *staleLeaseError
	if errors.As(err, &staleErr) {
		writeJSONError(w, http.StatusBadRequest, staleErr.Error())
		return
	}
	var rateErr *broadcastRateError
	if errors.As(err, &rateErr) {
		writeJSONError(w, http.StatusTooManyRequests, rateErr.Error())
		return
	}
	var hbCapErr *heartbeatTeamCapError
	if errors.As(err, &hbCapErr) {
		writeJSONError(w, http.StatusBadRequest, hbCapErr.Error())
		return
	}
	writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("publish failed: %v", err))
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
		// Legacy summary fallback for older clients during migration.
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
	// Structured fields only — never log raw untrusted env.Summary.
	bridgeLog().Info("presence.agent", "action", action, "team", env.Team, "ws", env.WS, "agent", env.From, "state", env.State, "seq", seq)
}

func (s *Server) handleWhoAmI(w http.ResponseWriter, r *http.Request, principal *Principal) {
	allowedWS := principal.AllowedWorkspaces
	if allowedWS == nil {
		allowedWS = []string{}
	}
	w.Header().Set("Cache-Control", "no-store")
	resp := api.WhoAmIResponse{
		AuthEnabled:        s.auth.Enabled(),
		BridgeVersion:      version,
		ProtocolVersion:    bus.ProtocolVersion,
		Role:               principal.Role,
		Name:               principal.Name,
		Team:               principal.Team,
		AllowedTeams:       principal.AllowedTeams,
		AllowedWorkspaces:  allowedWS,
		AllowedTargetTeams: principal.AllowedTargetTeams,
		DefaultWS:          principal.DefaultWorkspace(),
		AuthSource:         s.auth.Source(),
	}
	resp.Capabilities = []string{"presence_v1"}
	if s.auth.Enabled() {
		// Hub streams bind to a token identity; a no-auth bridge is Board/producer only.
		resp.Capabilities = append(resp.Capabilities, "hub_v2", "delivery_v1", "target_teams_v1")
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	base := api.HealthResponse{
		OK:              false,
		BridgeVersion:   version,
		ProtocolVersion: bus.ProtocolVersion,
		AuthSource:      s.auth.Source(),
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
	if !info.Created.IsZero() {
		base.StreamEpoch = info.Created.UTC().Format(time.RFC3339Nano)
	}
	base.Capabilities = []string{"presence_v1"}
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
		if !allowAll {
			// The response differs by Origin even when this origin is refused, so caches must key on it.
			w.Header().Add("Vary", "Origin")
		}
		if origin != "" {
			if allowAll {
				w.Header().Set("Access-Control-Allow-Origin", "*")
			} else if slices.Contains(allowedOrigins, origin) {
				w.Header().Set("Access-Control-Allow-Origin", origin)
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

// bridgeReadTimeout bounds reading a whole request (headers + body), stopping slow-body
// holders. Idle SSE streams are unaffected (no body to read).
const bridgeReadTimeout = 15 * time.Second

func newHTTPServer(addr string, h http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       bridgeReadTimeout,
		IdleTimeout:       60 * time.Second,
		WriteTimeout:      0, // Disabled for long-lived SSE connections.
	}
}

// writeJSON serializes v before touching the response, so an encoding failure becomes a
// real 500 instead of a 200 with an empty body.
func writeJSON(w http.ResponseWriter, status int, v any) {
	body, err := json.Marshal(v)
	if err != nil {
		bridgeLog().Warn("http.encode_failed", "status", status, errAttr(err))
		status, body = http.StatusInternalServerError, []byte(`{"error":"internal encoding error"}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(append(body, '\n'))
}

// sanitizeEnvelopeForEgress replaces an invalid or too-deep payload with a marker. It clones
// the envelope when it changes anything, so shared/cached envelopes are never mutated.
func sanitizeEnvelopeForEgress(env *bus.Envelope) *bus.Envelope {
	payload, changed := bus.SanitizePayloadForEgress(env.Payload)
	if !changed {
		return env
	}
	cp := *env
	cp.Payload = payload
	return &cp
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

// loadBridgeAuth builds the auth store, or a disabled one for --no-auth. A bridge without
// tokens is only acceptable on a loopback address.
func loadBridgeAuth(src authSource, noAuth bool, addr, mode string) *AuthStore {
	switch mode {
	case authSourceFile:
	case authSourceKV:
		if noAuth {
			fatal("-auth-source=kv cannot be combined with -no-auth", nil)
		}
		return newAuthStore(map[string]Principal{}) // filled from the KV once NATS is up
	default:
		fatal(fmt.Sprintf("-auth-source must be %q or %q, got %q", authSourceFile, authSourceKV, mode), nil)
	}
	if src.empty() || noAuth {
		if err := checkNoAuthBind(addr); err != nil {
			fatal("no-auth bind", err)
		}
		bridgeLog().Warn("auth.disabled", "mode", "no_auth", "note", "local Board/producer only; non-production, /hub/* requires token auth")
		return NewDisabledAuth()
	}
	auth, err := LoadAuthSources(src)
	if err != nil {
		fatal("load auth", err)
	}
	bridgeLog().Info("auth.enabled", "source", authSourceFile, "path", src.String(), "tokens", auth.tokenCount())
	return auth
}

func mustRunHealthcheck(addr string) {
	if err := runHealthcheck(addr); err != nil {
		fatal("healthcheck", err)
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
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	return nil
}
