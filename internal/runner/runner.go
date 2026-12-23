package runner

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
)

// Runner pulls messages from bus-bridge, applies concurrency/rate/filter guards,
// invokes the configured Pi Agent command, and manages ack/nak/+WPI lifecycles.
type Runner struct {
	cfg    Config
	client *client.Client
	dedup  *DedupStore
	logOut io.Writer
	logMu  sync.Mutex

	slotMu      sync.Mutex
	activeJobs  int
	inFlightIDs map[string]struct{}
	slotWait    chan struct{} // closed and replaced on releaseJobSlot() to broadcast to all pollers

	rateMu     sync.Mutex
	nextRunAt  time.Time
	minRunStep time.Duration

	wg sync.WaitGroup
}

func New(cfg Config, dedup *DedupStore, logOut io.Writer) (*Runner, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if logOut == nil {
		logOut = os.Stderr
	}
	var step time.Duration
	if cfg.MaxRunsPerMinute > 0 {
		step = time.Minute / time.Duration(cfg.MaxRunsPerMinute)
	}
	cli, err := buildRunnerClient(cfg)
	if err != nil {
		return nil, err
	}
	return &Runner{
		cfg:         cfg,
		client:      cli,
		dedup:       dedup,
		logOut:      logOut,
		inFlightIDs: make(map[string]struct{}),
		slotWait:    make(chan struct{}),
		minRunStep:  step,
	}, nil
}

// LogJSON writes a structured JSON log line to the runner's log stream.
func (r *Runner) LogJSON(event string, fields map[string]any) {
	fields["event"] = event
	fields["ts"] = time.Now().UTC().Format(time.RFC3339Nano)
	line, err := json.Marshal(fields)
	if err != nil {
		return
	}
	r.logMu.Lock()
	defer r.logMu.Unlock()
	_, _ = r.logOut.Write(append(line, '\n'))
}

func (r *Runner) waitAvailableSlots(ctx context.Context) int {
	for {
		r.slotMu.Lock()
		avail := r.cfg.MaxConcurrency - r.activeJobs
		ch := r.slotWait
		r.slotMu.Unlock()
		if avail > 0 {
			return avail
		}
		select {
		case <-ctx.Done():
			return 0
		case <-ch:
		}
	}
}

func (r *Runner) acquireJobSlot(ctx context.Context) bool {
	for {
		r.slotMu.Lock()
		if r.activeJobs < r.cfg.MaxConcurrency {
			r.activeJobs++
			r.slotMu.Unlock()
			return true
		}
		ch := r.slotWait
		r.slotMu.Unlock()
		select {
		case <-ctx.Done():
			return false
		case <-ch:
		}
	}
}

func (r *Runner) releaseJobSlot() {
	r.slotMu.Lock()
	r.activeJobs--
	close(r.slotWait)
	r.slotWait = make(chan struct{})
	r.slotMu.Unlock()
}

func (r *Runner) tryReserveInFlight(id string) bool {
	if id == "" {
		return true
	}
	r.slotMu.Lock()
	defer r.slotMu.Unlock()
	if _, exists := r.inFlightIDs[id]; exists {
		return false
	}
	r.inFlightIDs[id] = struct{}{}
	return true
}

func (r *Runner) releaseInFlight(id string) {
	if id == "" {
		return
	}
	r.slotMu.Lock()
	delete(r.inFlightIDs, id)
	r.slotMu.Unlock()
}

func (r *Runner) waitRateLimit(ctx context.Context) error {
	if r.minRunStep <= 0 {
		return nil
	}
	r.rateMu.Lock()
	now := time.Now()
	wait := time.Until(r.nextRunAt)
	if wait < 0 {
		wait = 0
		r.nextRunAt = now.Add(r.minRunStep)
	} else {
		r.nextRunAt = r.nextRunAt.Add(r.minRunStep)
	}
	r.rateMu.Unlock()

	if wait == 0 {
		return nil
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func (r *Runner) activeQueries() []client.InboxQuery {
	var out []client.InboxQuery
	if r.cfg.Team != "" {
		out = append(out, client.InboxQuery{
			Team:     r.cfg.Team,
			Consumer: r.cfg.Consumer,
			Wait:     r.cfg.PollWait,
			AutoAck:  false,
		})
	}
	if r.cfg.WS != "" && r.cfg.Agent != "" {
		out = append(out, client.InboxQuery{
			WS:      r.cfg.WS,
			Agent:   r.cfg.Agent,
			Wait:    r.cfg.PollWait,
			AutoAck: false,
		})
	}
	return out
}

func queryTargetLabel(q client.InboxQuery) string {
	if q.Team != "" {
		return "team:" + q.Team
	}
	return "agent:" + q.WS + "/" + q.Agent
}

func (r *Runner) pollLoop(ctx context.Context, base client.InboxQuery) {
	target := queryTargetLabel(base)
	backoff := time.Second
	for {
		avail := r.waitAvailableSlots(ctx)
		if avail == 0 {
			return
		}
		q := base
		q.Max = avail
		res, err := r.client.PullInbox(ctx, q)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			r.LogJSON("pull_error", map[string]any{"target": target, "error": err.Error(), "backoff": backoff.String()})
			if !SleepCtx(ctx, backoff) {
				return
			}
			backoff = min(backoff*2, r.cfg.MaxBackoff)
			continue
		}
		backoff = time.Second

		for _, item := range res.Messages {
			r.dispatchItem(ctx, item, res.MaxDeliver)
		}
	}
}

// startTickLoop calls fn(loopCtx) on every period tick (no immediate tick) until the returned stop func cancels and waits.
func startTickLoop(ctx context.Context, period time.Duration, fn func(context.Context)) func() {
	loopCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(period)
		defer ticker.Stop()
		for {
			select {
			case <-loopCtx.Done():
				return
			case <-ticker.C:
				fn(loopCtx)
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

func (r *Runner) publishEventWithTimeout(ws, traceID, eventType, state, summary string, timeout time.Duration) error {
	ev := &bus.Envelope{
		TraceID:   traceID,
		Team:      r.selfTeam(),
		WS:        ws,
		From:      r.selfAgent(),
		Kind:      bus.KindEvent,
		EventType: eventType,
		State:     state,
		Summary:   summary,
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	_, err := r.client.PublishEvent(ctx, ev)
	return err
}

func (r *Runner) publishPresence(eventType, state, summary string) {
	if r.cfg.DisablePresence {
		return
	}
	ws := r.selfWS()
	if ws == "" {
		return
	}
	if err := r.publishEventWithTimeout(ws, "", eventType, state, summary, 3*time.Second); err != nil {
		r.LogJSON("presence_error", map[string]any{"state": state, "error": err.Error()})
	}
}

func (r *Runner) startPresenceHeartbeat(ctx context.Context) func() {
	if r.cfg.DisablePresence || r.cfg.PresenceInterval <= 0 || r.selfWS() == "" {
		return func() {}
	}
	return startTickLoop(ctx, r.cfg.PresenceInterval, func(_ context.Context) {
		r.slotMu.Lock()
		busy := r.activeJobs > 0
		r.slotMu.Unlock()
		if busy {
			r.publishPresence(bus.EventTypeHeartbeat, bus.StateWorking, "runner working heartbeat")
		} else {
			r.publishPresence(bus.EventTypeHeartbeat, bus.StateIdle, "runner idle heartbeat")
		}
	})
}

// Run polls the configured team and/or per-agent inboxes until ctx is cancelled,
// then waits for active pollers and child runs to settle.
func (r *Runner) Run(ctx context.Context) error {
	r.publishPresence(bus.EventTypeJoin, bus.StateIdle, "runner online")
	stopPresence := r.startPresenceHeartbeat(ctx)
	defer func() {
		stopPresence()
		r.wg.Wait()
		r.publishPresence(bus.EventTypeLeave, bus.StateOffline, "runner stopped")
	}()

	queries := r.activeQueries()
	if len(queries) == 1 {
		r.pollLoop(ctx, queries[0])
		return nil
	}
	var pollWG sync.WaitGroup
	for _, q := range queries {
		pollWG.Add(1)
		go func(query client.InboxQuery) {
			defer pollWG.Done()
			r.pollLoop(ctx, query)
		}(q)
	}
	pollWG.Wait()
	return nil
}

// SleepCtx pauses for d or until ctx is canceled, returning false on cancellation.
func SleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (r *Runner) dispatchItem(ctx context.Context, item client.InboxItem, maxDeliver int) {
	var env bus.Envelope
	if err := json.Unmarshal(item.Envelope, &env); err != nil {
		r.LogJSON("invalid_envelope_ack", map[string]any{"seq": item.Seq, "error": err.Error()})
		r.ackWithTimeout(item.AckToken, "ack", env.ID, item.NumDelivered)
		return
	}
	if err := env.Validate(); err != nil {
		r.LogJSON("invalid_envelope_ack", map[string]any{"seq": item.Seq, "envelope_id": env.ID, "error": err.Error()})
		r.ackWithTimeout(item.AckToken, "ack", env.ID, item.NumDelivered)
		return
	}

	if r.dedup != nil && r.dedup.Has(env.ID) {
		r.LogJSON("dedup_hit", map[string]any{
			"envelope_id": env.ID, "trace_id": env.TraceID, "num_delivered": item.NumDelivered,
		})
		r.ackWithTimeout(item.AckToken, "ack", env.ID, item.NumDelivered)
		return
	}

	if r.cfg.SkipExpired && env.IsExpired(time.Now()) {
		r.LogJSON("skipped_expired", map[string]any{
			"envelope_id": env.ID, "kind": env.Kind, "expires_at": env.ExpiresAt,
			"trace_id": env.TraceID, "num_delivered": item.NumDelivered,
		})
		r.ackWithTimeout(item.AckToken, "ack", env.ID, item.NumDelivered)
		return
	}

	if !r.cfg.MatchesFilter(&env) {
		r.LogJSON("skipped_filter", map[string]any{
			"envelope_id": env.ID, "kind": env.Kind, "artifact_type": env.ArtifactType,
			"trace_id": env.TraceID, "num_delivered": item.NumDelivered,
		})
		r.ackWithTimeout(item.AckToken, "ack", env.ID, item.NumDelivered)
		return
	}

	maxHops := effectiveMaxHops(&env)
	if env.Hop >= maxHops {
		r.reportHopLimit(&env, maxHops)
		r.ackWithTimeout(item.AckToken, "ack", env.ID, item.NumDelivered)
		return
	}

	if !r.tryReserveInFlight(env.ID) {
		// Original execution is still running; extend AckWait without early-acking.
		r.LogJSON("in_flight_duplicate", map[string]any{
			"envelope_id": env.ID, "trace_id": env.TraceID, "num_delivered": item.NumDelivered,
		})
		r.ackWithTimeout(item.AckToken, "in_progress", env.ID, item.NumDelivered)
		return
	}

	// Atomically enforce MaxConcurrency across dual pollers without starving empty long-polls
	// or burning MaxDeliver on the rare simultaneous-arrival race.
	if !r.acquireJobSlot(ctx) {
		r.releaseInFlight(env.ID)
		return
	}

	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer r.releaseJobSlot()
		defer r.releaseInFlight(env.ID)
		r.executeItem(ctx, item, &env, maxDeliver)
	}()
}

func (r *Runner) reportHopLimit(env *bus.Envelope, maxHops int) {
	r.LogJSON("hop_limit_exceeded", map[string]any{
		"envelope_id": env.ID, "trace_id": env.TraceID, "hop": env.Hop, "max_hops": maxHops,
	})
	ws := r.selfWS()
	if ws == "" {
		return
	}
	payload, _ := json.Marshal(map[string]any{
		"reason": "hop_limit_exceeded", "event_id": env.ID, "hop": env.Hop, "max_hops": maxHops,
	})
	ev := &bus.Envelope{
		TraceID: env.TraceID,
		CorrID:  cmp.Or(env.CorrID, env.ID),
		ReplyTo: env.ReplyTo,
		Team:    r.selfTeam(),
		WS:      ws,
		From:    r.selfAgent(),
		Kind:    bus.KindEvent,
		State:   bus.StateError,
		Hop:     env.Hop,
		MaxHops: maxHops,
		Summary: "hop limit exceeded (" + strconv.Itoa(env.Hop) + "/" + strconv.Itoa(maxHops) + ") for " + env.ID,
		Payload: payload,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := r.client.PublishEvent(ctx, ev); err != nil {
		r.LogJSON("hop_limit_report_error", map[string]any{"envelope_id": env.ID, "error": err.Error()})
	}
}

func (r *Runner) startHeartbeat(ctx context.Context, ackToken, envID string, numDelivered uint64) func() {
	return startTickLoop(ctx, r.cfg.HeartbeatInterval, func(hbCtx context.Context) {
		reqCtx, reqCancel := context.WithTimeout(hbCtx, 5*time.Second)
		_, err := r.client.Ack(reqCtx, ackToken, "in_progress")
		reqCancel()
		if err != nil && hbCtx.Err() == nil {
			r.LogJSON("heartbeat_error", map[string]any{
				"envelope_id": envID, "num_delivered": numDelivered, "error": err.Error(),
			})
		}
	})
}

func (r *Runner) selfTeam() string {
	return cmp.Or(r.cfg.Team, r.cfg.DefaultTeam)
}

func (r *Runner) selfWS() string {
	return cmp.Or(r.cfg.WS, r.cfg.DefaultWS)
}

func (r *Runner) selfAgent() string {
	return cmp.Or(r.cfg.Agent, r.cfg.IdentityName, r.cfg.Consumer, "runner")
}

func effectiveMaxHops(env *bus.Envelope) int {
	if env.MaxHops > 0 {
		return env.MaxHops
	}
	return bus.DefaultMaxHops
}

// sanitizeEnvValue strips ASCII control characters (including NUL, which fails exec,
// and CR/LF) from untrusted envelope metadata before injecting into child process env.
func sanitizeEnvValue(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '\r' || c == '\n' || c == '\t' {
			b.WriteByte(' ')
			continue
		}
		if c < 0x20 || c == 0x7f {
			continue
		}
		b.WriteByte(c)
	}
	return b.String()
}

func (r *Runner) childEnv(env *bus.Envelope, replyFile string) []string {
	out := append(os.Environ(),
		"MSGBUS_URL="+r.cfg.BridgeURL,
		"MSGBUS_TEAM="+r.selfTeam(),
		"MSGBUS_WS="+r.selfWS(),
		"MSGBUS_AGENT="+r.selfAgent(),
		"MSGBUS_EVENT_ID="+sanitizeEnvValue(env.ID),
		"MSGBUS_TRACE_ID="+sanitizeEnvValue(env.TraceID),
		"MSGBUS_CORR_ID="+sanitizeEnvValue(env.CorrID),
		"MSGBUS_KIND="+sanitizeEnvValue(env.Kind),
		"MSGBUS_ARTIFACT_TYPE="+sanitizeEnvValue(env.ArtifactType),
		"MSGBUS_FROM="+sanitizeEnvValue(env.From),
		"MSGBUS_FROM_TEAM="+sanitizeEnvValue(env.Team),
		"MSGBUS_FROM_WS="+sanitizeEnvValue(env.WS),
		"MSGBUS_SUMMARY="+sanitizeEnvValue(env.Summary),
		"MSGBUS_REPLY_FILE="+replyFile,
		"MSGBUS_HOP="+strconv.Itoa(env.Hop),
		"MSGBUS_MAX_HOPS="+strconv.Itoa(effectiveMaxHops(env)),
	)
	if env.ReplyTo != nil {
		out = append(out,
			"MSGBUS_REPLY_TO_TEAM="+sanitizeEnvValue(env.ReplyTo.Team),
			"MSGBUS_REPLY_TO_WS="+sanitizeEnvValue(env.ReplyTo.WS),
			"MSGBUS_REPLY_TO_AGENT="+sanitizeEnvValue(env.ReplyTo.Agent),
			"MSGBUS_REPLY_TO_CORR_ID="+sanitizeEnvValue(env.ReplyTo.CorrID),
		)
	}
	filtered := make([]string, 0, len(out)+1)
	for _, kv := range out {
		if !strings.HasPrefix(kv, "MSGBUS_TOKEN=") {
			filtered = append(filtered, kv)
		}
	}
	tok := r.cfg.Token
	if r.client != nil {
		tok = r.client.Token()
	}
	if !r.cfg.NoPassToken && tok != "" {
		filtered = append(filtered, "MSGBUS_TOKEN="+sanitizeEnvValue(tok))
	}
	return filtered
}

func (r *Runner) createReplyFile() (string, func()) {
	f, err := os.CreateTemp("", "msgbus-reply-*")
	if err != nil {
		r.LogJSON("reply_file_error", map[string]any{"error": err.Error()})
		return "", func() {}
	}
	path := f.Name()
	_ = f.Close()
	return path, func() { _ = os.Remove(path) }
}

func (r *Runner) reportState(env *bus.Envelope, state, summary string) {
	if !r.cfg.ReportState {
		return
	}
	ws := r.selfWS()
	if ws == "" {
		r.LogJSON("state_report_skipped", map[string]any{
			"envelope_id": env.ID, "state": state, "reason": "missing ws (pass -ws)",
		})
		return
	}
	if err := r.publishEventWithTimeout(ws, env.TraceID, "", state, summary, 5*time.Second); err != nil {
		r.LogJSON("state_report_error", map[string]any{
			"envelope_id": env.ID, "state": state, "error": err.Error(),
		})
	}
}

// BuildReplyEnvelope creates a response envelope from raw reply text or structured JSON
// ({summary, payload, refs}), routing cross-team via to_team or intra-team via to.
func BuildReplyEnvelope(selfTeam, selfWS, selfAgent string, orig *bus.Envelope, raw []byte) (*bus.Envelope, bool) {
	text := strings.TrimSpace(string(raw))
	if text == "" {
		return nil, false
	}
	reply := &bus.Envelope{
		TraceID: orig.TraceID,
		CorrID:  cmp.Or(orig.CorrID, orig.ID),
		Team:    selfTeam,
		WS:      selfWS,
		From:    selfAgent,
		Kind:    bus.KindResponse,
		Hop:     orig.Hop + 1,
	}
	if orig.MaxHops > 0 {
		reply.MaxHops = orig.MaxHops
	}
	if orig.ReplyTo != nil {
		applyReplyToTarget(reply, orig.ReplyTo, orig, selfTeam)
	} else {
		applyOriginTarget(reply, orig, selfTeam)
	}

	if strings.HasPrefix(text, "{") {
		var custom struct {
			Summary string          `json:"summary"`
			Payload json.RawMessage `json:"payload"`
			Refs    []bus.Ref       `json:"refs"`
		}
		if err := json.Unmarshal([]byte(text), &custom); err == nil && (custom.Summary != "" || len(custom.Payload) > 0 || len(custom.Refs) > 0) {
			reply.Summary = custom.Summary
			reply.Payload = custom.Payload
			reply.Refs = custom.Refs
			return reply, true
		}
	}
	reply.Summary = text
	return reply, true
}

func applyOriginTarget(reply *bus.Envelope, orig *bus.Envelope, selfTeam string) {
	reply.ToWS = orig.WS
	if orig.Team != "" && selfTeam != "" && orig.Team != selfTeam {
		reply.ToTeam = orig.Team
		return
	}
	reply.To = orig.From
}

func applyReplyToTarget(reply *bus.Envelope, rt *bus.ReplyTo, orig *bus.Envelope, selfTeam string) {
	reply.CorrID = cmp.Or(rt.CorrID, orig.CorrID, orig.ID)
	reply.ToWS = cmp.Or(rt.WS, orig.WS)
	switch {
	case rt.Team != "" && rt.Team != selfTeam:
		reply.ToTeam = rt.Team
	case rt.Agent != "":
		reply.To = rt.Agent
	default:
		reply.To = orig.From
	}
}

func (r *Runner) maybeAutoReply(orig *bus.Envelope, replyFile string) {
	if replyFile == "" {
		return
	}
	raw, err := os.ReadFile(replyFile)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			r.LogJSON("auto_reply_error", map[string]any{"envelope_id": orig.ID, "error": err.Error()})
		}
		return
	}
	ws := r.selfWS()
	if ws == "" {
		if strings.TrimSpace(string(raw)) != "" {
			r.LogJSON("auto_reply_skipped", map[string]any{
				"envelope_id": orig.ID, "reason": "missing ws (pass -ws)",
			})
		}
		return
	}
	reply, ok := BuildReplyEnvelope(r.selfTeam(), ws, r.selfAgent(), orig, raw)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := r.client.PublishEvent(ctx, reply); err != nil {
		r.LogJSON("auto_reply_error", map[string]any{"envelope_id": orig.ID, "error": err.Error()})
		return
	}
	r.LogJSON("auto_reply_sent", map[string]any{
		"envelope_id": orig.ID, "corr_id": reply.CorrID, "to_team": reply.ToTeam, "to": reply.To,
	})
}

func (r *Runner) runChildCommand(ctx context.Context, envRaw []byte, env *bus.Envelope, replyFile string) (exitCode int, timedOut bool, runErr error) {
	cmd := exec.CommandContext(ctx, r.cfg.Command[0], r.cfg.Command[1:]...)
	// Put child in its own process group so timeout/cancel kills shell wrappers and grandchildren.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	cmd.WaitDelay = 2 * time.Second
	// Pass pure envelope JSON only over stdin — never expose ack_token to child processes.
	cmd.Stdin = bytes.NewReader(envRaw)
	cmd.Env = r.childEnv(env, replyFile)
	err := cmd.Run()
	if err == nil {
		return 0, false, nil
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return -1, true, err
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode(), false, err
	}
	return -1, false, err
}

func clampRetries(cfgMax, serverMaxDeliver int) int {
	limit := cfgMax
	if serverMaxDeliver > 0 && (limit <= 0 || limit > serverMaxDeliver) {
		limit = serverMaxDeliver
	}
	if limit <= 0 {
		return DefaultMaxRetries
	}
	return limit
}

func (r *Runner) executeItem(ctx context.Context, item client.InboxItem, env *bus.Envelope, maxDeliver int) {
	// Keep +WPI heartbeat active immediately (including during rate-limit wait and finalization).
	stopHB := r.startHeartbeat(ctx, item.AckToken, env.ID, item.NumDelivered)
	defer stopHB()

	if err := r.waitRateLimit(ctx); err != nil {
		return
	}

	start := time.Now()
	r.LogJSON("run_start", map[string]any{
		"envelope_id": env.ID, "trace_id": env.TraceID, "kind": env.Kind, "num_delivered": item.NumDelivered,
	})

	runCtx, cancel := context.WithTimeout(ctx, r.cfg.RunTimeout)
	defer cancel()

	replyFile, cleanupReply := r.createReplyFile()
	defer cleanupReply()

	r.reportState(env, bus.StateWorking, cmp.Or(env.Summary, "processing "+env.Kind))
	exitCode, timedOut, runErr := r.runChildCommand(runCtx, item.Envelope, env, replyFile)

	// If the runner itself is shutting down while the child failed/aborted,
	// skip finalizing so JetStream redelivers after AckWait.
	if ctx.Err() != nil && runErr != nil && !timedOut {
		return
	}

	durationMs := time.Since(start).Milliseconds()
	r.finalizeItem(item, env, maxDeliver, exitCode, timedOut, durationMs, runErr, replyFile)
}

func (r *Runner) finalizeItem(
	item client.InboxItem,
	env *bus.Envelope,
	maxDeliver int,
	exitCode int,
	timedOut bool,
	durationMs int64,
	runErr error,
	replyFile string,
) {
	if runErr == nil && exitCode == 0 {
		r.maybeAutoReply(env, replyFile)
		r.reportState(env, bus.StateDone, cmp.Or(env.Summary, "completed "+env.Kind))
		if r.dedup != nil {
			if err := r.dedup.MarkDone(env.ID); err != nil {
				r.LogJSON("dedup_write_error", map[string]any{"envelope_id": env.ID, "error": err.Error()})
			}
		}
		r.ackWithTimeout(item.AckToken, "ack", env.ID, item.NumDelivered)
		r.LogJSON("run_complete", map[string]any{
			"envelope_id": env.ID, "trace_id": env.TraceID, "num_delivered": item.NumDelivered,
			"exit_code": 0, "duration_ms": durationMs,
		})
		return
	}

	if !timedOut && exitCode == r.cfg.DeterministicExitCode {
		r.reportState(env, bus.StateError, "deterministic failure processing "+env.ID)
		r.ackWithTimeout(item.AckToken, "ack", env.ID, item.NumDelivered)
		r.LogJSON("deterministic_failure", map[string]any{
			"envelope_id": env.ID, "trace_id": env.TraceID, "num_delivered": item.NumDelivered,
			"exit_code": exitCode, "duration_ms": durationMs,
		})
		return
	}

	limit := clampRetries(r.cfg.MaxRetries, maxDeliver)
	if item.NumDelivered > 0 && int(item.NumDelivered) < limit {
		r.reportState(env, bus.StateError, "transient failure; retrying "+env.ID)
		r.ackWithTimeout(item.AckToken, "nak", env.ID, item.NumDelivered)
		r.LogJSON("transient_failure_nak", map[string]any{
			"envelope_id": env.ID, "trace_id": env.TraceID, "num_delivered": item.NumDelivered,
			"max_retries": limit, "exit_code": exitCode, "timed_out": timedOut, "duration_ms": durationMs,
		})
		return
	}

	r.reportState(env, bus.StateError, "max retries exceeded for "+env.ID)
	r.ackWithTimeout(item.AckToken, "ack", env.ID, item.NumDelivered)
	r.LogJSON("max_retries_exceeded", map[string]any{
		"envelope_id": env.ID, "trace_id": env.TraceID, "num_delivered": item.NumDelivered,
		"max_retries": limit, "exit_code": exitCode, "timed_out": timedOut, "duration_ms": durationMs,
	})
}

func (r *Runner) ackWithTimeout(ackToken, action, envID string, numDelivered uint64) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := r.client.Ack(ctx, ackToken, action); err != nil {
		r.LogJSON("ack_error", map[string]any{
			"envelope_id": envID, "action": action, "num_delivered": numDelivered, "error": err.Error(),
		})
	}
}
