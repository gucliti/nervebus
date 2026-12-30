package runner

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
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

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
)

// Runner consumes messages from the bridge hub v2 delivery stream, applies
// concurrency/rate/filter guards, invokes the configured agent command, and batches hub acks.
type Runner struct {
	cfg    Config
	client *client.Client
	dedup  *DedupStore
	logOut io.Writer
	logMu  sync.Mutex

	slotMu      sync.Mutex
	activeJobs  int
	inFlightIDs map[string]struct{}
	slotWait    chan struct{} // closed and replaced on releaseJobSlot() to broadcast to waiters

	rateMu     sync.Mutex
	nextRunAt  time.Time
	minRunStep time.Duration

	wg sync.WaitGroup

	hubAckMu      sync.Mutex
	hubAckPending []string
	hubAckWake    chan struct{}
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
	r := &Runner{
		cfg:         cfg,
		client:      cli,
		dedup:       dedup,
		logOut:      logOut,
		inFlightIDs: make(map[string]struct{}),
		slotWait:    make(chan struct{}),
		minRunStep:  step,
	}
	if dedup != nil {
		// Persistence is batched off the ACK path; surface background flush failures in
		// the runner log without blocking message completion.
		dedup.SetErrorHandler(func(err error) {
			r.LogJSON("dedup_flush_error", map[string]any{"error": err.Error()})
		})
	}
	return r, nil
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

// publishEventSeq publishes a state event and returns the assigned stream sequence.
func (r *Runner) publishEventSeq(ws, traceID, state, summary string, timeout time.Duration) (uint64, error) {
	ev := &bus.Envelope{
		TraceID: traceID,
		Team:    r.selfTeam(),
		WS:      ws,
		From:    r.selfAgent(),
		Kind:    bus.KindEvent,
		State:   state,
		Summary: summary,
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	resp, err := r.client.PublishEvent(ctx, ev)
	if err != nil {
		return 0, err
	}
	return resp.Seq, nil
}

// Run opens the hub v2 delivery stream until ctx is cancelled,
// then waits for active child runs to settle, flushes pending acks, and leaves the hub.
func (r *Runner) Run(ctx context.Context) error {
	stopAck := r.startHubAckLoop()
	defer func() {
		r.wg.Wait()
		stopAck()
		r.hubLeave()
	}()

	r.runHub(ctx)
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

func (r *Runner) dispatchItem(ctx context.Context, item api.DeliveryItem, maxDeliver int) {
	var env bus.Envelope
	if err := json.Unmarshal(item.Envelope, &env); err != nil {
		r.LogJSON("invalid_envelope_ack", map[string]any{"seq": item.Seq, "error": err.Error()})
		r.queueHubAck(item.AckToken)
		return
	}
	if err := env.Validate(); err != nil {
		r.LogJSON("invalid_envelope_ack", map[string]any{"seq": item.Seq, "envelope_id": env.ID, "error": err.Error()})
		r.queueHubAck(item.AckToken)
		return
	}

	if r.dedup != nil && r.dedup.Has(env.ID) {
		r.LogJSON("dedup_hit", map[string]any{
			"envelope_id": env.ID, "trace_id": env.TraceID, "num_delivered": item.NumDelivered,
		})
		r.queueHubAck(item.AckToken)
		return
	}

	if r.skipIfExpired(item, &env) {
		return
	}

	if !r.cfg.MatchesFilter(&env) {
		r.LogJSON("skipped_filter", map[string]any{
			"envelope_id": env.ID, "kind": env.Kind, "artifact_type": env.ArtifactType,
			"trace_id": env.TraceID, "num_delivered": item.NumDelivered,
		})
		r.queueHubAck(item.AckToken)
		return
	}

	maxHops := effectiveMaxHops(&env)
	if env.Hop >= maxHops {
		r.reportHopLimit(&env, maxHops)
		r.queueHubAck(item.AckToken)
		return
	}

	if !r.tryReserveInFlight(env.ID) {
		// Original execution is still running; leave unacked so the hub keeps tracking it.
		r.LogJSON("in_flight_duplicate", map[string]any{
			"envelope_id": env.ID, "trace_id": env.TraceID, "num_delivered": item.NumDelivered,
		})
		return
	}

	// Atomically enforce MaxConcurrency without burning retry budget on simultaneous arrival.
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
	r.emitErrorAudit(env, ws, maxHops, "hop limit exceeded ("+strconv.Itoa(env.Hop)+"/"+strconv.Itoa(maxHops)+") for "+env.ID,
		map[string]any{"reason": "hop_limit_exceeded", "event_id": env.ID, "hop": env.Hop, "max_hops": maxHops},
		"hop_limit_report_error")
}

func (r *Runner) emitErrorAudit(env *bus.Envelope, ws string, maxHops int, summary string, payloadMap map[string]any, errEvent string) {
	payload, _ := json.Marshal(payloadMap)
	ev := &bus.Envelope{
		TraceID:  env.TraceID,
		CorrID:   cmp.Or(env.CorrID, env.ID),
		ParentID: env.ID,
		ReplyTo:  env.ReplyTo,
		Team:     r.selfTeam(),
		WS:       ws,
		From:     r.selfAgent(),
		Kind:     bus.KindEvent,
		State:    bus.StateError,
		Hop:      env.Hop,
		MaxHops:  maxHops,
		Summary:  summary,
		Payload:  payload,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := r.client.PublishEvent(ctx, ev); err != nil {
		r.LogJSON(errEvent, map[string]any{"envelope_id": env.ID, "error": err.Error()})
	}
}

func (r *Runner) selfTeam() string {
	return cmp.Or(r.cfg.Team, r.cfg.DefaultTeam)
}

func (r *Runner) selfWS() string {
	return cmp.Or(r.cfg.WS, r.cfg.DefaultWS)
}

func (r *Runner) selfAgent() string {
	return cmp.Or(r.cfg.Agent, r.cfg.IdentityName, "runner")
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

func boolEnv(b bool) string {
	if b {
		return "1"
	}
	return "0"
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
		"MSGBUS_DELIVERY="+sanitizeEnvValue(env.Delivery),
		"MSGBUS_SUMMARY="+sanitizeEnvValue(env.Summary),
		"MSGBUS_REPLY_FILE="+replyFile,
		"MSGBUS_HOP="+strconv.Itoa(env.Hop),
		"MSGBUS_MAX_HOPS="+strconv.Itoa(effectiveMaxHops(env)),
		"MSGBUS_NO_REPLY="+boolEnv(env.NoReply),
	)
	if env.ReplyTo != nil {
		out = append(out,
			"MSGBUS_REPLY_TO_TEAM="+sanitizeEnvValue(env.ReplyTo.Team),
			"MSGBUS_REPLY_TO_WS="+sanitizeEnvValue(env.ReplyTo.WS),
			"MSGBUS_REPLY_TO_AGENT="+sanitizeEnvValue(env.ReplyTo.Agent),
			"MSGBUS_REPLY_TO_CORR_ID="+sanitizeEnvValue(env.ReplyTo.CorrID),
			"MSGBUS_REPLY_TO_MODE="+sanitizeEnvValue(env.ReplyTo.Mode),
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
	if _, err := r.publishEventSeq(ws, env.TraceID, state, summary, 5*time.Second); err != nil {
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
		TraceID:  orig.TraceID,
		CorrID:   cmp.Or(orig.CorrID, orig.ID),
		ParentID: orig.ID,
		Team:     selfTeam,
		WS:       selfWS,
		From:     selfAgent,
		Kind:     bus.KindResponse,
		Hop:      orig.Hop + 1,
	}
	if orig.MaxHops > 0 {
		reply.MaxHops = orig.MaxHops
	}
	if orig.ReplyTo != nil {
		applyReplyToTarget(reply, orig.ReplyTo, orig)
	} else {
		applyOriginTarget(reply, orig)
	}

	reply.ID = deterministicReplyID(orig, reply)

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

// deterministicReplyID derives the reply id from the input id and the reply target, so a
// redelivered input republishes the same id and the bridge/JetStream dedup window (5m)
// collapses it. This is at-least-once with best-effort dedup, not exactly-once.
func deterministicReplyID(orig, reply *bus.Envelope) string {
	sum := sha256.Sum256([]byte(strings.Join([]string{orig.ID, reply.ToTeam, reply.ToWS, reply.To, reply.Delivery, reply.CorrID}, "|")))
	return "evt_rpl_" + hex.EncodeToString(sum[:8])
}

// applyOriginTarget answers a request that carries no reply_to: direct and broadcast requests
// are answered direct to the sender (team+ws+agent), a queue request to the sender's team work
// queue. A broadcast is never mirrored back (a broadcast reply to a broadcast fans out N*M);
// without a sender ws or agent to address, a broadcast request falls back to the queue.
func applyOriginTarget(reply *bus.Envelope, orig *bus.Envelope) {
	reply.Delivery, reply.ToTeam = orig.Delivery, orig.Team
	if orig.Delivery == bus.DeliveryBroadcast {
		reply.Delivery = bus.DeliveryQueue
		if orig.WS != "" && orig.From != "" {
			reply.Delivery = bus.DeliveryDirect
		}
	}
	if reply.Delivery == bus.DeliveryDirect {
		reply.ToWS, reply.To = orig.WS, orig.From
	}
}

// applyReplyToTarget routes a reply by reply_to.mode, which validation requires.
func applyReplyToTarget(reply *bus.Envelope, rt *bus.ReplyTo, orig *bus.Envelope) {
	reply.CorrID = cmp.Or(rt.CorrID, orig.CorrID, orig.ID)
	reply.Delivery, reply.ToTeam = rt.Mode, rt.Team
	if rt.Mode == bus.DeliveryDirect {
		reply.ToWS, reply.To = rt.WS, rt.Agent
	}
}

// errNoReply means the child produced no reply content (no file, or only whitespace).
var errNoReply = errors.New("no reply produced")

// maybeAutoReply publishes the reply written by the child. It returns errNoReply when there
// was nothing to send, or the publish error when a reply was due but could not be sent.
func (r *Runner) maybeAutoReply(orig *bus.Envelope, replyFile string) error {
	if replyFile == "" {
		return errNoReply
	}
	raw, err := os.ReadFile(replyFile)
	if errors.Is(err, os.ErrNotExist) || (err == nil && strings.TrimSpace(string(raw)) == "") {
		return errNoReply
	}
	if err != nil {
		r.LogJSON("auto_reply_error", map[string]any{"envelope_id": orig.ID, "error": err.Error()})
		return err
	}
	return r.sendReply(orig, raw)
}

// logReplyUnmet records a skipped reply. For a reply_required input it is also logged as
// reply_required_unmet: with no route (no -ws) or only this runner as requester there is
// nobody to send a terminal response to, so the input is acked and the gap is explicit.
func (r *Runner) logReplyUnmet(orig *bus.Envelope, event, reason string) {
	r.LogJSON(event, map[string]any{"envelope_id": orig.ID, "reason": reason})
	if orig.ReplyRequired {
		r.LogJSON("reply_required_unmet", map[string]any{"envelope_id": orig.ID, "reason": reason})
	}
}

// sendReply builds, self-checks and publishes one reply for orig.
func (r *Runner) sendReply(orig *bus.Envelope, raw []byte) error {
	ws := r.selfWS()
	if ws == "" {
		r.logReplyUnmet(orig, "auto_reply_skipped", "missing ws (pass -ws)")
		return nil
	}
	reply, ok := BuildReplyEnvelope(r.selfTeam(), ws, r.selfAgent(), orig, raw)
	if !ok {
		return errNoReply
	}
	// A self-addressed reply (reply_to pointing back at this runner, or a default
	// target that resolves to our own agent) would be consumed by this same runner
	// and answered again, producing a loop bounded only by the hop budget. Drop it.
	if r.isSelfTarget(reply) {
		r.logReplyUnmet(orig, "auto_reply_skipped", "self_target")
		return nil
	}
	if err := r.publishReplyWithRetry(reply); err != nil {
		r.LogJSON("auto_reply_error", map[string]any{"envelope_id": orig.ID, "error": err.Error()})
		r.reportAutoReplyFailure(orig, ws, err)
		return err
	}
	r.LogJSON("auto_reply_sent", map[string]any{
		"envelope_id": orig.ID, "corr_id": reply.CorrID, "to_team": reply.ToTeam, "to": reply.To,
	})
	return nil
}

// sendTerminalReply answers a reply_required input that will not get a normal reply: the
// child produced nothing, failed deterministically, or ran out of retries. The requester gets
// a response carrying status/reason instead of silence.
func (r *Runner) sendTerminalReply(orig *bus.Envelope, status, reason string, exitCode int) error {
	raw, err := json.Marshal(map[string]any{
		"summary": "reply_required " + status + " for " + orig.ID + ": " + reason,
		"payload": map[string]any{"status": status, "reason": reason, "exit_code": exitCode, "input_id": orig.ID},
	})
	if err != nil {
		return err
	}
	return r.sendReply(orig, raw)
}

// settleReply handles the success path: the child's own reply, or for reply_required inputs
// a terminal "no_reply" response when it wrote none.
func (r *Runner) settleReply(env *bus.Envelope, replyFile string) error {
	if env.NoReply {
		r.LogJSON("no_reply_skipped", map[string]any{"envelope_id": env.ID})
		return nil
	}
	err := r.maybeAutoReply(env, replyFile)
	if !errors.Is(err, errNoReply) {
		return err
	}
	if env.ReplyRequired {
		return r.sendTerminalReply(env, "no_reply", "child exited 0 without writing a reply", 0)
	}
	return nil
}

// holdForReply reports whether the input must stay un-acked because a required reply could not
// be published and may succeed on redelivery.
func (r *Runner) holdForReply(item api.DeliveryItem, env *bus.Envelope, maxDeliver int, err error) bool {
	if err == nil || !env.ReplyRequired || errors.Is(err, errNoReply) || isPermanentPublishError(err) {
		return false
	}
	return r.nakForReply(item, env, maxDeliver)
}

// failReply sends the terminal error response for a reply_required input that is about to be
// acked as failed. It reports true when that response could not be published and the input is
// held for redelivery instead.
func (r *Runner) failReply(item api.DeliveryItem, env *bus.Envelope, maxDeliver int, reason string, exitCode int) bool {
	if env.NoReply || !env.ReplyRequired {
		return false
	}
	return r.holdForReply(item, env, maxDeliver, r.sendTerminalReply(env, "error", reason, exitCode))
}

// replyPublishAttempts bounds in-process retries of a reply publish. The reply id is
// deterministic, so a retry after an ambiguous failure is collapsed by the dedup window.
const replyPublishAttempts = 3

func (r *Runner) publishReplyWithRetry(reply *bus.Envelope) error {
	var err error
	for attempt := 0; attempt < replyPublishAttempts; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(attempt) * 200 * time.Millisecond)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err = r.client.PublishEvent(ctx, reply)
		cancel()
		if err == nil || isPermanentPublishError(err) {
			return err
		}
	}
	return err
}

// isPermanentPublishError reports a 4xx rejection (hop limit, validation, conflict) that a
// retry can never fix. 408 and 429 are transient.
func isPermanentPublishError(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, " status 4") && !strings.Contains(msg, " status 408") && !strings.Contains(msg, " status 429")
}

func (r *Runner) reportAutoReplyFailure(orig *bus.Envelope, ws string, pubErr error) {
	msg := pubErr.Error()
	if len(msg) > 256 {
		msg = msg[:256]
	}
	r.emitErrorAudit(orig, ws, effectiveMaxHops(orig), "auto-reply failed for "+orig.ID+": "+msg,
		map[string]any{"reason": "auto_reply_failed", "event_id": orig.ID, "error": msg},
		"auto_reply_report_error")
}

// skipOwnEcho acks and drops a broadcast ("b") or direct ("d") frame this runner sent itself and
// reports whether it did. The bridge echoes an agent's own broadcast and direct mail back on its
// stream; the full (team, ws, from) identity must match, and queue frames are never skipped.
// An own direct is recorded in the dedup store before its ack is queued, so a redelivery after
// a lost ack is a dedup hit rather than a fresh run. The bridge ignores acks for broadcast
// frames, so the broadcast ack is only local bookkeeping.
func (r *Runner) skipOwnEcho(kind string, item api.DeliveryItem) bool {
	if kind != "b" && kind != "d" {
		return false
	}
	var env bus.Envelope
	if json.Unmarshal(item.Envelope, &env) != nil {
		return false
	}
	if env.Team != r.selfTeam() || env.WS != r.selfWS() || env.From != r.selfAgent() {
		return false
	}
	event := "own_broadcast_skipped"
	if kind == "d" {
		event = "own_direct_skipped"
		if r.dedup != nil {
			if err := r.dedup.MarkDone(env.ID); err != nil {
				r.LogJSON("dedup_mark_error", map[string]any{"id": env.ID, "error": err.Error()})
			}
		}
	}
	r.queueHubAck(item.AckToken)
	r.LogJSON(event, map[string]any{"id": env.ID})
	return true
}

// isSelfTarget reports whether reply would be delivered back to this runner.
// A reply routed to a foreign team is never self, regardless of the agent name.
func (r *Runner) isSelfTarget(reply *bus.Envelope) bool {
	// Only a direct reply has a single addressee; identity is team+ws+agent.
	return reply.Delivery == bus.DeliveryDirect &&
		reply.ToTeam == r.selfTeam() && reply.ToWS == r.selfWS() && reply.To == r.selfAgent()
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

// skipIfExpired acks and skips an envelope whose expires_at has passed when SkipExpired is on.
func (r *Runner) skipIfExpired(item api.DeliveryItem, env *bus.Envelope) bool {
	if !r.cfg.SkipExpired || !env.IsExpired(time.Now()) {
		return false
	}
	r.LogJSON("skipped_expired", map[string]any{
		"envelope_id": env.ID, "kind": env.Kind, "expires_at": env.ExpiresAt,
		"trace_id": env.TraceID, "num_delivered": item.NumDelivered,
	})
	r.queueHubAck(item.AckToken)
	return true
}

func (r *Runner) executeItem(ctx context.Context, item api.DeliveryItem, env *bus.Envelope, maxDeliver int) {
	if err := r.waitRateLimit(ctx); err != nil {
		return
	}
	// The dispatch check is only a fast path: the concurrency and rate-limit waits above can
	// outlast expires_at. Recheck right before launch; a child that expires after it starts
	// is deliberately left to finish.
	if r.skipIfExpired(item, env) {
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

// nakForReply holds a reply_required input un-acked when its reply could not be published,
// so redelivery retries the reply. It gives up (returns false, input is acked as before) once
// the retry budget is spent or the failure is permanent, so a poison reply cannot loop.
func (r *Runner) nakForReply(item api.DeliveryItem, env *bus.Envelope, maxDeliver int) bool {
	limit := clampRetries(r.cfg.MaxRetries, maxDeliver)
	if item.NumDelivered == 0 || item.NumDelivered >= nonNegU64(limit) {
		return false
	}
	r.reportState(env, bus.StateError, "reply_required: reply publish failed; retrying "+env.ID)
	// Leave unacked so the hub redelivers and retries the reply.
	r.LogJSON("reply_required_nak", map[string]any{"envelope_id": env.ID, "num_delivered": item.NumDelivered, "max_retries": limit})
	return true
}

// finalizeSuccess settles an input whose child exited 0: reply, state, dedup, ack.
func (r *Runner) finalizeSuccess(item api.DeliveryItem, env *bus.Envelope, maxDeliver int, durationMs int64, replyFile string) {
	if r.holdForReply(item, env, maxDeliver, r.settleReply(env, replyFile)) {
		return
	}
	r.reportState(env, bus.StateDone, cmp.Or(env.Summary, "completed "+env.Kind))
	if r.dedup != nil {
		// MarkDone is in-memory/pending only; the background flusher owns disk writes.
		// The child and auto-reply already ran, so ACK must not wait on persistence.
		// A crash before the next flush may re-execute this ID (at-least-once).
		if err := r.dedup.MarkDone(env.ID); err != nil {
			r.LogJSON("dedup_write_error", map[string]any{"envelope_id": env.ID, "error": err.Error()})
		}
	}
	r.queueHubAck(item.AckToken)
	r.LogJSON("run_complete", map[string]any{
		"envelope_id": env.ID, "trace_id": env.TraceID, "num_delivered": item.NumDelivered,
		"exit_code": 0, "duration_ms": durationMs,
	})
}

func (r *Runner) finalizeItem(
	item api.DeliveryItem,
	env *bus.Envelope,
	maxDeliver int,
	exitCode int,
	timedOut bool,
	durationMs int64,
	runErr error,
	replyFile string,
) {
	if runErr == nil && exitCode == 0 {
		r.finalizeSuccess(item, env, maxDeliver, durationMs, replyFile)
		return
	}

	if !timedOut && exitCode == r.cfg.DeterministicExitCode {
		if r.failReply(item, env, maxDeliver, "deterministic failure", exitCode) {
			return
		}
		r.reportState(env, bus.StateError, "deterministic failure processing "+env.ID)
		r.queueHubAck(item.AckToken)
		r.LogJSON("deterministic_failure", map[string]any{
			"envelope_id": env.ID, "trace_id": env.TraceID, "num_delivered": item.NumDelivered,
			"exit_code": exitCode, "duration_ms": durationMs,
		})
		return
	}

	limit := clampRetries(r.cfg.MaxRetries, maxDeliver)
	if item.NumDelivered > 0 && item.NumDelivered < nonNegU64(limit) {
		r.reportState(env, bus.StateError, "transient failure; retrying "+env.ID)
		// Leave unacked so the hub redelivers on its ack wait.
		r.LogJSON("transient_failure_nak", map[string]any{
			"envelope_id": env.ID, "trace_id": env.TraceID, "num_delivered": item.NumDelivered,
			"max_retries": limit, "exit_code": exitCode, "timed_out": timedOut, "duration_ms": durationMs,
		})
		return
	}

	if r.failReply(item, env, maxDeliver, "max retries exceeded", exitCode) {
		return
	}
	r.reportState(env, bus.StateError, "max retries exceeded for "+env.ID)
	r.queueHubAck(item.AckToken)
	r.LogJSON("max_retries_exceeded", map[string]any{
		"envelope_id": env.ID, "trace_id": env.TraceID, "num_delivered": item.NumDelivered,
		"max_retries": limit, "exit_code": exitCode, "timed_out": timedOut, "duration_ms": durationMs,
	})
}
