package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
)

// Runner pulls messages from bus-bridge, applies concurrency/rate/filter guards,
// invokes the configured Pi Agent command, and manages ack/nak/+WPI lifecycles.
type Runner struct {
	cfg    Config
	client *BridgeClient
	dedup  *DedupStore
	logOut io.Writer
	logMu  sync.Mutex

	slotMu    sync.Mutex
	inFlight  int
	slotFreed chan struct{}

	rateMu     sync.Mutex
	nextRunAt  time.Time
	minRunStep time.Duration

	wg sync.WaitGroup
}

func NewRunner(cfg Config, dedup *DedupStore, logOut io.Writer) (*Runner, error) {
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
	return &Runner{
		cfg:        cfg,
		client:     NewBridgeClient(cfg.BridgeURL, cfg.Token, cfg.HTTPTimeout),
		dedup:      dedup,
		logOut:     logOut,
		slotFreed:  make(chan struct{}, 1),
		minRunStep: step,
	}, nil
}

func (r *Runner) logJSON(event string, fields map[string]any) {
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
		avail := r.cfg.MaxConcurrency - r.inFlight
		r.slotMu.Unlock()
		if avail > 0 {
			return avail
		}
		select {
		case <-ctx.Done():
			return 0
		case <-r.slotFreed:
		}
	}
}

func (r *Runner) acquireSlot() {
	r.slotMu.Lock()
	r.inFlight++
	r.slotMu.Unlock()
}

func (r *Runner) releaseSlot() {
	r.slotMu.Lock()
	r.inFlight--
	r.slotMu.Unlock()
	select {
	case r.slotFreed <- struct{}{}:
	default:
	}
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

// Run loops until ctx is cancelled, then waits for active child runs to settle.
func (r *Runner) Run(ctx context.Context) error {
	defer r.wg.Wait()

	backoff := time.Second
	for {
		avail := r.waitAvailableSlots(ctx)
		if avail == 0 {
			return nil
		}

		res, err := r.client.Pull(ctx, &r.cfg, avail)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			r.logJSON("pull_error", map[string]any{"error": err.Error(), "backoff": backoff.String()})
			if !sleepCtx(ctx, backoff) {
				return nil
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

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (r *Runner) dispatchItem(ctx context.Context, item InboxItem, maxDeliver int) {
	var env bus.Envelope
	if err := json.Unmarshal(item.Envelope, &env); err != nil {
		r.logJSON("invalid_envelope_ack", map[string]any{"seq": item.Seq, "error": err.Error()})
		r.ackWithTimeout(item.AckToken, "ack", env.ID, item.NumDelivered)
		return
	}

	if r.dedup != nil && r.dedup.Has(env.ID) {
		r.logJSON("dedup_hit", map[string]any{
			"envelope_id": env.ID, "trace_id": env.TraceID, "num_delivered": item.NumDelivered,
		})
		r.ackWithTimeout(item.AckToken, "ack", env.ID, item.NumDelivered)
		return
	}

	if !r.cfg.MatchesFilter(&env) {
		r.logJSON("skipped_filter", map[string]any{
			"envelope_id": env.ID, "kind": env.Kind, "artifact_type": env.ArtifactType,
			"trace_id": env.TraceID, "num_delivered": item.NumDelivered,
		})
		r.ackWithTimeout(item.AckToken, "ack", env.ID, item.NumDelivered)
		return
	}

	r.acquireSlot()
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer r.releaseSlot()
		r.executeItem(ctx, item, &env, maxDeliver)
	}()
}

func (r *Runner) startHeartbeat(ctx context.Context, ackToken, envID string, numDelivered uint64) func() {
	hbCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(r.cfg.HeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				reqCtx, reqCancel := context.WithTimeout(hbCtx, 5*time.Second)
				err := r.client.Ack(reqCtx, ackToken, "in_progress")
				reqCancel()
				if err != nil && hbCtx.Err() == nil {
					r.logJSON("heartbeat_error", map[string]any{
						"envelope_id": envID, "num_delivered": numDelivered, "error": err.Error(),
					})
				}
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

func (r *Runner) runChildCommand(ctx context.Context, envRaw []byte, env *bus.Envelope) (exitCode int, timedOut bool, runErr error) {
	cmd := exec.CommandContext(ctx, r.cfg.Command[0], r.cfg.Command[1:]...)
	// Pass pure envelope JSON only over stdin — never expose ack_token to child processes.
	cmd.Stdin = bytes.NewReader(envRaw)
	cmd.Env = append(os.Environ(),
		"MSGBUS_EVENT_ID="+env.ID,
		"MSGBUS_TRACE_ID="+env.TraceID,
		"MSGBUS_CORR_ID="+env.CorrID,
		"MSGBUS_KIND="+env.Kind,
		"MSGBUS_FROM="+env.From,
		"MSGBUS_TEAM="+env.Team,
	)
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
		return defaultMaxRetries
	}
	return limit
}

func (r *Runner) executeItem(ctx context.Context, item InboxItem, env *bus.Envelope, maxDeliver int) {
	if err := r.waitRateLimit(ctx); err != nil {
		return
	}

	start := time.Now()
	r.logJSON("run_start", map[string]any{
		"envelope_id": env.ID, "trace_id": env.TraceID, "kind": env.Kind, "num_delivered": item.NumDelivered,
	})

	runCtx, cancel := context.WithTimeout(ctx, r.cfg.RunTimeout)
	defer cancel()

	stopHB := r.startHeartbeat(runCtx, item.AckToken, env.ID, item.NumDelivered)
	exitCode, timedOut, runErr := r.runChildCommand(runCtx, item.Envelope, env)
	stopHB()

	// If the runner itself is shutting down while the child failed/aborted,
	// skip finalizing so JetStream redelivers after AckWait.
	if ctx.Err() != nil && runErr != nil && !timedOut {
		return
	}

	durationMs := time.Since(start).Milliseconds()
	r.finalizeItem(item, env, maxDeliver, exitCode, timedOut, durationMs, runErr)
}

func (r *Runner) finalizeItem(
	item InboxItem,
	env *bus.Envelope,
	maxDeliver int,
	exitCode int,
	timedOut bool,
	durationMs int64,
	runErr error,
) {
	if runErr == nil && exitCode == 0 {
		if r.dedup != nil {
			if err := r.dedup.MarkDone(env.ID); err != nil {
				r.logJSON("dedup_write_error", map[string]any{"envelope_id": env.ID, "error": err.Error()})
			}
		}
		r.ackWithTimeout(item.AckToken, "ack", env.ID, item.NumDelivered)
		r.logJSON("run_complete", map[string]any{
			"envelope_id": env.ID, "trace_id": env.TraceID, "num_delivered": item.NumDelivered,
			"exit_code": 0, "duration_ms": durationMs,
		})
		return
	}

	if !timedOut && exitCode == r.cfg.DeterministicExitCode {
		r.ackWithTimeout(item.AckToken, "ack", env.ID, item.NumDelivered)
		r.logJSON("deterministic_failure", map[string]any{
			"envelope_id": env.ID, "trace_id": env.TraceID, "num_delivered": item.NumDelivered,
			"exit_code": exitCode, "duration_ms": durationMs,
		})
		return
	}

	limit := clampRetries(r.cfg.MaxRetries, maxDeliver)
	if item.NumDelivered > 0 && int(item.NumDelivered) < limit {
		r.ackWithTimeout(item.AckToken, "nak", env.ID, item.NumDelivered)
		r.logJSON("transient_failure_nak", map[string]any{
			"envelope_id": env.ID, "trace_id": env.TraceID, "num_delivered": item.NumDelivered,
			"max_retries": limit, "exit_code": exitCode, "timed_out": timedOut, "duration_ms": durationMs,
		})
		return
	}

	r.ackWithTimeout(item.AckToken, "ack", env.ID, item.NumDelivered)
	r.logJSON("max_retries_exceeded", map[string]any{
		"envelope_id": env.ID, "trace_id": env.TraceID, "num_delivered": item.NumDelivered,
		"max_retries": limit, "exit_code": exitCode, "timed_out": timedOut, "duration_ms": durationMs,
	})
}

func (r *Runner) ackWithTimeout(ackToken, action, envID string, numDelivered uint64) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.client.Ack(ctx, ackToken, action); err != nil {
		r.logJSON("ack_error", map[string]any{
			"envelope_id": envID, "action": action, "num_delivered": numDelivered, "error": err.Error(),
		})
	}
}
