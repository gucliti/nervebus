package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
	"github.com/gucliti/nervebus/internal/runner"
)

type stringSlice []string

func (s *stringSlice) String() string     { return strings.Join(*s, ",") }
func (s *stringSlice) Set(v string) error { *s = append(*s, v); return nil }

func printRawJSON(raw json.RawMessage) error {
	var buf bytes.Buffer
	if err := json.Indent(&buf, raw, "", "  "); err != nil {
		return err
	}
	buf.WriteByte('\n')
	_, err := os.Stdout.Write(buf.Bytes())
	return err
}

func printBridgeCall[T any](ctx context.Context, call func(context.Context) (T, error)) error {
	var raw json.RawMessage
	res, err := call(client.WithRawSink(ctx, &raw))
	if err != nil {
		return err
	}
	if len(raw) > 0 {
		return printRawJSON(raw)
	}
	return printJSON(res)
}

func cmdQuery(ctx context.Context, name string, args []string, fetch func(context.Context, *client.Client) (int, error)) error {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	opts := bindCommonFlags(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	cli, err := opts.newClient(10 * time.Second)
	if err != nil {
		return err
	}
	var raw json.RawMessage
	pv, err := fetch(client.WithRawSink(ctx, &raw), cli)
	if err != nil {
		return err
	}
	if warn := client.ProtocolMismatchWarning(pv); warn != "" {
		fmt.Fprintf(os.Stderr, "warning: %s\n", warn)
	}
	return printRawJSON(raw)
}

func cmdHealth(ctx context.Context, args []string) error {
	return cmdQuery(ctx, "health", args, func(ctx context.Context, cli *client.Client) (int, error) {
		res, err := cli.Health(ctx)
		return res.ProtocolVersion, err
	})
}

func cmdWhoAmI(ctx context.Context, args []string) error {
	return cmdQuery(ctx, "whoami", args, func(ctx context.Context, cli *client.Client) (int, error) {
		res, err := cli.WhoAmI(ctx)
		return res.ProtocolVersion, err
	})
}

func publishState(ctx context.Context, opts *commonOpts, traceID, state, eventType, summary string) error {
	cli, err := opts.newClient(15 * time.Second)
	if err != nil {
		return err
	}
	team, ws, agent, err := opts.resolveIdentity(ctx, cli)
	if err != nil {
		return err
	}
	env := &bus.Envelope{
		TraceID:   traceID,
		Team:      team,
		WS:        ws,
		From:      agent,
		Kind:      bus.KindEvent,
		EventType: eventType,
		State:     state,
		Summary:   summary,
	}
	return printBridgeCall(ctx, func(c context.Context) (client.PublishResponse, error) {
		return cli.PublishEvent(c, env)
	})
}

func cmdState(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("state", flag.ContinueOnError)
	opts := bindCommonFlags(fs)
	traceID := fs.String("trace", "", "Optional trace_id")
	if err := fs.Parse(args); err != nil {
		return err
	}
	pos := fs.Args()
	if len(pos) < 1 {
		return fmt.Errorf("usage: nervebus state [flags] <idle|working|blocked|done|error|offline> [summary]")
	}
	eventType := ""
	if pos[0] == bus.StateOffline {
		eventType = bus.EventTypeLeave
	}
	return publishState(ctx, opts, *traceID, pos[0], eventType, strings.Join(pos[1:], " "))
}

func cmdLeave(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("leave", flag.ContinueOnError)
	opts := bindCommonFlags(fs)
	traceID := fs.String("trace", "", "Optional trace_id")
	if err := fs.Parse(args); err != nil {
		return err
	}
	summary := strings.Join(fs.Args(), " ")
	if summary == "" {
		summary = "agent offline"
	}
	return publishState(ctx, opts, *traceID, bus.StateOffline, bus.EventTypeLeave, summary)
}

type sendFlags struct {
	toTeam       string
	to           string
	toWS         string
	kind         string
	artifactType string
	review       bool
	corrID       string
	traceID      string
	payloadJSON  string
	refs         stringSlice
	hop          int
	maxHops      int
	replyToTeam  string
	replyToWS    string
	replyToAgent string
	replyToCorr  string
	expiresAt    string
}

func buildSendEnvelope(team, ws, agent, summary string, f sendFlags) (*bus.Envelope, error) {
	kind := f.kind
	if kind == "" {
		if f.artifactType != "" || f.review || len(f.refs) > 0 {
			kind = bus.KindArtifact
		} else {
			kind = bus.KindRequest
		}
	}
	env := &bus.Envelope{
		TraceID:      f.traceID,
		CorrID:       f.corrID,
		Team:         team,
		ToTeam:       f.toTeam,
		WS:           ws,
		ToWS:         f.toWS,
		From:         agent,
		To:           f.to,
		Kind:         kind,
		ArtifactType: f.artifactType,
		Summary:      summary,
		Hop:          f.hop,
		MaxHops:      f.maxHops,
		ExpiresAt:    f.expiresAt,
	}
	if f.replyToTeam != "" || f.replyToWS != "" || f.replyToAgent != "" || f.replyToCorr != "" {
		env.ReplyTo = &bus.ReplyTo{
			Team:   f.replyToTeam,
			WS:     f.replyToWS,
			Agent:  f.replyToAgent,
			CorrID: f.replyToCorr,
		}
	}
	if f.review {
		env.State = bus.StatePendingReview
	}
	if f.payloadJSON != "" {
		if !json.Valid([]byte(f.payloadJSON)) {
			return nil, fmt.Errorf("invalid -payload JSON")
		}
		env.Payload = json.RawMessage(f.payloadJSON)
	}
	for _, uri := range f.refs {
		title := uri
		if idx := strings.LastIndex(uri, "/"); idx >= 0 && idx+1 < len(uri) {
			title = uri[idx+1:]
		}
		env.Refs = append(env.Refs, bus.Ref{URI: uri, Title: title})
	}
	return env, nil
}

func cmdSend(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("send", flag.ContinueOnError)
	opts := bindCommonFlags(fs)
	var f sendFlags
	fs.StringVar(&f.toTeam, "to-team", "", "Target team for cross-team inbox delivery")
	fs.StringVar(&f.to, "to", "", "Target agent for intra-team P2P message")
	fs.StringVar(&f.toWS, "to-ws", "", "Optional target workspace hint")
	fs.StringVar(&f.kind, "kind", "", "Envelope kind (request|artifact; auto-inferred if omitted)")
	fs.StringVar(&f.artifactType, "artifact-type", "", "Artifact sub-topic for kind=artifact")
	fs.BoolVar(&f.review, "review", false, "Hold cross-team artifact in L2 review gate (pending_review)")
	fs.StringVar(&f.corrID, "corr", "", "Optional correlation ID")
	fs.StringVar(&f.traceID, "trace", "", "Optional trace ID")
	fs.StringVar(&f.payloadJSON, "payload", "", "Optional inline JSON payload")
	fs.Var(&f.refs, "ref", "External artifact URI (repeatable)")
	fs.IntVar(&f.hop, "hop", 0, "Current hop count (0 for a new request)")
	fs.IntVar(&f.maxHops, "max-hops", 0, "Maximum relay hops (0 = default)")
	fs.StringVar(&f.replyToTeam, "reply-to-team", "", "Reply target team (black-box reply_to)")
	fs.StringVar(&f.replyToWS, "reply-to-ws", "", "Reply target workspace (reply_to.ws)")
	fs.StringVar(&f.replyToAgent, "reply-to-agent", "", "Reply target agent (reply_to.agent)")
	fs.StringVar(&f.replyToCorr, "reply-to-corr", "", "Reply correlation ID (reply_to.corr_id)")
	fs.StringVar(&f.expiresAt, "expires-at", "", "Optional RFC3339 expiry; client-evaluated (runner -skip-expired acks+skips expired)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	summary := strings.Join(fs.Args(), " ")
	cli, err := opts.newClient(15 * time.Second)
	if err != nil {
		return err
	}
	team, ws, agent, err := opts.resolveIdentity(ctx, cli)
	if err != nil {
		return err
	}
	env, err := buildSendEnvelope(team, ws, agent, summary, f)
	if err != nil {
		return err
	}
	return printBridgeCall(ctx, func(c context.Context) (client.PublishResponse, error) {
		return cli.PublishEvent(c, env)
	})
}

type replyFlags struct {
	toTeam      string
	to          string
	toWS        string
	corrID      string
	traceID     string
	payloadJSON string
	readStdin   bool
}

func loadReplyOrigin(f replyFlags, stdin io.Reader) (bus.Envelope, error) {
	orig := bus.Envelope{
		ID:      os.Getenv("MSGBUS_EVENT_ID"),
		TraceID: firstNonEmpty(f.traceID, os.Getenv("MSGBUS_TRACE_ID")),
		CorrID:  firstNonEmpty(f.corrID, os.Getenv("MSGBUS_CORR_ID")),
		Team:    firstNonEmpty(f.toTeam, os.Getenv("MSGBUS_FROM_TEAM")),
		WS:      firstNonEmpty(f.toWS, os.Getenv("MSGBUS_FROM_WS")),
		From:    firstNonEmpty(f.to, os.Getenv("MSGBUS_FROM")),
	}
	if !f.readStdin {
		return orig, nil
	}
	raw, err := io.ReadAll(io.LimitReader(stdin, 64*1024))
	if err != nil {
		return orig, err
	}
	var parsed bus.Envelope
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return orig, fmt.Errorf("parse -stdin envelope: %w", err)
	}
	orig.ID = firstNonEmpty(orig.ID, parsed.ID)
	orig.TraceID = firstNonEmpty(orig.TraceID, parsed.TraceID)
	orig.CorrID = firstNonEmpty(orig.CorrID, parsed.CorrID)
	orig.Team = firstNonEmpty(orig.Team, parsed.Team)
	orig.WS = firstNonEmpty(orig.WS, parsed.WS)
	orig.From = firstNonEmpty(orig.From, parsed.From)
	return orig, nil
}

func cmdReply(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("reply", flag.ContinueOnError)
	opts := bindCommonFlags(fs)
	var f replyFlags
	fs.StringVar(&f.toTeam, "to-team", "", "Target team (defaults to MSGBUS_FROM_TEAM or -stdin envelope)")
	fs.StringVar(&f.to, "to", "", "Target agent for intra-team reply (defaults to MSGBUS_FROM)")
	fs.StringVar(&f.toWS, "to-ws", "", "Target workspace hint (defaults to MSGBUS_FROM_WS)")
	fs.StringVar(&f.corrID, "corr", "", "Correlation ID (defaults to MSGBUS_CORR_ID or MSGBUS_EVENT_ID)")
	fs.StringVar(&f.traceID, "trace", "", "Trace ID (defaults to MSGBUS_TRACE_ID)")
	fs.StringVar(&f.payloadJSON, "payload", "", "Optional JSON payload")
	fs.BoolVar(&f.readStdin, "stdin", false, "Read original envelope JSON from stdin")
	if err := fs.Parse(args); err != nil {
		return err
	}
	orig, err := loadReplyOrigin(f, os.Stdin)
	if err != nil {
		return err
	}
	cli, err := opts.newClient(15 * time.Second)
	if err != nil {
		return err
	}
	team, ws, agent, err := opts.resolveIdentity(ctx, cli)
	if err != nil {
		return err
	}
	summary := strings.Join(fs.Args(), " ")
	env, ok := runner.BuildReplyEnvelope(team, ws, agent, &orig, []byte(summary))
	if !ok {
		return fmt.Errorf("reply summary is required")
	}
	if f.toTeam != "" {
		env.ToTeam, env.To = f.toTeam, ""
	} else if f.to != "" {
		env.To, env.ToTeam = f.to, ""
	}
	if f.payloadJSON != "" {
		if !json.Valid([]byte(f.payloadJSON)) {
			return fmt.Errorf("invalid -payload JSON")
		}
		env.Payload = json.RawMessage(f.payloadJSON)
	}
	return printBridgeCall(ctx, func(c context.Context) (client.PublishResponse, error) {
		return cli.PublishEvent(c, env)
	})
}

func resolveInboxQuery(ctx context.Context, cli *client.Client, opts *commonOpts, q client.InboxQuery) (client.InboxQuery, error) {
	if q.Team == "" {
		q.Team = opts.team
	}
	if q.WS == "" {
		q.WS = opts.ws
	}
	if q.Agent == "" {
		q.Agent = opts.agent
	}
	if q.Team != "" || (q.WS != "" && q.Agent != "") {
		return q, nil
	}
	info, err := cli.WhoAmI(ctx)
	if err != nil {
		return q, fmt.Errorf("specify -team or -ws/-agent (whoami failed: %w)", err)
	}
	if info.Team != "" {
		q.Team = info.Team
		return q, nil
	}
	if q.Agent != "" && info.DefaultWS != "" {
		q.WS = info.DefaultWS
		return q, nil
	}
	return q, fmt.Errorf("cannot determine inbox target; specify -team or -ws + -agent")
}

func cmdInbox(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("inbox", flag.ContinueOnError)
	opts := bindCommonFlags(fs)
	consumer := fs.String("consumer", "default", "Team inbox consumer name")
	maxMsgs := fs.Int("max", 10, "Maximum messages to fetch (1..50)")
	wait := fs.Duration("wait", 0, "Long-poll wait duration (max 30s)")
	autoAck := fs.Bool("auto-ack", false, "Automatically acknowledge returned messages")
	deliverNew := fs.Bool("deliver-new", false, "Start a brand-new consumer from new messages only (ignored for existing consumers)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cli, err := opts.newClient(*wait + 15*time.Second)
	if err != nil {
		return err
	}
	q, err := resolveInboxQuery(ctx, cli, opts, client.InboxQuery{
		Consumer: *consumer, Max: *maxMsgs, Wait: *wait, AutoAck: *autoAck, DeliverNew: *deliverNew,
	})
	if err != nil {
		return err
	}
	return printBridgeCall(ctx, func(c context.Context) (client.InboxResponse, error) {
		return cli.PullInbox(c, q)
	})
}

func matchWaitTarget(env *bus.Envelope, q client.InboxQuery) bool {
	if env.Kind == bus.KindEvent || env.State == bus.StatePendingReview {
		return false
	}
	if q.Team != "" {
		return env.ToTeam == q.Team && env.Team != q.Team
	}
	if q.WS != "" && q.Agent != "" {
		return env.To == q.Agent && env.DestWS() == q.WS
	}
	return true
}

func matchWaitEvent(raw json.RawMessage, q client.InboxQuery, wantCorr string) bool {
	return matchWaitEventSince(raw, q, wantCorr, time.Time{})
}

func matchWaitEventSince(raw json.RawMessage, q client.InboxQuery, wantCorr string, minTS time.Time) bool {
	var env bus.Envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return false
	}
	if !matchWaitTarget(&env, q) {
		return false
	}
	if wantCorr != "" && env.CorrID != wantCorr && (env.ReplyTo == nil || env.ReplyTo.CorrID != wantCorr) {
		return false
	}
	if !minTS.IsZero() && env.TS != "" {
		if ts, err := time.Parse(time.RFC3339Nano, env.TS); err == nil && ts.Before(minTS) {
			return false
		}
	}
	return true
}

func waitViaSSE(ctx context.Context, cli *client.Client, q client.InboxQuery, corr string, sinceSeq uint64) (client.InboxResponse, error) {
	return waitViaSSESince(ctx, cli, q, corr, sinceSeq, time.Time{})
}

func waitViaSSESince(ctx context.Context, cli *client.Client, q client.InboxQuery, corr string, sinceSeq uint64, minTS time.Time) (client.InboxResponse, error) {
	cursor := sinceSeq
	backoff := 250 * time.Millisecond
	for {
		var matched *client.InboxItem
		err := cli.StreamSSE(ctx, cursor, func(seq uint64, raw json.RawMessage) (bool, error) {
			if seq > cursor {
				cursor = seq
			}
			if !matchWaitEventSince(raw, q, corr, minTS) {
				return false, nil
			}
			matched = &client.InboxItem{Seq: seq, Envelope: raw}
			return true, nil
		})
		if matched != nil {
			return client.InboxResponse{Messages: []client.InboxItem{*matched}}, nil
		}
		if ctx.Err() != nil {
			return client.InboxResponse{}, ctx.Err()
		}
		if errors.Is(err, client.ErrAuthFailed) {
			return client.InboxResponse{}, err
		}
		if !runner.SleepCtx(ctx, backoff) {
			return client.InboxResponse{}, ctx.Err()
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

func currentLastSeq(ctx context.Context, cli *client.Client) (uint64, error) {
	health, err := cli.Health(ctx)
	if err != nil {
		return 0, fmt.Errorf("read /healthz last_seq: %w", err)
	}
	if health.LastSeq != nil {
		return *health.LastSeq, nil
	}
	return 0, nil
}

const defaultWaitLookback uint64 = 200

func cmdWait(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("wait", flag.ContinueOnError)
	opts := bindCommonFlags(fs)
	corr := fs.String("corr", "", "Optional corr_id (or reply_to.corr_id) to wait for")
	since := fs.Uint64("since", 0, "Optional starting sequence (overrides -since-ago; 0 = start from seq 0)")
	sinceAgo := fs.Duration("since-ago", 2*time.Minute, "When -corr is set and -since is omitted, check recent events within this window so fast replies are not missed (0 = future only)")
	hasSince := false
	timeout := fs.Duration("timeout", 0, "Overall wait timeout (0 = wait until Ctrl+C; exits non-zero on timeout)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "since" {
			hasSince = true
		}
	})
	if len(fs.Args()) > 0 {
		return fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	cli, err := opts.newClient(15 * time.Second)
	if err != nil {
		return err
	}
	q, err := resolveInboxQuery(ctx, cli, opts, client.InboxQuery{})
	if err != nil {
		return err
	}
	startSeq := *since
	var minTS time.Time
	if !hasSince {
		lastSeq, err := currentLastSeq(ctx, cli)
		if err != nil {
			return err
		}
		if *corr != "" && *sinceAgo > 0 {
			startSeq = lastSeq - min(lastSeq, defaultWaitLookback)
			minTS = time.Now().Add(-*sinceAgo)
		} else {
			startSeq = lastSeq
		}
	}
	if *timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *timeout)
		defer cancel()
	}
	res, err := waitViaSSESince(ctx, cli, q, *corr, startSeq, minTS)
	if err != nil {
		return err
	}
	return printJSON(res)
}

func cmdAck(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("ack", flag.ContinueOnError)
	opts := bindCommonFlags(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	pos := fs.Args()
	if len(pos) < 1 {
		return fmt.Errorf("usage: nervebus ack [flags] <ack_token> [ack|nak|in_progress]")
	}
	action := "ack"
	if len(pos) >= 2 {
		action = pos[1]
	}
	cli, err := opts.newClient(15 * time.Second)
	if err != nil {
		return err
	}
	return printBridgeCall(ctx, func(c context.Context) (client.InboxAckResponse, error) {
		return cli.Ack(c, pos[0], action)
	})
}

func parseRunFlags(args []string) (*commonOpts, runner.Config, error) {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	opts := bindCommonFlags(fs)
	cfg := runner.Config{
		MaxConcurrency:        runner.DefaultMaxConcurrency,
		MaxRetries:            runner.DefaultMaxRetries,
		DeterministicExitCode: runner.DefaultDeterministicExitCode,
		PollWait:              runner.DefaultPollWait,
		HTTPTimeout:           runner.DefaultHTTPTimeout,
		RunTimeout:            runner.DefaultRunTimeout,
		HeartbeatInterval:     runner.DefaultHeartbeatInterval,
		DedupFile:             "./runner-dedup.jsonl",
		DedupLimit:            runner.DefaultDedupLimit,
	}
	var wakeKinds, artTypes string
	fs.StringVar(&cfg.Consumer, "consumer", "", "Dedicated team consumer (optional; defaults to runner-<hostname>)")
	fs.StringVar(&wakeKinds, "wake-kinds", "artifact,request", "Comma-separated kinds to wake on (or 'all' for artifact,request,response)")
	fs.StringVar(&artTypes, "artifact-types", "", "Optional comma-separated artifact_type allowlist")
	fs.IntVar(&cfg.MaxConcurrency, "max-concurrency", cfg.MaxConcurrency, "Max concurrent child runs")
	fs.IntVar(&cfg.MaxRunsPerMinute, "max-runs-per-min", 0, "Optional max child runs per minute (0 = unlimited)")
	fs.IntVar(&cfg.MaxRetries, "max-retries", cfg.MaxRetries, "Max delivery attempts before ack+alert")
	fs.IntVar(&cfg.DeterministicExitCode, "deterministic-exit", cfg.DeterministicExitCode, "Child exit code treated as permanent failure")
	fs.DurationVar(&cfg.PollWait, "poll-wait", cfg.PollWait, "Long-poll wait duration per pull (max 30s)")
	fs.DurationVar(&cfg.HTTPTimeout, "http-timeout", cfg.HTTPTimeout, "HTTP client timeout (must exceed -poll-wait)")
	fs.DurationVar(&cfg.RunTimeout, "run-timeout", cfg.RunTimeout, "Per-invocation child command timeout")
	fs.DurationVar(&cfg.HeartbeatInterval, "heartbeat", cfg.HeartbeatInterval, "Interval for +WPI in_progress heartbeats")
	fs.StringVar(&cfg.DedupFile, "dedup-file", cfg.DedupFile, "Persistent completed-envelope dedup file")
	fs.IntVar(&cfg.DedupLimit, "dedup-limit", cfg.DedupLimit, "Max entries in dedup file")
	fs.BoolVar(&cfg.NoPassToken, "no-pass-token", false, "Do not pass MSGBUS_TOKEN to child commands")
	fs.BoolVar(&cfg.ReportState, "report-state", false, "Auto-report working/done/error state events around child runs")
	fs.BoolVar(&cfg.SkipExpired, "skip-expired", false, "Ack and skip envelopes whose expires_at (RFC3339) has passed")
	fs.DurationVar(&cfg.PresenceInterval, "presence-interval", runner.DefaultPresenceInterval, "Idle presence heartbeat interval (below 180s Board TTL)")
	fs.BoolVar(&cfg.DisablePresence, "no-presence", false, "Disable runner online idle heartbeat and graceful offline events")
	if err := fs.Parse(args); err != nil {
		return nil, cfg, err
	}
	cfg.Command = fs.Args()
	cfg.WakeKinds = runner.ExpandWakeKinds(wakeKinds)
	cfg.ArtifactTypes = runner.ParseCSVTokens(artTypes)
	return opts, cfg, nil
}

func cmdRun(ctx context.Context, args []string) error {
	opts, cfg, err := parseRunFlags(args)
	if err != nil {
		return err
	}
	cli, err := opts.newClient(10 * time.Second)
	if err != nil {
		return err
	}
	cfg.BridgeURL = cli.BaseURL()
	staticTok, tokenFile := client.ResolveTokenSource(opts.fs, opts.token, opts.tokenFile)
	cfg.Token, cfg.TokenFile = staticTok, tokenFile
	cfg.Team, cfg.WS, cfg.Agent = opts.team, opts.ws, opts.agent

	resolveCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	info, autoConsumer, err := runner.ResolveIdentity(resolveCtx, cli, &cfg)
	cancel()
	if err != nil {
		return err
	}
	dedup, err := runner.OpenDedupStore(cfg.DedupFile, cfg.DedupLimit)
	if err != nil {
		return err
	}
	r, err := runner.New(cfg, dedup, os.Stderr)
	if err != nil {
		return err
	}
	r.LogJSON("runner_start", map[string]any{
		"bridge": cfg.BridgeURL, "team": cfg.Team, "consumer": cfg.Consumer,
		"consumer_auto": autoConsumer, "ws": cfg.WS, "default_ws": cfg.DefaultWS,
		"agent": cfg.Agent, "role": info.Role, "max_concurrency": cfg.MaxConcurrency,
		"pass_token": !cfg.NoPassToken, "report_state": cfg.ReportState,
	})
	if err := r.Run(ctx); err != nil {
		return err
	}
	r.LogJSON("runner_stop", map[string]any{})
	return nil
}
