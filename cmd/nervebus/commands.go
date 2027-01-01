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
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gucliti/nervebus/internal/api"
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
	_, err := os.Stdout.Write(unescapeHTMLJSON(buf.Bytes()))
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

func cmdQuery(ctx context.Context, name string, args []string, bind func(*flag.FlagSet) *commonOpts, fetch func(context.Context, *client.Client) (int, error)) error {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	opts := bind(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments: %v", fs.Args())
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
	if warn := protocolWarning(pv); warn != "" {
		fmt.Fprintf(os.Stderr, "warning: %s\n", warn)
	}
	return printRawJSON(raw)
}

// noProtocolVersion is what a fetch returns when its endpoint carries no protocol_version at
// all, so the mismatch check is skipped. A plain 0 means "omitted, assume v1" and is still checked.
const noProtocolVersion = -1

func protocolWarning(pv int) string {
	if pv == noProtocolVersion {
		return ""
	}
	return client.ProtocolMismatchWarning(pv)
}

func cmdHealth(ctx context.Context, args []string) error {
	return cmdQuery(ctx, "health", args, bindHealthFlags, func(ctx context.Context, cli *client.Client) (int, error) {
		res, err := cli.Health(ctx)
		return res.ProtocolVersion, err
	})
}

// cmdDelivery prints the bridge's delivery receipt for one event id. It is a single read-only
// GET: it reads no local file and never joins, acks or opens a stream.
func cmdDelivery(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("delivery", flag.ContinueOnError)
	opts := bindQueryFlags(fs)
	setUsageHeader(fs, "delivery")
	return runByID(ctx, fs, opts, args, "usage: nervebus delivery [flags] <event-id>", 10*time.Second,
		func(ctx context.Context, cli *client.Client, id string) error {
			_, err := cli.Delivery(ctx, id)
			return err
		})
}

// runByID parses fs, requires exactly one positional id, runs call with a raw sink on ctx and
// prints the bridge's JSON response unchanged so future fields survive.
func runByID(ctx context.Context, fs *flag.FlagSet, opts *commonOpts, args []string, usage string, timeout time.Duration,
	call func(ctx context.Context, cli *client.Client, id string) error) error {
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return errors.New(usage)
	}
	cli, err := opts.newClient(timeout)
	if err != nil {
		return err
	}
	var raw json.RawMessage
	if err := call(client.WithRawSink(ctx, &raw), cli, fs.Arg(0)); err != nil {
		return err
	}
	return printRawJSON(raw)
}

func cmdWhoAmI(ctx context.Context, args []string) error {
	return cmdQuery(ctx, "whoami", args, bindQueryFlags, func(ctx context.Context, cli *client.Client) (int, error) {
		res, err := cli.WhoAmI(ctx)
		return res.ProtocolVersion, err
	})
}

func cmdPresence(ctx context.Context, args []string) error {
	return cmdQuery(ctx, "presence", args, bindQueryFlags, fetchPresence)
}

// fetchPresence reports no protocol version: the presence snapshot does not carry one.
func fetchPresence(ctx context.Context, cli *client.Client) (int, error) {
	_, err := cli.Presence(ctx)
	return noProtocolVersion, err
}

// publishState sends one presence/state event; gen is the presence lease generation (0 = gen0).
func publishState(ctx context.Context, opts *commonOpts, traceID, state, eventType, summary string, gen uint64) error {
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

		PresenceGen: gen,
	}
	return printBridgeCall(ctx, func(c context.Context) (client.PublishResponse, error) {
		return cli.PublishEvent(c, env)
	})
}

func parseStateFlags(name string, args []string) (*commonOpts, string, []string, error) {
	opts, traceID, _, pos, err := parseStateFlagsGen(name, args, false)
	return opts, traceID, pos, err
}

// parseStateFlagsGen is parseStateFlags plus an optional -gen flag (heartbeat only).
func parseStateFlagsGen(name string, args []string, withGen bool) (*commonOpts, string, uint64, []string, error) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	opts := bindCommonFlags(fs)
	setUsageHeader(fs, name)
	traceID := fs.String("trace", "", "Optional trace_id")
	var gen *uint64
	if withGen {
		gen = fs.Uint64("gen", 0, "Presence lease generation: the seq returned by nervebus rejoin (0 = gen0 lease)")
	}
	if err := fs.Parse(args); err != nil {
		return nil, "", 0, nil, err
	}
	var g uint64
	if gen != nil {
		g = *gen
	}
	return opts, *traceID, g, fs.Args(), nil
}

func cmdState(ctx context.Context, args []string) error {
	opts, traceID, pos, err := parseStateFlags("state", args)
	if err != nil {
		return err
	}
	if len(pos) < 1 {
		return fmt.Errorf("usage: nervebus state [flags] <idle|working|blocked|done|error|offline> [summary]")
	}
	eventType := ""
	if pos[0] == bus.StateOffline {
		eventType = bus.EventTypeLeave
	}
	return publishState(ctx, opts, traceID, pos[0], eventType, strings.Join(pos[1:], " "), 0)
}

func cmdLeave(ctx context.Context, args []string) error {
	opts, traceID, pos, err := parseStateFlags("leave", args)
	if err != nil {
		return err
	}
	summary := strings.Join(pos, " ")
	if summary == "" {
		summary = "agent offline"
	}
	return publishState(ctx, opts, traceID, bus.StateOffline, bus.EventTypeLeave, summary, 0)
}

type watchEnvelopeMeta struct {
	Team   string `json:"team"`
	ToTeam string `json:"to_team"`
	Kind   string `json:"kind"`
}

func writeStdout(b []byte) error {
	_, err := os.Stdout.Write(b)
	return err
}

func parseWatchKinds(raw string) ([]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var out []string
	for _, k := range strings.Split(raw, ",") {
		k = strings.TrimSpace(k)
		if k == "" {
			continue
		}
		switch k {
		case bus.KindRequest, bus.KindResponse, bus.KindEvent, bus.KindArtifact:
			out = append(out, k)
		default:
			return nil, fmt.Errorf("invalid -kinds entry %q (expected request,response,event,artifact)", k)
		}
	}
	return out, nil
}

// watch -once exits after the replay: watchOnceFirstIdle waits for a first frame, then
// watchOnceIdle of quiet after each frame ends the snapshot.
const (
	watchOnceFirstIdle = 300 * time.Millisecond
	watchOnceIdle      = 150 * time.Millisecond
)

// watchOnceContext returns a context that ends when the idle timer fires, the timer (reset it
// on every frame) and a stop function.
func watchOnceContext(ctx context.Context) (context.Context, *time.Timer, func()) {
	ctx, cancel := context.WithCancel(ctx)
	idle := time.AfterFunc(watchOnceFirstIdle, cancel)
	return ctx, idle, func() { idle.Stop(); cancel() }
}

func cmdWatch(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("watch", flag.ContinueOnError)
	opts := &commonOpts{fs: fs, url: envOrDefault("MSGBUS_URL", defaultBridgeURL)}
	fs.StringVar(&opts.url, "url", opts.url, "bus-bridge URL (default 8081 local dev; use 8080 for Docker Compose)")
	fs.StringVar(&opts.token, "token", "", "Bearer token (overrides -token-file and MSGBUS_TOKEN)")
	fs.StringVar(&opts.tokenFile, "token-file", "", "Optional file containing Bearer token (reloaded on 401)")
	bindEnvFileFlag(fs)
	team := fs.String("team", "", "Only emit events whose team or to_team matches this name")
	since := fs.Uint64("since", 0, "Start after this stream sequence (omit to use -last-n or the server default); above the stream's last seq it emits a reset frame and replays from the first visible event (wait clamps instead)")
	lastN := fs.Uint64("last-n", 0, "Replay the last N stream events (0 = server default); N counts raw events before the token's scope filter, so fewer lines (even none) may print")
	kinds := fs.String("kinds", "", "Comma-separated envelope kinds to include (request,response,event,artifact)")
	timeout := fs.Duration("timeout", 0, "Exit 0 after this duration (0 = run until Ctrl+C)")
	once := fs.Bool("once", false, "Snapshot: print the replay selected by -last-n or -since, then exit 0 once the stream is quiet (150ms after the last frame, 300ms if none arrive) instead of tailing live")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if len(fs.Args()) > 0 {
		return fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	hasSince, hasLastN := false, false
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "since":
			hasSince = true
		case "last-n":
			hasLastN = true
		}
	})
	if hasSince && hasLastN {
		return fmt.Errorf("use either -since or -last-n, not both")
	}
	wantKinds, err := parseWatchKinds(*kinds)
	if err != nil {
		return err
	}
	cli, err := opts.newClient(15 * time.Second)
	if err != nil {
		return err
	}
	cursor := client.StreamCursor{LastN: *lastN}
	if hasSince {
		v := *since
		cursor.SinceSeq = &v
	}
	if *timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *timeout)
		defer cancel()
	}
	var idle *time.Timer
	if *once {
		var stop func()
		ctx, idle, stop = watchOnceContext(ctx)
		defer stop()
	}
	err = newStreamFollower(cli, cursor).run(ctx, func(f client.StreamFrame, reset *api.StreamResetEvent) (bool, error) {
		if idle != nil {
			idle.Reset(watchOnceIdle)
		}
		return false, emitWatchFrame(f, reset, *team, wantKinds)
	})
	if ctx.Err() != nil {
		return nil
	}
	return err
}

// emitWatchFrame writes one frame to stdout; failures are permanent.
func emitWatchFrame(f client.StreamFrame, reset *api.StreamResetEvent, team string, wantKinds []string) error {
	switch f.Event {
	case "reset":
		raw, err := json.Marshal(struct {
			Event string `json:"event"`
			api.StreamResetEvent
		}{Event: "reset", StreamResetEvent: *reset})
		if err != nil {
			return permanentStream(err)
		}
		return writeCompactLine(raw)
	case "msg":
		var meta watchEnvelopeMeta
		if err := json.Unmarshal(f.Data, &meta); err != nil {
			return permanentStream(fmt.Errorf("decode event frame: %w", err))
		}
		if team != "" && meta.Team != team && meta.ToTeam != team {
			return nil
		}
		if len(wantKinds) > 0 && !slices.Contains(wantKinds, meta.Kind) {
			return nil
		}
		raw, err := json.Marshal(struct {
			Seq      uint64          `json:"seq"`
			Envelope json.RawMessage `json:"envelope"`
		}{Seq: f.Seq, Envelope: f.Data})
		if err != nil {
			return permanentStream(err)
		}
		return writeCompactLine(raw)
	}
	return nil
}

func writeCompactLine(raw []byte) error {
	var buf bytes.Buffer
	if err := json.Compact(&buf, raw); err != nil {
		return permanentStream(fmt.Errorf("compact event frame: %w", err))
	}
	buf.WriteByte('\n')
	return permanentStream(writeStdout(unescapeHTMLJSON(buf.Bytes())))
}

// idleWorkingArgs parses `[idle|working] [summary...]` for heartbeat and rejoin.
func idleWorkingArgs(cmd string, pos []string, defaultSummary string) (state, summary string, err error) {
	state, summary = bus.StateIdle, defaultSummary
	if len(pos) > 0 {
		state = pos[0]
		if len(pos) > 1 {
			summary = strings.Join(pos[1:], " ")
		} else if cmd == "heartbeat" {
			summary = state + " heartbeat"
		}
	}
	if state != bus.StateIdle && state != bus.StateWorking {
		return "", "", fmt.Errorf("invalid %s state %q (expected idle|working)", cmd, state)
	}
	return state, summary, nil
}

// publishIdleWorking is the shared body of heartbeat and rejoin: `[idle|working] [summary...]`.
// Only heartbeat takes -gen.
func publishIdleWorking(ctx context.Context, name, eventType, defaultSummary string, args []string) error {
	opts, traceID, gen, pos, err := parseStateFlagsGen(name, args, name == "heartbeat")
	if err != nil {
		return err
	}
	state, summary, err := idleWorkingArgs(name, pos, defaultSummary)
	if err != nil {
		return err
	}
	return publishState(ctx, opts, traceID, state, eventType, summary, gen)
}

func cmdHeartbeat(ctx context.Context, args []string) error {
	return publishIdleWorking(ctx, "heartbeat", bus.EventTypeHeartbeat, "agent heartbeat", args)
}

// cmdRejoin reopens the presence lease after a leave. The bridge answers with a seq that is also
// the new lease generation; pass it as `heartbeat -gen` / `wait -presence-gen`.
func cmdRejoin(ctx context.Context, args []string) error {
	return publishIdleWorking(ctx, "rejoin", bus.EventTypeRejoin, "agent rejoined", args)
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
	parentID     string
	payloadJSON  string
	refs         stringSlice
	hop          int
	maxHops      int
	replyToTeam  string
	replyToWS    string
	replyToAgent string
	replyToCorr  string
	replyToMode  string
	delivery     string
	expiresAt    string
	noReply      bool
	replyReq     bool
}

// sendReplyTo builds reply_to from the -reply-to-* flags; -reply-to-mode is required with any.
func sendReplyTo(f sendFlags) (*bus.ReplyTo, error) {
	if f.replyToTeam == "" && f.replyToWS == "" && f.replyToAgent == "" && f.replyToCorr == "" && f.replyToMode == "" {
		return nil, nil
	}
	if f.replyToMode == "" {
		return nil, fmt.Errorf("-reply-to-mode is required with any -reply-to-* flag (queue|direct)")
	}
	return &bus.ReplyTo{Team: f.replyToTeam, WS: f.replyToWS, Agent: f.replyToAgent, CorrID: f.replyToCorr, Mode: f.replyToMode}, nil
}

func buildSendEnvelope(team, ws, agent, summary string, f sendFlags) (*bus.Envelope, error) {
	kind := f.kind
	if kind == "" {
		if f.artifactType != "" || f.review {
			kind = bus.KindArtifact
		} else {
			kind = bus.KindRequest
		}
	}
	env := &bus.Envelope{
		TraceID:       f.traceID,
		CorrID:        f.corrID,
		ParentID:      f.parentID,
		Team:          team,
		ToTeam:        f.toTeam,
		WS:            ws,
		ToWS:          f.toWS,
		From:          agent,
		To:            f.to,
		Kind:          kind,
		Delivery:      f.delivery,
		ArtifactType:  f.artifactType,
		Summary:       summary,
		Hop:           f.hop,
		MaxHops:       f.maxHops,
		ExpiresAt:     f.expiresAt,
		NoReply:       f.noReply,
		ReplyRequired: f.replyReq,
	}
	if f.delivery == "" {
		return nil, fmt.Errorf("-delivery is required (queue|broadcast|direct)")
	}
	rt, err := sendReplyTo(f)
	if err != nil {
		return nil, err
	}
	env.ReplyTo = rt
	if f.review {
		env.State = bus.StatePendingReview
	}
	if f.payloadJSON != "" {
		if err := bus.ValidatePayload(json.RawMessage(f.payloadJSON)); err != nil {
			return nil, fmt.Errorf("invalid -payload JSON: %w", err)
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
	return cmdSendFrom(ctx, args, os.Stdin)
}

func cmdSendFrom(ctx context.Context, args []string, stdin io.Reader) error {
	fs := flag.NewFlagSet("send", flag.ContinueOnError)
	opts := bindCommonFlags(fs)
	setUsageHeader(fs, "send")
	var f sendFlags
	var summaryFile string
	fs.StringVar(&summaryFile, "summary-file", "", "Read the summary from this UTF-8 file (max 64 KiB, one trailing newline dropped; - reads stdin) instead of a positional summary")
	fs.StringVar(&f.delivery, "delivery", "", "Required: queue (team work queue) | broadcast (every agent of -to-team) | direct (-to-team + -to-ws + -to)")
	fs.StringVar(&f.toTeam, "to-team", "", "Target team (required; your own team for intra-team messages)")
	fs.StringVar(&f.to, "to", "", "Target agent (delivery=direct only)")
	fs.StringVar(&f.toWS, "to-ws", "", "Target workspace (delivery=direct only)")
	fs.StringVar(&f.kind, "kind", "", "Envelope kind (request|artifact; artifact is inferred from -artifact-type or -review, else request)")
	fs.StringVar(&f.artifactType, "artifact-type", "", "Artifact sub-topic for kind=artifact")
	fs.BoolVar(&f.review, "review", false, "Hold cross-team artifact in L2 review gate (pending_review)")
	fs.StringVar(&f.corrID, "corr", "", "Optional correlation ID")
	fs.StringVar(&f.traceID, "trace", "", "Optional trace ID")
	fs.StringVar(&f.parentID, "parent-id", "", "Optional triggering event ID for an explicit relay (a runner child with no -trace/-corr uses MSGBUS_EVENT_ID; a matching trace/corr never implies one)")
	fs.StringVar(&f.payloadJSON, "payload", "", "Optional inline JSON payload")
	fs.Var(&f.refs, "ref", "External artifact URI (repeatable)")
	fs.IntVar(&f.hop, "hop", 0, "Current hop count (0 for a new request)")
	fs.IntVar(&f.maxHops, "max-hops", 0, "Maximum relay hops (0 = default)")
	fs.StringVar(&f.replyToTeam, "reply-to-team", "", "Reply target team (black-box reply_to)")
	fs.StringVar(&f.replyToWS, "reply-to-ws", "", "Reply target workspace (reply_to.ws)")
	fs.StringVar(&f.replyToAgent, "reply-to-agent", "", "Reply target agent (reply_to.agent)")
	fs.StringVar(&f.replyToCorr, "reply-to-corr", "", "Reply correlation ID (reply_to.corr_id)")
	fs.StringVar(&f.replyToMode, "reply-to-mode", "", "Reply delivery (queue|direct); required with any -reply-to-* flag")
	fs.StringVar(&f.expiresAt, "expires-at", "", "Optional RFC3339 expiry; client-evaluated (runner -skip-expired acks+skips expired)")
	fs.BoolVar(&f.noReply, "no-reply", false, "Mark the message as needing no reply: receivers omit the reply instruction and reject nervebus_reply to it")
	fs.BoolVar(&f.replyReq, "reply-required", false, "Ask the receiving runner to answer (a terminal response is sent if the child writes none); excludes -no-reply")
	if err := fs.Parse(args); err != nil {
		return err
	}
	hasHop, hasMaxHops := false, false
	fs.Visit(func(fl *flag.Flag) {
		switch fl.Name {
		case "hop":
			hasHop = true
		case "max-hops":
			hasMaxHops = true
		}
	})
	applySendRelayEnv(&f, hasHop, hasMaxHops)
	summary, err := summaryFromArgs(fs.Args(), summaryFile, stdin, false)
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
	env, err := buildSendEnvelope(team, ws, agent, summary, f)
	if err != nil {
		return err
	}
	return printPublished(ctx, cli, env)
}

type replyFlags struct {
	delivery    string
	toTeam      string
	to          string
	toWS        string
	corrID      string
	traceID     string
	payloadJSON string
	readStdin   bool
	inFile      string
	eventID     string
}

func parseEnvNonNegInt(key string) (int, bool) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return 0, false
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < 0 {
		return 0, false
	}
	return v, true
}

func applySendRelayEnv(f *sendFlags, hasHop, hasMaxHops bool) {
	if f.parentID != "" {
		return
	}
	envParent := strings.TrimSpace(os.Getenv("MSGBUS_EVENT_ID"))
	if envParent == "" {
		return
	}
	// A matching -trace/-corr never implies a relay; only a runner child with no explicit
	// thread is a real relay of the message it is handling.
	if f.traceID != "" || f.corrID != "" {
		return
	}
	f.traceID = strings.TrimSpace(os.Getenv("MSGBUS_TRACE_ID"))
	f.corrID = strings.TrimSpace(os.Getenv("MSGBUS_CORR_ID"))
	f.parentID = envParent
	if !hasHop {
		if envHop, ok := parseEnvNonNegInt("MSGBUS_HOP"); ok {
			f.hop = envHop + 1
		}
	}
	if envMax, ok := parseEnvNonNegInt("MSGBUS_MAX_HOPS"); ok && envMax > 0 {
		if !hasMaxHops || f.maxHops <= 0 || f.maxHops > envMax {
			f.maxHops = envMax
		}
	}
}

// maxReplyStdinBytes bounds reply -stdin input. It leaves room for a maximum-size (64 KiB)
// envelope inside pretty-printed wait output plus diagnostic lines.
const maxReplyStdinBytes = 128 * 1024

// replyDiagPrefixes mark the stderr diagnostics the CLI prints (for example a wait cursor reset
// warning) that a host merging stderr into stdout puts around the JSON in a captured file.
var replyDiagPrefixes = [][]byte{[]byte("warning: "), []byte("hint: "), []byte("notice: ")}

// stripReplyDiagnostics removes leading and trailing blank and diagnostic lines (LF or CRLF).
// Lines between the first and last JSON line are never touched.
func stripReplyDiagnostics(raw []byte) []byte {
	noise := func(line []byte) bool {
		line = bytes.TrimRight(line, "\r")
		if len(bytes.TrimSpace(line)) == 0 {
			return true
		}
		for _, p := range replyDiagPrefixes {
			if bytes.HasPrefix(line, p) {
				return true
			}
		}
		return false
	}
	lines := bytes.Split(raw, []byte("\n"))
	start, end := 0, len(lines)
	for start < end && noise(lines[start]) {
		start++
	}
	for end > start && noise(lines[end-1]) {
		end--
	}
	return bytes.Join(lines[start:end], []byte("\n"))
}

// parseReplyStdin reads exactly one envelope from reply -stdin input: either a bare envelope
// or `nervebus wait` output holding a single message. Anything else fails closed.
func parseReplyStdin(raw []byte) (bus.Envelope, error) { return parseReplyStdinFor(raw, "") }

// parseReplyStdinFor is parseReplyStdin with an optional -event-id: the wait output may then
// hold several messages and exactly one of them must carry that envelope id, and a bare
// envelope must carry it too. Without a wanted id the input must be a single message.
func parseReplyStdinFor(raw []byte, wantID string) (bus.Envelope, error) {
	var env bus.Envelope
	body := stripReplyDiagnostics(raw)
	if len(bytes.TrimSpace(body)) == 0 {
		return env, errors.New("no JSON found (input is empty or only warning:/hint:/notice: lines)")
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	var doc json.RawMessage
	if err := dec.Decode(&doc); err != nil {
		return env, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return env, errors.New("unexpected data after the first JSON document; pass exactly one envelope")
	}
	obj, err := replyJSONObject(doc)
	if err != nil {
		return env, err
	}
	if _, isWait := obj["messages"]; isWait {
		var res waitResult
		if err := json.Unmarshal(doc, &res); err != nil {
			return env, err
		}
		idx, err := pickReplyMessage(res.Messages, wantID)
		if err != nil {
			return env, err
		}
		doc = res.Messages[idx].Envelope
		if _, err := replyJSONObject(doc); err != nil {
			return env, fmt.Errorf("messages[%d].envelope: %w", idx, err)
		}
	}
	if err := json.Unmarshal(doc, &env); err != nil {
		return env, err
	}
	if wantID != "" && env.ID != wantID {
		return env, fmt.Errorf("stdin envelope id %q does not match -event-id %q", env.ID, wantID)
	}
	return env, nil
}

// pickReplyMessage returns the index of the one message to answer. Without a wanted id there
// must be exactly one; with one, exactly one message must carry that envelope id.
func pickReplyMessage(msgs []waitItem, wantID string) (int, error) {
	if wantID == "" {
		if len(msgs) != 1 {
			return 0, fmt.Errorf("wait output holds %d messages; pass exactly one envelope (select one with -event-id <id>, or jq -c '.messages[N].envelope')", len(msgs))
		}
		return 0, nil
	}
	var hits []int
	for i, m := range msgs {
		var head struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(m.Envelope, &head) == nil && head.ID == wantID {
			hits = append(hits, i)
		}
	}
	switch len(hits) {
	case 1:
		return hits[0], nil
	case 0:
		return 0, fmt.Errorf("no message with id %s in stdin (%d messages)", wantID, len(msgs))
	}
	return 0, fmt.Errorf("%d messages with id %s in stdin; pass exactly one", len(hits), wantID)
}

// replyJSONObject checks that doc is a JSON object and returns its top-level keys.
func replyJSONObject(doc json.RawMessage) (map[string]json.RawMessage, error) {
	var obj map[string]json.RawMessage
	if t := bytes.TrimSpace(doc); len(t) == 0 || t[0] != '{' {
		return nil, errors.New("expected a JSON object")
	}
	if err := json.Unmarshal(doc, &obj); err != nil {
		return nil, err
	}
	return obj, nil
}

// readReplySource parses the message being answered from -in <file> or stdin.
func readReplySource(f replyFlags, stdin io.Reader) (bus.Envelope, error) {
	src, label := stdin, "-stdin"
	if f.inFile != "" {
		file, err := os.Open(f.inFile)
		if err != nil {
			return bus.Envelope{}, fmt.Errorf("-in %q: %w", f.inFile, err)
		}
		defer func() { _ = file.Close() }()
		src, label = file, fmt.Sprintf("-in %q", f.inFile)
	}
	raw, err := io.ReadAll(io.LimitReader(src, maxReplyStdinBytes+1))
	if err != nil {
		return bus.Envelope{}, err
	}
	if len(raw) > maxReplyStdinBytes {
		return bus.Envelope{}, fmt.Errorf("parse %s envelope: exceeds %d byte limit", label, maxReplyStdinBytes)
	}
	parsed, err := parseReplyStdinFor(raw, f.eventID)
	if err != nil {
		return bus.Envelope{}, fmt.Errorf("parse %s envelope: %w", label, err)
	}
	return parsed, nil
}

func loadReplyOrigin(f replyFlags, stdin io.Reader) (bus.Envelope, error) {
	orig := bus.Envelope{
		ID:      os.Getenv("MSGBUS_EVENT_ID"),
		TraceID: firstNonEmpty(f.traceID, os.Getenv("MSGBUS_TRACE_ID")),
		CorrID:  firstNonEmpty(f.corrID, os.Getenv("MSGBUS_CORR_ID")),
		Team:    os.Getenv("MSGBUS_FROM_TEAM"),
		WS:      firstNonEmpty(f.toWS, os.Getenv("MSGBUS_FROM_WS")),
		From:    firstNonEmpty(f.to, os.Getenv("MSGBUS_FROM")),
		// The reply follows the request's delivery (broadcast becomes direct) unless reply_to or -delivery says otherwise.
		Delivery: os.Getenv("MSGBUS_DELIVERY"),
	}
	envHop, hasEnvHop := parseEnvNonNegInt("MSGBUS_HOP")
	if hasEnvHop {
		orig.Hop = envHop
	}
	envMaxHops, hasEnvMaxHops := parseEnvNonNegInt("MSGBUS_MAX_HOPS")
	if hasEnvMaxHops {
		orig.MaxHops = envMaxHops
	}
	rtTeam, rtWS := os.Getenv("MSGBUS_REPLY_TO_TEAM"), os.Getenv("MSGBUS_REPLY_TO_WS")
	rtAgent, rtCorr := os.Getenv("MSGBUS_REPLY_TO_AGENT"), os.Getenv("MSGBUS_REPLY_TO_CORR_ID")
	if rtMode := os.Getenv("MSGBUS_REPLY_TO_MODE"); rtMode != "" {
		orig.ReplyTo = &bus.ReplyTo{Team: rtTeam, WS: rtWS, Agent: rtAgent, CorrID: rtCorr, Mode: rtMode}
	}
	orig.NoReply = os.Getenv("MSGBUS_NO_REPLY") == "1"
	if !f.readStdin && f.inFile == "" {
		return orig, nil
	}
	parsed, err := readReplySource(f, stdin)
	if err != nil {
		return orig, err
	}
	orig.ID = firstNonEmpty(orig.ID, parsed.ID)
	orig.TraceID = firstNonEmpty(orig.TraceID, parsed.TraceID)
	orig.CorrID = firstNonEmpty(orig.CorrID, parsed.CorrID)
	orig.Team = firstNonEmpty(orig.Team, parsed.Team)
	orig.WS = firstNonEmpty(orig.WS, parsed.WS)
	orig.From = firstNonEmpty(orig.From, parsed.From)
	orig.Delivery = firstNonEmpty(orig.Delivery, parsed.Delivery)
	orig.NoReply = orig.NoReply || parsed.NoReply
	if !hasEnvHop && parsed.Hop > 0 {
		orig.Hop = parsed.Hop
	}
	if !hasEnvMaxHops && parsed.MaxHops > 0 {
		orig.MaxHops = parsed.MaxHops
	}
	if orig.ReplyTo == nil && parsed.ReplyTo != nil {
		orig.ReplyTo = parsed.ReplyTo
	}
	return orig, nil
}

// applyReplyOverrides lets explicit flags replace the default or reply_to route. Only
// delivery=direct addresses an agent, so to/to_ws are cleared for queue and broadcast.
func applyReplyOverrides(env *bus.Envelope, f replyFlags) {
	if f.delivery != "" {
		env.Delivery = f.delivery
	}
	if f.toTeam != "" {
		env.ToTeam = f.toTeam
	}
	if f.to != "" {
		env.To = f.to
	}
	if f.toWS != "" {
		env.ToWS = f.toWS
	}
	if env.Delivery != bus.DeliveryDirect {
		env.To, env.ToWS = "", ""
	}
}

// validateReplyFlags checks the flag combinations before anything is read or sent.
func validateReplyFlags(f replyFlags) error {
	if f.readStdin && f.inFile != "" {
		return errors.New("-stdin and -in are mutually exclusive")
	}
	if f.eventID != "" && !f.readStdin && f.inFile == "" {
		return errors.New("-event-id requires -stdin or -in")
	}
	return validateReplyRoute(f)
}

// validateReplyRoute fails closed on a route override that would mix the original sender's
// address into it: a direct override names team, workspace and agent together, a queue or
// broadcast override names the team, and any of them needs an explicit -delivery.
func validateReplyRoute(f replyFlags) error {
	if f.delivery == "" && f.toTeam == "" && f.toWS == "" && f.to == "" {
		return nil
	}
	switch f.delivery {
	case "":
		return errors.New("-to-team, -to-ws and -to need an explicit -delivery: use -delivery direct with all of -to-team, -to-ws and -to, or -delivery queue|broadcast with -to-team")
	case bus.DeliveryDirect:
		var missing []string
		for _, p := range []struct{ flag, val string }{{"-to-team", f.toTeam}, {"-to-ws", f.toWS}, {"-to", f.to}} {
			if p.val == "" {
				missing = append(missing, p.flag)
			}
		}
		if len(missing) > 0 {
			return fmt.Errorf("a direct reply override needs -to-team, -to-ws and -to together (missing %s); the request's sender address is never mixed in. Omit all of -delivery, -to-team, -to-ws and -to to answer the sender", strings.Join(missing, ", "))
		}
	case bus.DeliveryQueue, bus.DeliveryBroadcast:
		if f.toTeam == "" {
			return fmt.Errorf("-delivery %s needs -to-team (the request's sender team is never assumed)", f.delivery)
		}
		if f.toWS != "" || f.to != "" {
			return fmt.Errorf("-to-ws and -to only address an agent with -delivery direct, not %s", f.delivery)
		}
	default:
		return fmt.Errorf("unknown -delivery %q (queue|broadcast|direct)", f.delivery)
	}
	return nil
}

// refuseSelfDirect stops a direct reply addressed to the caller's own identity.
func refuseSelfDirect(env *bus.Envelope, team, ws, agent string) error {
	if env.Delivery == bus.DeliveryDirect && env.ToTeam != "" && env.ToTeam == team && env.ToWS == ws && env.To == agent {
		return fmt.Errorf("refusing direct reply to yourself (%s/%s/%s)", team, ws, agent)
	}
	return nil
}

func cmdReply(ctx context.Context, args []string) error {
	return cmdReplyFrom(ctx, args, os.Stdin)
}

func cmdReplyFrom(ctx context.Context, args []string, stdin io.Reader) error {
	fs := flag.NewFlagSet("reply", flag.ContinueOnError)
	opts := bindCommonFlags(fs)
	setUsageHeader(fs, "reply")
	var f replyFlags
	var summaryFile string
	fs.StringVar(&summaryFile, "summary-file", "", "Read the reply summary from this UTF-8 file (max 64 KiB, one trailing newline dropped; - reads stdin, so not with -stdin) instead of a positional summary")
	fs.StringVar(&f.delivery, "delivery", "", "Override reply delivery (queue|broadcast|direct); default follows reply_to.mode, else the request's delivery (a broadcast request is answered direct to its sender)")
	fs.StringVar(&f.toTeam, "to-team", "", "Override reply target team (with -delivery direct, give all of -to-team, -to-ws and -to)")
	fs.StringVar(&f.to, "to", "", "Override reply target agent (direct only; needs -to-team and -to-ws too)")
	fs.StringVar(&f.toWS, "to-ws", "", "Override reply target workspace (direct only; needs -to-team and -to too)")
	fs.StringVar(&f.corrID, "corr", "", "Correlation ID (defaults to MSGBUS_CORR_ID or MSGBUS_EVENT_ID)")
	fs.StringVar(&f.traceID, "trace", "", "Trace ID (defaults to MSGBUS_TRACE_ID)")
	fs.StringVar(&f.payloadJSON, "payload", "", "Optional JSON payload")
	fs.StringVar(&f.eventID, "event-id", "", "With -stdin or -in: answer the message with this envelope id out of a multi-message wait -max output (a bare envelope must carry it); fails closed on no match or more than one")
	fs.StringVar(&f.inFile, "in", "", "Read the original message from this file (a wait -out file: bare envelope or wait output, same rules and 128 KiB limit as -stdin), leaving stdin free for -summary-file -; not with -stdin")
	fs.BoolVar(&f.readStdin, "stdin", false, "Read the original message from stdin: a bare envelope JSON or one-message wait output (a captured file may keep leading/trailing warning:/hint:/notice: lines; max 128 KiB)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := validateReplyFlags(f); err != nil {
		return err
	}
	summary, err := summaryFromArgs(fs.Args(), summaryFile, stdin, f.readStdin)
	if err != nil {
		return err
	}
	orig, err := loadReplyOrigin(f, stdin)
	if err != nil {
		return err
	}
	if orig.NoReply {
		return fmt.Errorf("the message being answered is marked no_reply; do not reply")
	}
	cli, err := opts.newClient(15 * time.Second)
	if err != nil {
		return err
	}
	team, ws, agent, err := opts.resolveIdentity(ctx, cli)
	if err != nil {
		return err
	}
	env, ok := runner.BuildReplyEnvelope(team, ws, agent, &orig, []byte(summary))
	if !ok {
		return fmt.Errorf("reply summary is required")
	}
	applyReplyOverrides(env, f)
	if err := refuseSelfDirect(env, team, ws, agent); err != nil {
		return err
	}
	if f.payloadJSON != "" {
		if err := bus.ValidatePayload(json.RawMessage(f.payloadJSON)); err != nil {
			return fmt.Errorf("invalid -payload JSON: %w", err)
		}
		env.Payload = json.RawMessage(f.payloadJSON)
	}
	return printPublished(ctx, cli, env)
}

// waitTarget is the team or direct (team+ws+agent) target a wait matches against.
type waitTarget struct {
	Team      string
	WS        string
	Agent     string
	AgentTeam string
	// PresenceGen is the lease generation stamped on wait heartbeats (0 = gen0).
	PresenceGen uint64
	// AutoRejoin lets wait publish one rejoin per invocation when a heartbeat is rejected
	// for a released or stale lease, then continue with the returned generation.
	AutoRejoin bool
	// legacyHeartbeat makes heartbeats carry state idle and a summary, for a bridge that
	// predates keepalive-only heartbeats. It is set once, on that bridge's first rejection.
	legacyHeartbeat bool
}

// waitItem and waitResult keep the wait output shape: {consumer,max_deliver,messages:[{seq,subject,envelope}]}.
type waitItem struct {
	Seq          uint64          `json:"seq"`
	Subject      string          `json:"subject"`
	NumDelivered uint64          `json:"num_delivered,omitempty"`
	AckToken     string          `json:"ack_token,omitempty"`
	Envelope     json.RawMessage `json:"envelope"`
}

type waitResult struct {
	Consumer   string     `json:"consumer"`
	MaxDeliver int        `json:"max_deliver"`
	Warning    string     `json:"warning,omitempty"`
	Messages   []waitItem `json:"messages"`
}

func applyCommonWaitOpts(opts *commonOpts, q waitTarget) waitTarget {
	if q.Team == "" {
		q.Team = opts.team
	}
	if q.WS == "" {
		q.WS = opts.ws
	}
	if q.Agent == "" {
		q.Agent = opts.agent
	}
	return q
}

func resolveWaitDirectTarget(ctx context.Context, cli *client.Client, q waitTarget) (waitTarget, error) {
	if q.AgentTeam != "" {
		return q, nil
	}
	if q.Team != "" {
		q.AgentTeam = q.Team
		return q, nil
	}
	info, err := cli.WhoAmI(ctx)
	if err != nil {
		return q, fmt.Errorf("specify -agent-team for direct wait (whoami failed: %w)", err)
	}
	if info.Team == "" {
		return q, fmt.Errorf("agent inbox needs a team; pass -agent-team <team> (the token has none)")
	}
	q.AgentTeam = info.Team
	return q, nil
}

func resolveWaitQuery(ctx context.Context, cli *client.Client, opts *commonOpts, q waitTarget) (waitTarget, error) {
	q = applyCommonWaitOpts(opts, q)
	if q.AgentTeam != "" && (q.WS == "" || q.Agent == "") {
		return q, fmt.Errorf("-agent-team requires both -ws and -agent")
	}
	if (q.WS != "") != (q.Agent != "") {
		if q.Team == "" && q.AgentTeam == "" && q.Agent != "" {
			if info, err := cli.WhoAmI(ctx); err == nil && info.DefaultWS != "" && info.Team != "" {
				q.WS = info.DefaultWS
				q.AgentTeam = info.Team
				return q, nil
			}
		}
		return q, fmt.Errorf("direct wait requires both -ws and -agent")
	}
	if q.WS != "" && q.Agent != "" {
		return resolveWaitDirectTarget(ctx, cli, q)
	}
	if q.Team != "" {
		return q, nil
	}
	info, err := cli.WhoAmI(ctx)
	if err != nil {
		return q, fmt.Errorf("specify -team or -agent-team + -ws + -agent (whoami failed: %w)", err)
	}
	if info.Role == "agent" && info.Team != "" && info.DefaultWS != "" && info.Name != "" {
		q.Team, q.AgentTeam, q.WS, q.Agent = info.Team, info.Team, info.DefaultWS, info.Name
		return q, nil
	}
	if info.Team != "" {
		q.Team = info.Team
		return q, nil
	}
	return q, fmt.Errorf("cannot determine wait target; specify -team or -agent-team + -ws + -agent")
}

func matchWaitTarget(env *bus.Envelope, q waitTarget) bool {
	if env.Kind == bus.KindEvent || env.State == bus.StatePendingReview {
		return false
	}
	hasTeam := q.Team != ""
	hasDirect := q.WS != "" && q.Agent != ""
	if !hasTeam && !hasDirect {
		return true
	}
	// A team target matches queue/broadcast to q.Team; a direct target matches q.AgentTeam+q.WS+q.Agent.
	// When both are set, wait matches their union in one SSE stream.
	if hasTeam && env.Delivery != bus.DeliveryDirect && env.ToTeam == q.Team {
		return true
	}
	if hasDirect && env.Delivery == bus.DeliveryDirect && env.To == q.Agent && env.ToWS == q.WS &&
		(q.AgentTeam == "" || env.ToTeam == q.AgentTeam) {
		return true
	}
	return false
}

func matchWaitEvent(raw json.RawMessage, q waitTarget, wantCorr string) bool {
	return matchWaitEventSince(raw, q, wantCorr, time.Time{})
}

func matchWaitEventSince(raw json.RawMessage, q waitTarget, wantCorr string, minTS time.Time) bool {
	var env api.SSEEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return false
	}
	return matchWaitEnvelope(&env, q, wantCorr, minTS)
}

// eventTime prefers the server-assigned received_at over the sender-controlled ts.
func eventTime(env *api.SSEEnvelope) (time.Time, bool) {
	for _, v := range []string{env.ReceivedAt, env.TS} {
		if v == "" {
			continue
		}
		if ts, err := time.Parse(time.RFC3339Nano, v); err == nil {
			return ts, true
		}
	}
	return time.Time{}, false
}

func matchWaitEnvelope(env *api.SSEEnvelope, q waitTarget, wantCorr string, minTS time.Time) bool {
	if !matchWaitTarget(&env.Envelope, q) {
		return false
	}
	if wantCorr != "" && env.CorrID != wantCorr && (env.ReplyTo == nil || env.ReplyTo.CorrID != wantCorr) {
		return false
	}
	if !minTS.IsZero() {
		if ts, ok := eventTime(env); ok && ts.Before(minTS) {
			return false
		}
	}
	return true
}

func waitViaSSE(ctx context.Context, cli *client.Client, q waitTarget, corr string, sinceSeq uint64) (waitResult, error) {
	return waitViaSSESince(ctx, cli, q, corr, sinceSeq, time.Time{})
}

// waitStreamInfo reports what the stream follower went through before wait returned.
type waitStreamInfo struct {
	reconnects int
	resets     int
}

// waitViaSSESince follows the stream from sinceSeq until a message matches. An optional
// info receives the follower's reconnect and reset counts.
func waitViaSSESince(ctx context.Context, cli *client.Client, q waitTarget, corr string, sinceSeq uint64, minTS time.Time, info ...*waitStreamInfo) (waitResult, error) {
	return waitViaSSEMax(ctx, cli, q, corr, sinceSeq, minTS, 1, info...)
}

// waitDrainGap is how long wait -max N keeps listening after the latest frame once a first
// message matched, to pick up the rest of a burst.
var waitDrainGap = 50 * time.Millisecond

// waitViaSSEMax is waitViaSSESince returning up to maxMsgs matching messages. With maxMsgs 1
// it returns on the first match. With more, it keeps reading after the first match until
// maxMsgs matched or the stream stays quiet for waitDrainGap, and returns what it has.
func waitViaSSEMax(ctx context.Context, cli *client.Client, q waitTarget, corr string, sinceSeq uint64, minTS time.Time, maxMsgs int, info ...*waitStreamInfo) (waitResult, error) {
	var matched []waitItem
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var gap *time.Timer
	defer func() {
		if gap != nil {
			gap.Stop()
		}
	}()
	f := newStreamFollower(cli, client.StreamCursor{SinceSeq: &sinceSeq})
	err := f.run(runCtx, func(fr client.StreamFrame, _ *api.StreamResetEvent) (bool, error) {
		if gap != nil {
			gap.Reset(waitDrainGap) // any frame counts as the stream still being busy
		}
		if fr.Event != "msg" {
			return false, nil
		}
		var env api.SSEEnvelope
		if err := json.Unmarshal(fr.Data, &env); err != nil {
			return false, permanentStream(fmt.Errorf("decode event frame: %w", err))
		}
		if !matchWaitEnvelope(&env, q, corr, minTS) {
			return false, nil
		}
		matched = append(matched, waitItem{Seq: fr.Seq, Envelope: fr.Data})
		if len(matched) >= maxMsgs {
			return true, nil
		}
		if gap == nil {
			gap = time.AfterFunc(waitDrainGap, cancel)
		}
		return false, nil
	})
	if len(info) > 0 && info[0] != nil {
		*info[0] = waitStreamInfo{reconnects: f.reconnects, resets: f.resets}
	}
	if len(matched) > 0 {
		return waitResult{Messages: matched}, nil
	}
	return waitResult{}, err
}

// waitHealth is the part of /healthz that scopes a saved wait cursor.
type waitHealth struct {
	lastSeq uint64
	epoch   string
}

func currentWaitHealth(ctx context.Context, cli *client.Client) (waitHealth, error) {
	health, err := cli.Health(ctx)
	if err != nil {
		return waitHealth{}, fmt.Errorf("read /healthz last_seq: %w", err)
	}
	if health.LastSeq == nil {
		return waitHealth{}, fmt.Errorf("/healthz response missing last_seq")
	}
	return waitHealth{lastSeq: *health.LastSeq, epoch: health.StreamEpoch}, nil
}

func currentLastSeq(ctx context.Context, cli *client.Client) (uint64, error) {
	h, err := currentWaitHealth(ctx, cli)
	return h.lastSeq, err
}

// clampExplicitSince keeps an explicit -since above last_seq a typo guard: it clamps to
// last_seq with a warning instead of replaying.
func clampExplicitSince(seq uint64, h waitHealth) uint64 {
	if seq <= h.lastSeq {
		return seq
	}
	fmt.Fprintf(os.Stderr, "warning: wait -since %d exceeds last_seq %d; clamping to %d\n", seq, h.lastSeq, h.lastSeq)
	return h.lastSeq
}

// cursorStart decides where a saved cursor resumes. A different stream epoch (AGENTS_STREAM
// recreated) or a seq above last_seq means the store was reset: replay from 0 so seq
// 1..last_seq are not skipped, even when the new stream has already grown past the old cursor.
func cursorStart(savedEpoch string, savedSeq uint64, h waitHealth) uint64 {
	epochReset := savedEpoch != "" && h.epoch != "" && savedEpoch != h.epoch
	seqReset := savedSeq > h.lastSeq
	switch {
	case epochReset:
		fmt.Fprintf(os.Stderr, "warning: wait cursor stream_epoch %s changed to %s (store reset?); replaying from 0\n", savedEpoch, h.epoch)
		return 0
	case seqReset:
		fmt.Fprintf(os.Stderr, "warning: wait cursor %d exceeds last_seq %d (store reset?); replaying from 0\n", savedSeq, h.lastSeq)
		return 0
	}
	return savedSeq
}

const defaultWaitLookback uint64 = 200

type waitStartOpts struct {
	hasSince   bool
	since      uint64
	corr       string
	sinceAgo   time.Duration
	cursorFile string
}

// resolveWaitStart picks the stream sequence to start from and the stream epoch to stamp on
// the cursor. An explicit -since is clamped to /healthz last_seq (typo guard); a cursor from
// another epoch or above last_seq is treated as a store reset.
func resolveWaitStart(ctx context.Context, cli *client.Client, o waitStartOpts) (uint64, time.Time, string, error) {
	if o.hasSince {
		h, err := currentWaitHealth(ctx, cli)
		if err != nil {
			return 0, time.Time{}, "", err
		}
		return clampExplicitSince(o.since, h), time.Time{}, h.epoch, nil
	}
	if o.cursorFile != "" {
		epoch, seq, found, err := readWaitCursor(o.cursorFile)
		if err != nil {
			return 0, time.Time{}, "", err
		}
		if found {
			h, err := currentWaitHealth(ctx, cli)
			if err != nil {
				return 0, time.Time{}, "", err
			}
			return cursorStart(epoch, seq, h), time.Time{}, h.epoch, nil
		}
	}
	h, err := currentWaitHealth(ctx, cli)
	if err != nil {
		return 0, time.Time{}, "", err
	}
	if o.corr != "" && o.sinceAgo > 0 {
		return h.lastSeq - min(h.lastSeq, defaultWaitLookback), time.Now().Add(-o.sinceAgo), h.epoch, nil
	}
	return h.lastSeq, time.Time{}, h.epoch, nil
}

func isPermanent4xx(err error) bool {
	var authErr *client.AuthError
	if errors.As(err, &authErr) {
		return true
	}
	var se *client.HTTPStatusError
	if errors.As(err, &se) {
		return se.Status >= 400 && se.Status < 500 && se.Status != 429
	}
	// client.doJSON formats non-auth HTTP failures as "<op> status <code>: <body>".
	msg := err.Error()
	if _, rest, ok := strings.Cut(msg, " status "); ok {
		codeStr, _, _ := strings.Cut(rest, ":")
		if code, convErr := strconv.Atoi(strings.TrimSpace(codeStr)); convErr == nil {
			return code >= 400 && code < 500 && code != 429
		}
	}
	return false
}

func sendWaitHeartbeat(ctx context.Context, cli *client.Client, q waitTarget, errOut io.Writer) bool {
	ok, _ := waitHeartbeatAttempt(ctx, cli, &q, errOut, true)
	return ok
}

// publishWaitHeartbeat sends one heartbeat, retrying once on EOF. By default it is a
// keepalive (no state, no summary): it renews the lease and never overwrites a state the
// agent set with `nervebus state`.
func publishWaitHeartbeat(ctx context.Context, cli *client.Client, q *waitTarget) error {
	env := &bus.Envelope{
		Team:        q.AgentTeam,
		WS:          q.WS,
		From:        q.Agent,
		Kind:        bus.KindEvent,
		EventType:   bus.EventTypeHeartbeat,
		PresenceGen: q.PresenceGen,
	}
	if q.legacyHeartbeat {
		env.State = bus.StateIdle
		env.Summary = "wait idle heartbeat"
	}
	_, err := cli.PublishEvent(ctx, env)
	if errors.Is(err, io.EOF) && ctx.Err() == nil {
		// A keep-alive connection the server closed between heartbeats: a heartbeat is
		// idempotent, so one retry on a fresh connection is safe.
		_, err = cli.PublishEvent(ctx, env)
	}
	return err
}

// waitHeartbeatAttempt publishes one heartbeat (one EOF retry) and reports whether the
// presence loop should keep running, plus the error (nil on success). The rejoin hint is
// printed only when the caller cannot auto-rejoin.
func waitHeartbeatAttempt(ctx context.Context, cli *client.Client, q *waitTarget, errOut io.Writer, suggestRejoin bool) (bool, error) {
	err := publishWaitHeartbeat(ctx, cli, q)
	if err != nil && !q.legacyHeartbeat && ctx.Err() == nil && strings.Contains(err.Error(), "requires state idle or working") {
		// An older bridge refuses a heartbeat without a state: send idle heartbeats for
		// the rest of this wait, without a warning.
		q.legacyHeartbeat = true
		err = publishWaitHeartbeat(ctx, cli, q)
	}
	if err == nil {
		return true, nil
	}
	if ctx.Err() != nil {
		return false, err
	}
	_, _ = fmt.Fprintf(errOut, "warning: wait presence heartbeat failed: %v\n", err)
	if isPermanent4xx(err) {
		if suggestRejoin && isLeaseError(err) {
			_, _ = fmt.Fprintln(errOut, "hint: presence lease released or stale; run `nervebus rejoin` and pass its seq as `-presence-gen <seq>`")
		}
		return false, err
	}
	return true, err
}

// waitLease drives the wait heartbeats. With -rejoin it publishes at most one rejoin per
// wait invocation on a released or stale lease and retries the heartbeat with that generation;
// the cap keeps a hub-owned lease (which never accepts a heartbeat) from looping.
type waitLease struct {
	cli      *client.Client
	q        waitTarget
	errOut   io.Writer
	rejoined bool
}

func (l *waitLease) beat(ctx context.Context) bool {
	ok, err := waitHeartbeatAttempt(ctx, l.cli, &l.q, l.errOut, !l.q.AutoRejoin)
	if ok || err == nil || ctx.Err() != nil || !l.q.AutoRejoin || l.rejoined || !isLeaseError(err) {
		return ok
	}
	l.rejoined = true
	res, rerr := l.cli.PublishEvent(ctx, &bus.Envelope{
		Team:      l.q.AgentTeam,
		WS:        l.q.WS,
		From:      l.q.Agent,
		Kind:      bus.KindEvent,
		EventType: bus.EventTypeRejoin,
		State:     bus.StateIdle,
		Summary:   "agent rejoined",
	})
	if rerr != nil {
		_, _ = fmt.Fprintf(l.errOut, "warning: wait auto-rejoin failed: %v\n", rerr)
		return false
	}
	if res.Seq > 0 {
		l.q.PresenceGen = res.Seq
	}
	_, _ = fmt.Fprintf(l.errOut, "notice: wait rejoined after a released or stale lease (presence_gen %d)\n", l.q.PresenceGen)
	retryOK, _ := waitHeartbeatAttempt(ctx, l.cli, &l.q, l.errOut, false)
	return retryOK
}

// isLeaseError reports a bridge rejection of a heartbeat for a released or stale lease.
func isLeaseError(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "presence lease was released") || strings.Contains(msg, "stale presence lease")
}

func waitPresenceLoop(ctx context.Context, cli *client.Client, q waitTarget, interval time.Duration, explicit bool) (func(), error) {
	if interval < 0 {
		return nil, fmt.Errorf("-presence-interval must be >= 0")
	}
	hasDirect := q.WS != "" && q.Agent != "" && q.AgentTeam != ""
	if explicit && interval > 0 && !hasDirect {
		return nil, fmt.Errorf("-presence-interval requires direct identity (-team/-agent-team with -ws and -agent)")
	}
	if !hasDirect || interval == 0 {
		return func() {}, nil
	}
	hbCtx, cancel := context.WithCancel(ctx)
	var (
		mu      sync.Mutex
		wg      sync.WaitGroup
		once    sync.Once
		stopped bool
		timer   *time.Timer
	)
	lease := &waitLease{cli: cli, q: q, errOut: os.Stderr}
	var tick func()
	tick = func() {
		defer wg.Done()
		if hbCtx.Err() != nil || !lease.beat(hbCtx) {
			return
		}
		mu.Lock()
		if !stopped && hbCtx.Err() == nil {
			wg.Add(1)
			timer = time.AfterFunc(interval, tick)
		}
		mu.Unlock()
	}
	mu.Lock()
	wg.Add(1)
	timer = time.AfterFunc(0, tick) // first heartbeat at startup, then every interval
	mu.Unlock()
	return func() {
		once.Do(func() {
			cancel()
			mu.Lock()
			stopped = true
			if timer != nil && timer.Stop() {
				wg.Done()
			}
			mu.Unlock()
			wg.Wait()
		})
	}, nil
}

// saveWaitMatchCursor persists the highest returned seq, so the next wait resumes after the
// whole batch.
func saveWaitMatchCursor(path, epoch string, res waitResult) error {
	var last uint64
	for _, m := range res.Messages {
		last = max(last, m.Seq)
	}
	if path == "" || last == 0 {
		return nil
	}
	return writeWaitCursor(path, epoch, last)
}

// emitWaitResult prints the wait result and, with out set, first writes the same bytes to
// that file. The file lands before the stdout line, so a host woken by the output can read it.
// A failed write returns an error with nothing printed and the cursor untouched, so the
// message is seen again by the next wait.
func emitWaitResult(res waitResult, out string) error {
	data, err := marshalIndented(res)
	if err != nil {
		return err
	}
	if out != "" {
		if err := writeFileAtomic(expandOutSeq(out, res), data, "out"); err != nil {
			return err
		}
	}
	_, err = os.Stdout.Write(data)
	return err
}

type waitFlags struct {
	opts             *commonOpts
	agentTeam        string
	corr             string
	since            uint64
	sinceAgo         time.Duration
	cursorFile       string
	presenceInterval time.Duration
	presenceGen      uint64
	rejoin           bool
	out              string
	maxMsgs          int
	timeout          time.Duration
	hasSince         bool
	hasPresence      bool
}

func parseWaitFlags(args []string) (*waitFlags, error) {
	fs := flag.NewFlagSet("wait", flag.ContinueOnError)
	w := &waitFlags{opts: bindCommonFlags(fs)}
	fs.StringVar(&w.agentTeam, "agent-team", "", "Team scoping direct mail (-ws + -agent; defaults to -team or whoami team). With no -team/-ws/-agent, a single-workspace agent token waits as itself (team + default_ws + name)")
	fs.StringVar(&w.corr, "corr", "", "Optional corr_id (or reply_to.corr_id) to wait for")
	fs.Uint64Var(&w.since, "since", 0, "Start strictly after this stream sequence. An explicit value wins over -cursor-file and -since-ago, and -since 0 replays from the start")
	fs.DurationVar(&w.sinceAgo, "since-ago", 2*time.Minute, "When -corr is set and neither -since nor a readable -cursor-file sets the start, check recent events within this window so fast replies are not missed (0 = future only); the lookback also scans at most the last 200 stream events")
	fs.StringVar(&w.cursorFile, "cursor-file", "", "Persist the last matched stream seq here (written after every match, also with -since) and resume strictly after it. A readable file wins over -since-ago; an explicit -since wins over the file (single writer)")
	fs.DurationVar(&w.presenceInterval, "presence-interval", runner.DefaultPresenceInterval, "Idle heartbeat interval during direct wait (team+ws+agent only; 0 disables); gen0 unless -presence-gen is set")
	fs.Uint64Var(&w.presenceGen, "presence-gen", 0, "Lease generation for the presence heartbeats: the seq printed by nervebus rejoin (0 = gen0 lease)")
	fs.BoolVar(&w.rejoin, "rejoin", false, "On a released or stale lease heartbeat (400), publish one rejoin and continue with its generation (direct identity only; at most once per wait; conflicts with -presence-gen)")
	fs.StringVar(&w.out, "out", "", "Also write the matched JSON (exactly what is printed) to this file, atomically with mode 0600, before printing it; the directory is checked at startup, and a timeout or error leaves an existing file untouched. {seq} in the file name becomes the highest returned seq (wake-{seq}.json), so a re-armed wait never overwrites the previous wake. Feed the file to reply -in <file>")
	fs.IntVar(&w.maxMsgs, "max", 1, "Return up to N matching messages (1-50). Above 1, wait keeps listening after the first match until N matched or the stream is quiet for 50ms, and -cursor-file advances to the last returned seq. reply -in <file> (or -stdin) answers one message of the burst: pick it with -event-id")
	fs.DurationVar(&w.timeout, "timeout", 0, "Overall wait timeout (0 = wait until Ctrl+C; exits non-zero on timeout)")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if w.maxMsgs < 1 || w.maxMsgs > 50 {
		return nil, fmt.Errorf("-max must be between 1 and 50, got %d", w.maxMsgs)
	}
	fs.Visit(func(f *flag.Flag) {
		w.hasSince = w.hasSince || f.Name == "since"
		w.hasPresence = w.hasPresence || f.Name == "presence-interval"
	})
	if len(fs.Args()) > 0 {
		return nil, fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	if w.rejoin && w.presenceGen != 0 {
		return nil, fmt.Errorf("-rejoin cannot be combined with a non-zero -presence-gen")
	}
	return w, nil
}

func cmdWait(ctx context.Context, args []string) error {
	w, err := parseWaitFlags(args)
	if err != nil {
		return err
	}
	if err := validateOutPath(w.out); err != nil {
		return err
	}
	cli, err := w.opts.newClient(15 * time.Second)
	if err != nil {
		return err
	}
	q, err := resolveWaitQuery(ctx, cli, w.opts, waitTarget{AgentTeam: w.agentTeam})
	if err != nil {
		return err
	}
	if w.rejoin && (q.WS == "" || q.Agent == "" || q.AgentTeam == "") {
		return fmt.Errorf("-rejoin requires direct identity (-team/-agent-team with -ws and -agent)")
	}
	q.AutoRejoin = w.rejoin
	startSeq, minTS, epoch, err := resolveWaitStart(ctx, cli, waitStartOpts{
		hasSince: w.hasSince, since: w.since, corr: w.corr, sinceAgo: w.sinceAgo, cursorFile: w.cursorFile,
	})
	if err != nil {
		return err
	}
	q.PresenceGen = w.presenceGen
	if w.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, w.timeout)
		defer cancel()
	}
	stopHB, err := waitPresenceLoop(ctx, cli, q, w.presenceInterval, w.hasPresence)
	if err != nil {
		return err
	}
	defer stopHB()
	var info waitStreamInfo
	res, err := waitViaSSEMax(ctx, cli, q, w.corr, startSeq, minTS, w.maxMsgs, &info)
	if err != nil {
		return err
	}
	// Stop the heartbeats before printing so their stderr lines cannot interleave with the JSON
	// when a host merges stderr into stdout; the deferred stopHB covers the error paths.
	stopHB()
	if err := emitWaitResult(res, w.out); err != nil {
		return err
	}
	// Persist only after the matched message was printed; timeout/no-match never touches the file.
	epoch = epochAfterWait(ctx, cli, w.cursorFile, epoch, startSeq, res, info)
	return saveWaitMatchCursor(w.cursorFile, epoch, res)
}

func parseRunFlags(args []string) (*commonOpts, runner.Config, error) {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	opts := bindCommonFlags(fs)
	setUsageHeader(fs, "run")
	cfg := runner.Config{
		MaxConcurrency:        runner.DefaultMaxConcurrency,
		MaxRetries:            runner.DefaultMaxRetries,
		DeterministicExitCode: runner.DefaultDeterministicExitCode,
		HTTPTimeout:           runner.DefaultHTTPTimeout,
		RunTimeout:            runner.DefaultRunTimeout,
		DedupFile:             "./runner-dedup.jsonl",
		DedupLimit:            runner.DefaultDedupLimit,
	}
	var wakeKinds, artTypes string
	fs.StringVar(&wakeKinds, "wake-kinds", "artifact,request", "Comma-separated kinds to wake on (or 'all' for artifact,request,response)")
	fs.StringVar(&artTypes, "artifact-types", "", "Optional comma-separated artifact_type allowlist")
	fs.IntVar(&cfg.MaxConcurrency, "max-concurrency", cfg.MaxConcurrency, "Max concurrent child runs")
	fs.IntVar(&cfg.MaxRunsPerMinute, "max-runs-per-min", 0, "Optional max child runs per minute (0 = unlimited)")
	fs.IntVar(&cfg.MaxRetries, "max-retries", cfg.MaxRetries, "Max delivery attempts before ack+alert")
	fs.IntVar(&cfg.DeterministicExitCode, "deterministic-exit", cfg.DeterministicExitCode, "Child exit code treated as permanent failure")
	fs.DurationVar(&cfg.HTTPTimeout, "http-timeout", cfg.HTTPTimeout, "HTTP client timeout")
	fs.DurationVar(&cfg.RunTimeout, "run-timeout", cfg.RunTimeout, "Per-invocation child command timeout")
	fs.StringVar(&cfg.DedupFile, "dedup-file", cfg.DedupFile, "Persistent completed-envelope dedup file")
	fs.IntVar(&cfg.DedupLimit, "dedup-limit", cfg.DedupLimit, "Max entries in dedup file")
	fs.BoolVar(&cfg.NoPassToken, "no-pass-token", false, "Do not pass MSGBUS_TOKEN to child commands")
	fs.BoolVar(&cfg.ReportState, "report-state", false, "Auto-report working/done/error state events around child runs")
	fs.BoolVar(&cfg.SkipExpired, "skip-expired", false, "Ack and skip envelopes whose expires_at (RFC3339) has passed")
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
	info, err := runner.ResolveIdentity(resolveCtx, cli, &cfg)
	cancel()
	if err != nil {
		return err
	}
	dedup, err := runner.OpenDedupStore(cfg.DedupFile, cfg.DedupLimit)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := dedup.Close(); cerr != nil {
			fmt.Fprintf(os.Stderr, "runner: dedup close: %v\n", cerr)
		}
	}()
	r, err := runner.New(cfg, dedup, os.Stderr)
	if err != nil {
		return err
	}
	r.LogJSON("runner_start", map[string]any{
		"bridge": cfg.BridgeURL, "team": cfg.Team, "ws": cfg.WS, "default_ws": cfg.DefaultWS,
		"agent": cfg.Agent, "role": info.Role, "max_concurrency": cfg.MaxConcurrency,
		"pass_token": !cfg.NoPassToken, "report_state": cfg.ReportState,
	})
	if err := r.Run(ctx); err != nil {
		return err
	}
	r.LogJSON("runner_stop", map[string]any{})
	return nil
}
