package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
	"github.com/gucliti/nervebus/internal/runner"
)

// -ref alone keeps kind=request; an explicit -kind artifact still wins.
func TestSendKindFromRef(t *testing.T) {
	refs := stringSlice{"https://intranet/specs/checkout.yaml"}
	refOnly, err := buildSendEnvelope("frontend-squad", "web_ui", "pi_fe", "see spec", sendFlags{toTeam: "platform-team", delivery: "queue", refs: refs})
	if err != nil || refOnly.Kind != bus.KindRequest || len(refOnly.Refs) != 1 {
		t.Fatalf("-ref alone must stay a request: %+v err=%v", refOnly, err)
	}
	refArtifact, err := buildSendEnvelope("frontend-squad", "web_ui", "pi_fe", "see spec", sendFlags{toTeam: "platform-team", delivery: "queue", kind: bus.KindArtifact, refs: refs})
	if err != nil || refArtifact.Kind != bus.KindArtifact {
		t.Fatalf("explicit -kind artifact must be kept: %+v err=%v", refArtifact, err)
	}
}

func TestBuildSendEnvelope(t *testing.T) {
	// Artifact auto-inferred when -review / -artifact-type is set; -ref alone does not flip it.
	env, err := buildSendEnvelope("frontend-squad", "web_ui", "pi_fe", "Checkout spec", sendFlags{
		toTeam: "platform-team", delivery: "queue", artifactType: "openapi_spec", review: true,
		refs: stringSlice{"https://intranet/specs/checkout.yaml"},
	})
	if err != nil {
		t.Fatalf("buildSendEnvelope failed: %v", err)
	}
	if env.Kind != bus.KindArtifact || env.State != bus.StatePendingReview || len(env.Refs) != 1 || env.Refs[0].Title != "checkout.yaml" {
		t.Fatalf("unexpected artifact envelope: %+v", env)
	}

	// Default kind is request.
	req, err := buildSendEnvelope("frontend-squad", "web_ui", "pi_fe", "ping", sendFlags{toTeam: "platform-team", delivery: "queue"})
	if err != nil || req.Kind != bus.KindRequest {
		t.Fatalf("expected request kind, got %+v err=%v", req, err)
	}

	// Invalid payload JSON is rejected cleanly.
	if _, err := buildSendEnvelope("a", "b", "c", "bad", sendFlags{delivery: "queue", payloadJSON: "{not-json"}); err == nil {
		t.Fatalf("expected error for invalid payload json")
	}

	// Relay flags populate hop, max_hops and reply_to.
	relay, err := buildSendEnvelope("frontend-squad", "web_ui", "pi_fe", "relay", sendFlags{
		toTeam: "platform-team", delivery: "queue", hop: 1, maxHops: 8,
		replyToTeam: "frontend-squad", replyToWS: "web_ui", replyToAgent: "pi_fe", replyToCorr: "c_relay_1", replyToMode: "direct",
	})
	if err != nil {
		t.Fatalf("buildSendEnvelope relay failed: %v", err)
	}
	if relay.Hop != 1 || relay.MaxHops != 8 || relay.ReplyTo == nil {
		t.Fatalf("unexpected relay hop/reply_to: %+v", relay)
	}
	if relay.ReplyTo.Team != "frontend-squad" || relay.ReplyTo.WS != "web_ui" ||
		relay.ReplyTo.Agent != "pi_fe" || relay.ReplyTo.CorrID != "c_relay_1" {
		t.Fatalf("unexpected reply_to: %+v", relay.ReplyTo)
	}
	// No reply_to fields leaves ReplyTo nil.
	if req.ReplyTo != nil {
		t.Fatalf("expected nil reply_to, got %+v", req.ReplyTo)
	}
}

func TestLoadReplyOrigin(t *testing.T) {
	t.Setenv("MSGBUS_EVENT_ID", "evt_env_1")
	t.Setenv("MSGBUS_TRACE_ID", "trc_env_1")
	t.Setenv("MSGBUS_CORR_ID", "corr_env_1")
	t.Setenv("MSGBUS_FROM_TEAM", "frontend-squad")
	t.Setenv("MSGBUS_FROM_WS", "web_ui")
	t.Setenv("MSGBUS_FROM", "pi_fe")
	t.Setenv("MSGBUS_DELIVERY", "direct")
	t.Setenv("MSGBUS_HOP", "2")
	t.Setenv("MSGBUS_MAX_HOPS", "6")
	t.Setenv("MSGBUS_REPLY_TO_MODE", "queue")
	t.Setenv("MSGBUS_REPLY_TO_TEAM", "origin-team")
	t.Setenv("MSGBUS_REPLY_TO_WS", "origin_ws")
	t.Setenv("MSGBUS_REPLY_TO_AGENT", "origin_agent")
	t.Setenv("MSGBUS_REPLY_TO_CORR_ID", "corr_origin")

	// Env fills missing flags.
	orig, err := loadReplyOrigin(replyFlags{}, strings.NewReader(""))
	if err != nil || orig.Team != "frontend-squad" || orig.CorrID != "corr_env_1" || orig.TraceID != "trc_env_1" {
		t.Fatalf("unexpected env origin: %+v err=%v", orig, err)
	}
	if orig.Delivery != "direct" || orig.Hop != 2 || orig.MaxHops != 6 {
		t.Fatalf("env delivery/hop not loaded: %+v", orig)
	}
	if rt := orig.ReplyTo; rt == nil || rt.Mode != "queue" || rt.Team != "origin-team" || rt.WS != "origin_ws" || rt.Agent != "origin_agent" || rt.CorrID != "corr_origin" {
		t.Fatalf("env reply_to not loaded: %+v", orig.ReplyTo)
	}

	// -stdin populates missing values when env is cleared.
	t.Setenv("MSGBUS_FROM_TEAM", "")
	t.Setenv("MSGBUS_CORR_ID", "")
	t.Setenv("MSGBUS_EVENT_ID", "")
	t.Setenv("MSGBUS_FROM", "")
	t.Setenv("MSGBUS_DELIVERY", "")
	t.Setenv("MSGBUS_HOP", "")
	t.Setenv("MSGBUS_MAX_HOPS", "")
	t.Setenv("MSGBUS_REPLY_TO_MODE", "")
	raw := `{"id":"evt_s","trace_id":"trc_s","corr_id":"corr_s","team":"platform-team","ws":"core_api","from":"pi_api","hop":2,"max_hops":5,"reply_to":{"team":"orig-team","corr_id":"c_orig"}}`
	orig2, err := loadReplyOrigin(replyFlags{readStdin: true}, strings.NewReader(raw))
	if err != nil || orig2.Team != "platform-team" || orig2.CorrID != "corr_s" || orig2.Hop != 2 || orig2.MaxHops != 5 || orig2.ReplyTo == nil || orig2.ReplyTo.Team != "orig-team" || orig2.ReplyTo.CorrID != "c_orig" {
		t.Fatalf("unexpected stdin origin: %+v err=%v", orig2, err)
	}

	// Oversized -stdin reports explicit limit error instead of truncated JSON syntax error.
	oversized := `{"summary":"` + strings.Repeat("x", 128*1024+16) + `"}`
	if _, err := loadReplyOrigin(replyFlags{readStdin: true}, strings.NewReader(oversized)); err == nil || !strings.Contains(err.Error(), "exceeds 131072 byte limit") {
		t.Fatalf("expected explicit stdin limit error, got %v", err)
	}
}

func TestWaitHeartbeatWarns(t *testing.T) {
	var status int
	var mu sync.Mutex
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		http.Error(w, "boom", status)
	}))
	defer ts.Close()
	cli := client.New(ts.URL, "", 2*time.Second)
	q := waitTarget{AgentTeam: "team-a", WS: "ws", Agent: "agent"}

	mu.Lock()
	status = http.StatusServiceUnavailable
	mu.Unlock()
	var out strings.Builder
	if !sendWaitHeartbeat(context.Background(), cli, q, &out) {
		t.Fatal("transient 503 must keep the presence loop running")
	}
	if !strings.Contains(out.String(), "wait presence heartbeat failed") || !strings.Contains(out.String(), "503") {
		t.Fatalf("expected stderr warning with status, got %q", out.String())
	}

	mu.Lock()
	status = http.StatusBadRequest
	mu.Unlock()
	out.Reset()
	if sendWaitHeartbeat(context.Background(), cli, q, &out) {
		t.Fatal("permanent 400 must stop the presence loop")
	}
	if !strings.Contains(out.String(), "400") {
		t.Fatalf("expected stderr warning for permanent error, got %q", out.String())
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	out.Reset()
	if sendWaitHeartbeat(ctx, cli, q, &out) || out.Len() != 0 {
		t.Fatalf("canceled ctx must stop silently, got %q", out.String())
	}
}

func TestSendRelayEnv(t *testing.T) {
	t.Setenv("MSGBUS_EVENT_ID", "evt_parent_1")
	t.Setenv("MSGBUS_TRACE_ID", "trc_r1")
	t.Setenv("MSGBUS_CORR_ID", "corr_r1")
	t.Setenv("MSGBUS_HOP", "2")
	t.Setenv("MSGBUS_MAX_HOPS", "4")

	f := sendFlags{traceID: "trc_r1", maxHops: 10}
	applySendRelayEnv(&f, false, true)
	if f.parentID != "" || f.hop != 0 || f.maxHops != 10 {
		t.Fatalf("matching trace must not imply a relay, got %+v", f)
	}
	sameCorr := sendFlags{corrID: "corr_r1"}
	applySendRelayEnv(&sameCorr, false, false)
	if sameCorr.parentID != "" || sameCorr.hop != 0 {
		t.Fatalf("matching corr must not imply a relay, got %+v", sameCorr)
	}

	other := sendFlags{traceID: "trc_other"}
	applySendRelayEnv(&other, false, false)
	if other.parentID != "" || other.hop != 0 || other.maxHops != 0 {
		t.Fatalf("unrelated trace must not inherit env relay, got %+v", other)
	}

	explicit := sendFlags{traceID: "trc_r1", parentID: "evt_custom"}
	applySendRelayEnv(&explicit, false, false)
	if explicit.parentID != "evt_custom" || explicit.hop != 0 {
		t.Fatalf("explicit parent-id must not inherit env hop, got %+v", explicit)
	}

	implicit := sendFlags{}
	applySendRelayEnv(&implicit, false, false)
	if implicit.parentID != "evt_parent_1" || implicit.traceID != "trc_r1" || implicit.corrID != "corr_r1" || implicit.hop != 3 || implicit.maxHops != 4 {
		t.Fatalf("no-flag send should inherit full thread+hop context, got %+v", implicit)
	}
}

func TestApplyReplyOverrides(t *testing.T) {
	orig := &bus.Envelope{ID: "evt_m1", Team: "master", WS: "master", From: "agy", Kind: bus.KindRequest, CorrID: "c1",
		Delivery: bus.DeliveryDirect, ToTeam: "workers", ToWS: "ws_w", To: "worker"}
	build := func() *bus.Envelope {
		env, _ := runner.BuildReplyEnvelope("workers", "ws_w", "worker", orig, []byte("ok"))
		return env
	}
	if env := build(); env.Delivery != bus.DeliveryDirect || env.ToTeam != "master" || env.ToWS != "master" || env.To != "agy" {
		t.Fatalf("default must mirror the direct request back to the sender: %+v", env)
	}
	bcast := &bus.Envelope{ID: "evt_m2", Team: "master", WS: "master", From: "agy", Kind: bus.KindRequest, CorrID: "c2",
		Delivery: bus.DeliveryBroadcast, ToTeam: "workers"}
	bc, _ := runner.BuildReplyEnvelope("workers", "ws_w", "worker", bcast, []byte("ok"))
	if bc.Delivery != bus.DeliveryDirect || bc.ToTeam != "master" || bc.ToWS != "master" || bc.To != "agy" {
		t.Fatalf("broadcast request must default to a direct reply: %+v", bc)
	}
	applyReplyOverrides(bc, replyFlags{delivery: bus.DeliveryBroadcast})
	if bc.Delivery != bus.DeliveryBroadcast || bc.To != "" || bc.ToWS != "" || bc.ToTeam != "master" {
		t.Fatalf("explicit -delivery broadcast must still work: %+v", bc)
	}
	q := build()
	applyReplyOverrides(q, replyFlags{delivery: bus.DeliveryQueue, toTeam: "team-z"})
	if q.Delivery != bus.DeliveryQueue || q.ToTeam != "team-z" || q.To != "" || q.ToWS != "" {
		t.Fatalf("queue override must clear agent addressing: %+v", q)
	}
	d := build()
	applyReplyOverrides(d, replyFlags{to: "local_agent", toWS: "custom_ws"})
	if d.Delivery != bus.DeliveryDirect || d.To != "local_agent" || d.ToWS != "custom_ws" || d.ToTeam != "master" {
		t.Fatalf("direct overrides must apply: %+v", d)
	}
	n := build()
	want := *n
	applyReplyOverrides(n, replyFlags{})
	if n.Delivery != want.Delivery || n.To != want.To || n.ToWS != want.ToWS || n.ToTeam != want.ToTeam {
		t.Fatalf("no flags must leave the route untouched: %+v -> %+v", want, n)
	}
}

func TestBuildSendRequiresDelivery(t *testing.T) {
	if _, err := buildSendEnvelope("a", "w", "x", "hi", sendFlags{toTeam: "b"}); err == nil {
		t.Fatal("send without -delivery must fail")
	}
	if _, err := buildSendEnvelope("a", "w", "x", "hi", sendFlags{toTeam: "b", delivery: "queue", replyToTeam: "a"}); err == nil {
		t.Fatal("-reply-to-* without -reply-to-mode must fail")
	}
	env, err := buildSendEnvelope("a", "w", "x", "hi", sendFlags{toTeam: "b", delivery: "direct", toWS: "wb", to: "y", replyToTeam: "a", replyToWS: "w", replyToAgent: "x", replyToMode: "direct"})
	if err != nil || env.Validate() != nil || env.Delivery != "direct" || env.ReplyTo.Mode != "direct" {
		t.Fatalf("explicit direct send must build and validate: env=%+v err=%v verr=%v", env, err, env.Validate())
	}
}

func newNoAuthClient(t *testing.T) *client.Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/whoami" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"auth_enabled":false,"role":"operator","name":"human","team":"","allowed_workspaces":["*"]}`))
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	return client.New(srv.URL, "", 2*time.Second)
}

func assertMatchCases(t *testing.T, q waitTarget, cases []struct {
	name string
	raw  string
	want bool
}) {
	t.Helper()
	for _, tc := range cases {
		if got := matchWaitEvent(json.RawMessage(tc.raw), q, "c"); got != tc.want {
			t.Fatalf("%s: got %v want %v", tc.name, got, tc.want)
		}
	}
}

// TestWaitDeliveryTargets covers target matching on wait.
func TestWaitDeliveryTargets(t *testing.T) {
	type mc = struct {
		name string
		raw  string
		want bool
	}
	assertMatchCases(t, waitTarget{Team: "team-a", AgentTeam: "team-a", WS: "wa", Agent: "x"}, []mc{
		{"queue to T", `{"id":"e1","team":"team-b","to_team":"team-a","corr_id":"c","ws":"w","from":"b","kind":"request","delivery":"queue"}`, true},
		{"same-team queue", `{"id":"e1s","team":"team-a","to_team":"team-a","corr_id":"c","ws":"w","from":"a","kind":"request","delivery":"queue"}`, true},
		{"broadcast to T", `{"id":"e2","team":"team-b","to_team":"team-a","corr_id":"c","ws":"w","from":"b","kind":"request","delivery":"broadcast"}`, true},
		{"direct to T/W/A", `{"id":"e3","team":"team-b","to_team":"team-a","to_ws":"wa","to":"x","corr_id":"c","ws":"w","from":"b","kind":"response","delivery":"direct"}`, true},
		{"direct to T/W/other", `{"id":"e4","team":"team-b","to_team":"team-a","to_ws":"wa","to":"y","corr_id":"c","ws":"w","from":"b","kind":"response","delivery":"direct"}`, false},
		{"direct to otherT/W/A", `{"id":"e4b","team":"team-b","to_team":"team-z","to_ws":"wa","to":"x","corr_id":"c","ws":"w","from":"b","kind":"response","delivery":"direct"}`, false},
		{"queue to otherT", `{"id":"e4c","team":"team-b","to_team":"team-z","corr_id":"c","ws":"w","from":"b","kind":"request","delivery":"queue"}`, false},
	})
	assertMatchCases(t, waitTarget{Team: "team-a"}, []mc{
		{"queue", `{"id":"e7","team":"team-a","to_team":"team-a","corr_id":"c","ws":"w","from":"a","kind":"request","delivery":"queue"}`, true},
		{"skips direct", `{"id":"e8","team":"team-b","to_team":"team-a","to_ws":"wa","to":"x","corr_id":"c","ws":"w","from":"b","kind":"response","delivery":"direct"}`, false},
	})
	assertMatchCases(t, waitTarget{WS: "wa", Agent: "x", AgentTeam: "team-a"}, []mc{
		{"direct", `{"id":"e9","team":"team-b","to_team":"team-a","to_ws":"wa","to":"x","corr_id":"c","ws":"w","from":"b","kind":"response","delivery":"direct"}`, true},
		{"wrong team", `{"id":"e10","team":"team-b","to_team":"team-z","to_ws":"wa","to":"x","corr_id":"c","ws":"w","from":"b","kind":"response","delivery":"direct"}`, false},
		{"skips queue", `{"id":"e11","team":"team-b","to_team":"team-a","corr_id":"c","ws":"w","from":"b","kind":"request","delivery":"queue"}`, false},
	})
	assertMatchCases(t, waitTarget{Team: "team-a", AgentTeam: "team-z", WS: "wa", Agent: "x"}, []mc{
		{"queue to T with direct query", `{"id":"e12","team":"team-b","to_team":"team-a","corr_id":"c","ws":"w","from":"b","kind":"request","delivery":"queue"}`, true},
		{"direct to T2/W/A", `{"id":"e13","team":"team-b","to_team":"team-z","to_ws":"wa","to":"x","corr_id":"c","ws":"w","from":"b","kind":"response","delivery":"direct"}`, true},
		{"ignores direct to T/W/A", `{"id":"e14","team":"team-b","to_team":"team-a","to_ws":"wa","to":"x","corr_id":"c","ws":"w","from":"b","kind":"response","delivery":"direct"}`, false},
		{"ignores queue to T2", `{"id":"e15","team":"team-b","to_team":"team-z","corr_id":"c","ws":"w","from":"b","kind":"request","delivery":"queue"}`, false},
	})
}

// TestWaitQueryResolution covers resolveWaitQuery resolution and validation in --no-auth mode.
func TestWaitQueryResolution(t *testing.T) {
	cli := newNoAuthClient(t)
	ctx := context.Background()

	gotUnion, err := resolveWaitQuery(ctx, cli, &commonOpts{team: "team-a", ws: "wa", agent: "x"}, waitTarget{})
	if err != nil || gotUnion.Team != "team-a" || gotUnion.AgentTeam != "team-a" || gotUnion.WS != "wa" || gotUnion.Agent != "x" {
		t.Fatalf("resolveWaitQuery union failed: %+v err=%v", gotUnion, err)
	}
	gotSplit, err := resolveWaitQuery(ctx, cli, &commonOpts{team: "team-a", ws: "wa", agent: "x"}, waitTarget{AgentTeam: "team-z"})
	if err != nil || gotSplit.Team != "team-a" || gotSplit.AgentTeam != "team-z" {
		t.Fatalf("resolveWaitQuery split failed: %+v err=%v", gotSplit, err)
	}
	gotDirect, err := resolveWaitQuery(ctx, cli, &commonOpts{ws: "wa", agent: "x"}, waitTarget{AgentTeam: "team-a"})
	if err != nil || gotDirect.Team != "" || gotDirect.AgentTeam != "team-a" || gotDirect.WS != "wa" || gotDirect.Agent != "x" {
		t.Fatalf("resolveWaitQuery direct failed: %+v err=%v", gotDirect, err)
	}
	for _, tc := range []struct {
		name string
		opts commonOpts
		in   waitTarget
		want string
	}{
		{"agent-team no agent", commonOpts{ws: "wa"}, waitTarget{AgentTeam: "team-a"}, "-agent-team requires"},
		{"agent-team no ws", commonOpts{agent: "x"}, waitTarget{AgentTeam: "team-a"}, "-agent-team requires"},
		{"team partial direct", commonOpts{team: "team-a", agent: "x"}, waitTarget{}, "requires both -ws and -agent"},
		{"no-auth no team", commonOpts{ws: "wa", agent: "x"}, waitTarget{}, "-agent-team"},
	} {
		if _, err := resolveWaitQuery(ctx, cli, &tc.opts, tc.in); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: expected error containing %q, got %v", tc.name, tc.want, err)
		}
	}
}

// TestWatchSeqWrapper covers S1-S5 for always-on {"seq":N,"envelope":{...}} output.
func TestWatchSeqWrapper(t *testing.T) {
	srv := newFakeStream(t, func(n int, w http.ResponseWriter, r *http.Request) {
		sseOpen(w)
		since := r.URL.Query().Get("since_seq")
		switch since {
		case "0":
			_, _ = w.Write([]byte(sseMsg(1, "other", "c1") + sseMsg(2, "team-b", "c2") + sseMsg(3, "other", "c3") + sseMsg(4, "team-b", "c4")))
		case "2":
			_, _ = w.Write([]byte(sseMsg(3, "other", "c3") + sseMsg(4, "team-b", "c4")))
		}
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	})
	out := captureStdout(t, func() error {
		return cmdWatch(context.Background(), []string{"-url", srv.URL, "-team", "team-b", "-since", "0", "-timeout", "300ms"})
	})
	lines := outLines(out)
	if len(lines) != 2 {
		t.Fatalf("S1/S4: expected 2 wrapped lines, got %d:\n%s", len(lines), out)
	}
	var first, second struct {
		Seq      uint64          `json:"seq"`
		Envelope json.RawMessage `json:"envelope"`
	}
	if err := json.Unmarshal([]byte(lines[0]), &first); err != nil {
		t.Fatalf("S1: decode first: %v", err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &second); err != nil {
		t.Fatalf("S1: decode second: %v", err)
	}
	if first.Seq != 2 || second.Seq != 4 || !strings.Contains(string(first.Envelope), `"e2"`) || !strings.Contains(string(second.Envelope), `"e4"`) {
		t.Fatalf("S1/S4: unexpected wrapped seqs/envelopes: %+v %+v", first, second)
	}
	// S3/S5: resume strictly after emitted seq 2 yields seq 4 only (no gap, no dup).
	resumed := captureStdout(t, func() error {
		return cmdWatch(context.Background(), []string{"-url", srv.URL, "-team", "team-b", "-since", "2", "-timeout", "300ms"})
	})
	rlines := outLines(resumed)
	if len(rlines) != 1 || !strings.Contains(rlines[0], `"seq":4`) || !strings.Contains(rlines[0], `"e4"`) {
		t.Fatalf("S3/S5: expected only seq 4 after -since 2, got:\n%s", resumed)
	}
	// S1: no -with-seq flag exists.
	if err := cmdWatch(context.Background(), []string{"-with-seq"}); err == nil || !strings.Contains(err.Error(), "flag provided but not defined") {
		t.Fatalf("S1: -with-seq flag must not exist, got %v", err)
	}
}

func TestWaitSSEFilter(t *testing.T) {
	q := waitTarget{Team: "team-a"}
	// Cross-team event / pending_review / wrong team are ignored.
	for _, raw := range []string{
		`{"id":"e1","team":"team-b","to_team":"team-a","corr_id":"c_origin","ws":"w","from":"b","kind":"event","state":"idle"}`,
		`{"id":"e2","team":"team-b","to_team":"team-a","corr_id":"c_origin","ws":"w","from":"b","kind":"artifact","state":"pending_review","delivery":"queue"}`,
		`{"id":"e3","team":"team-b","to_team":"team-c","corr_id":"c_origin","ws":"w","from":"b","kind":"response","delivery":"queue"}`,
		`{"id":"e4","team":"team-b","to_team":"team-a","corr_id":"other","ws":"w","from":"b","kind":"response","delivery":"queue"}`,
	} {
		if matchWaitEvent(json.RawMessage(raw), q, "c_origin") {
			t.Fatalf("expected %s not to match", raw)
		}
	}
	// Direct corr_id and reply_to.corr_id both match target team.
	for _, raw := range []string{
		`{"id":"e5","team":"team-b","to_team":"team-a","corr_id":"c_origin","ws":"w","from":"b","kind":"response","delivery":"queue"}`,
		`{"id":"e6","team":"team-b","to_team":"team-a","corr_id":"c_bc","reply_to":{"team":"team-a","corr_id":"c_origin"},"ws":"w","from":"b","kind":"request","delivery":"queue"}`,
	} {
		if !matchWaitEvent(json.RawMessage(raw), q, "c_origin") {
			t.Fatalf("expected %s to match", raw)
		}
	}

	// Reconnects after transient 502 and delivers matching SSE event without touching /api/inbox.
	var (
		mu    sync.Mutex
		calls int
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/inbox" {
			t.Errorf("SSE wait must never pull /api/inbox")
		}
		if r.URL.Path != "/api/stream" {
			http.NotFound(w, r)
			return
		}
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n == 1 {
			http.Error(w, "temporary blip", http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("id: 10\nevent: msg\ndata: {\"id\":\"e1\",\"team\":\"team-b\",\"to_team\":\"team-a\",\"corr_id\":\"other\",\"ws\":\"w\",\"from\":\"b\",\"kind\":\"response\",\"delivery\":\"queue\"}\n\n"))
		_, _ = w.Write([]byte("id: 11\nevent: msg\ndata: {\"id\":\"e2\",\"team\":\"team-b\",\"to_team\":\"team-a\",\"corr_id\":\"want\",\"ws\":\"w\",\"from\":\"b\",\"kind\":\"response\",\"delivery\":\"queue\"}\n\n"))
	}))
	defer ts.Close()

	cli := client.New(ts.URL, "", 2*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	res, err := waitViaSSE(ctx, cli, q, "want", 9)
	if err != nil {
		t.Fatalf("waitViaSSE failed: %v", err)
	}
	if len(res.Messages) != 1 || res.Messages[0].Seq != 11 {
		t.Fatalf("expected seq 11, got %+v", res.Messages)
	}
	mu.Lock()
	defer mu.Unlock()
	if calls < 2 {
		t.Fatalf("expected SSE retry after 502, got %d calls", calls)
	}
}

func TestWaitSinceAgo(t *testing.T) {
	q := waitTarget{Team: "agy-team"}
	now := time.Now().UTC()
	oldRaw := json.RawMessage(`{"id":"e1","ts":"` + now.Add(-10*time.Minute).Format(time.RFC3339Nano) + `","team":"team-a","to_team":"agy-team","corr_id":"c1","ws":"w","from":"a","kind":"response","delivery":"queue"}`)
	newRaw := json.RawMessage(`{"id":"e2","ts":"` + now.Add(-5*time.Second).Format(time.RFC3339Nano) + `","team":"team-a","to_team":"agy-team","corr_id":"c1","ws":"w","from":"a","kind":"response","delivery":"queue"}`)
	minTS := now.Add(-2 * time.Minute)
	if matchWaitEventSince(oldRaw, q, "c1", minTS) {
		t.Fatal("expected event older than -since-ago to be ignored")
	}
	if !matchWaitEventSince(newRaw, q, "c1", minTS) {
		t.Fatal("expected recent event within -since-ago to match immediately")
	}
}

func TestWaitReceivedAt(t *testing.T) {
	q := waitTarget{Team: "agy-team"}
	now := time.Now().UTC()
	minTS := now.Add(-2 * time.Minute)
	frame := func(extra string) json.RawMessage {
		return json.RawMessage(`{"id":"e1",` + extra + `"team":"team-a","to_team":"agy-team","corr_id":"c1","ws":"w","from":"a","kind":"response","delivery":"queue"}`)
	}
	old := `"ts":"` + now.Add(-10*time.Minute).Format(time.RFC3339Nano) + `",`
	fresh := `"received_at":"` + now.Add(-5*time.Second).Format("2006-01-02T15:04:05.000Z") + `",`
	cases := []struct {
		name string
		raw  json.RawMessage
		want bool
	}{
		{"fresh received_at beats skewed ts", frame(old + fresh), true},
		{"absent received_at uses ts", frame(old), false},
		{"invalid received_at uses ts", frame(old + `"received_at":"garbage",`), false},
	}
	for _, c := range cases {
		if got := matchWaitEventSince(c.raw, q, "c1", minTS); got != c.want {
			t.Fatalf("%s: got %v want %v", c.name, got, c.want)
		}
	}
}

func TestProtocolMismatchWarning(t *testing.T) {
	if warn := client.ProtocolMismatchWarning(0); warn != "" {
		t.Fatalf("expected omitted/0 to default to v1 with no warning, got %q", warn)
	}
	if warn := client.ProtocolMismatchWarning(1); warn != "" {
		t.Fatalf("expected matching v1 with no warning, got %q", warn)
	}
	if warn := client.ProtocolMismatchWarning(2); warn == "" {
		t.Fatal("expected warning for mismatched protocol_version=2")
	}
}

// TestWatchHelpDocumentsCursors: the flag help states how -last-n and -since beyond
// last_seq behave, so users do not mistake an empty replay or a reset frame for a bug.
func TestWatchHelpDocumentsCursors(t *testing.T) {
	out := runWithStderrFile(t, func() {
		if err := cmdWatch(context.Background(), []string{"-h"}); err == nil {
			t.Error("watch -h must return flag.ErrHelp")
		}
	})
	for _, want := range []string{"before the token's scope filter", "reset frame"} {
		if !strings.Contains(out, want) {
			t.Fatalf("watch -h missing %q:\n%s", want, out)
		}
	}
}

func TestSendNoReplyFlags(t *testing.T) {
	base := sendFlags{toTeam: "platform-team", delivery: "queue"}
	f := base
	f.noReply = true
	env, err := buildSendEnvelope("frontend-squad", "web_ui", "pi_fe", "fyi", f)
	if err != nil || !env.NoReply || env.ReplyRequired {
		t.Fatalf("-no-reply: %+v err=%v", env, err)
	}
	f = base
	f.replyReq = true
	env, err = buildSendEnvelope("frontend-squad", "web_ui", "pi_fe", "ask", f)
	if err != nil || env.NoReply || !env.ReplyRequired {
		t.Fatalf("-reply-required: %+v err=%v", env, err)
	}
	f.noReply = true
	env, err = buildSendEnvelope("frontend-squad", "web_ui", "pi_fe", "both", f)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.Validate(); err == nil {
		t.Fatal("both flags must fail envelope validation")
	}
}

func TestReplyRefusesNoReply(t *testing.T) {
	t.Setenv("MSGBUS_NO_REPLY", "1")
	t.Setenv("MSGBUS_EVENT_ID", "evt_nr")
	// The refusal happens before any bridge call, so no URL or token is needed.
	err := cmdReply(context.Background(), []string{"-url", "http://127.0.0.1:1", "thanks"})
	if err == nil || !strings.Contains(err.Error(), "no_reply") {
		t.Fatalf("reply to a no_reply message must be refused, got %v", err)
	}
	raw := `{"id":"evt_nr","team":"t","ws":"w","from":"p","no_reply":true}`
	t.Setenv("MSGBUS_NO_REPLY", "")
	orig, err := loadReplyOrigin(replyFlags{readStdin: true}, strings.NewReader(raw))
	if err != nil || !orig.NoReply {
		t.Fatalf("-stdin envelope must carry no_reply: %+v err=%v", orig, err)
	}
}

func TestVersionFlagAlias(t *testing.T) {
	for _, arg := range []string{"-v", "--version", "-version", "version"} {
		if got := subcommandAlias(arg); got != "version" {
			t.Fatalf("%s -> %q", arg, got)
		}
	}
	if subcommandAlias("send") != "send" {
		t.Fatal("other subcommands must pass through")
	}
}

// TestWaitHeartbeatRetriesEOF: a connection the server drops before answering (a closed
// keep-alive) is retried once; a server that keeps dropping is retried no more than once.
func TestWaitHeartbeatRetriesEOF(t *testing.T) {
	var calls atomic.Int32
	dropFirst := func(n int32) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if calls.Add(1) <= n {
				conn, _, err := w.(http.Hijacker).Hijack()
				if err == nil {
					_ = conn.Close()
				}
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"id":"evt_hb","subject":"s","seq":1}`)
		})
	}
	q := waitTarget{AgentTeam: "team-a", WS: "ws", Agent: "agent"}
	for _, tc := range []struct {
		name  string
		drops int32
		want  bool
		calls int32
	}{
		{"one drop is retried", 1, true, 2},
		{"persistent drops stop after one retry", 5, true, 2}, // transient: the loop keeps running
	} {
		calls.Store(0)
		ts := httptest.NewServer(dropFirst(tc.drops))
		var out strings.Builder
		got := sendWaitHeartbeat(context.Background(), client.New(ts.URL, "", 2*time.Second), q, &out)
		ts.Close()
		if got != tc.want || calls.Load() != tc.calls {
			t.Fatalf("%s: ok=%v calls=%d, want ok=%v calls=%d (stderr %q)", tc.name, got, calls.Load(), tc.want, tc.calls, out.String())
		}
	}
}
