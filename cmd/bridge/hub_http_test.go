package main

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
	"github.com/gucliti/nervebus/internal/testutil"
)

// TestNoAuthHubDenied: with token auth off every /hub/* route, stats included,
// answers 403 with the auth-required message. No synthetic identity is derived.
func TestNoAuthHubDenied(t *testing.T) {
	t.Parallel()
	h := (&Server{auth: NewDisabledAuth()}).newHandler(nil)
	for _, rt := range []struct{ method, path string }{
		{http.MethodPost, "/hub/join"},
		{http.MethodPost, "/hub/leave"},
		{http.MethodGet, "/hub/agent"},
		{http.MethodPost, "/hub/ack"},
		{http.MethodGet, "/hub/stats"},
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(rt.method, rt.path, nil))
		if rec.Code != http.StatusForbidden {
			t.Fatalf("%s %s = %d, want 403", rt.method, rt.path, rec.Code)
		}
		var body struct {
			Error string `json:"error"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || body.Error != hubAuthRequiredMessage {
			t.Fatalf("%s %s body = %q (%v), want %q", rt.method, rt.path, rec.Body.String(), err, hubAuthRequiredMessage)
		}
	}
}

func TestHubJoinAuthCap(t *testing.T) {
	t.Parallel()
	tokens, agents := makeHubTokens([]string{"team-a"}, 51)
	st := startHubTest(t, hubTestOpts{tokens: tokens, agents: agents, durable: "hub-join"})

	// Auth: no token -> 401; operator -> 403 (join requires an agent identity).
	if resp := doJSONReq(t, http.MethodPost, st.ts.URL+"/hub/join", "", ""); resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("no-token join = %d, want 401", resp.StatusCode)
	} else {
		_ = resp.Body.Close()
	}
	if resp := doJSONReq(t, http.MethodPost, st.ts.URL+"/hub/join", "tok-op", ""); resp.StatusCode != http.StatusForbidden {
		t.Fatalf("operator join = %d, want 403", resp.StatusCode)
	} else {
		_ = resp.Body.Close()
	}
	// An unjoined agent cannot open a stream.
	if resp := doJSONReq(t, http.MethodGet, st.ts.URL+"/hub/agent", agents[50].token, ""); resp.StatusCode != http.StatusForbidden {
		t.Fatalf("unjoined agent stream = %d, want 403", resp.StatusCode)
	} else {
		_ = resp.Body.Close()
	}

	ctx := context.Background()
	for i := 0; i < 50; i++ {
		cli := client.New(st.ts.URL, agents[i].token, 2*time.Second)
		if err := cli.HubJoin(ctx); err != nil {
			t.Fatalf("join %d: %v", i, err)
		}
	}
	// Rejoin is idempotent and does not consume another slot.
	if err := client.New(st.ts.URL, agents[0].token, 2*time.Second).HubJoin(ctx); err != nil {
		t.Fatalf("rejoin: %v", err)
	}
	// 51st agent is over the per-team cap.
	resp := doJSONReq(t, http.MethodPost, st.ts.URL+"/hub/join", agents[50].token, "")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("over-cap join = %d, want 400", resp.StatusCode)
	}
	_ = resp.Body.Close()

	stats := expectJSON(t, http.MethodGet, st.ts.URL+"/hub/stats", "tok-op", http.StatusOK)
	var sm struct {
		Joined int `json:"joined"`
		Max    int `json:"max_joined_seen"`
	}
	if err := json.Unmarshal(stats, &sm); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	if sm.Joined != 50 || sm.Max != 50 {
		t.Fatalf("stats joined/max = %d/%d, want 50/50", sm.Joined, sm.Max)
	}

	// Leave releases a slot for the waiting agent.
	if err := client.New(st.ts.URL, agents[0].token, 2*time.Second).HubLeave(ctx); err != nil {
		t.Fatalf("leave: %v", err)
	}
	if err := client.New(st.ts.URL, agents[50].token, 2*time.Second).HubJoin(ctx); err != nil {
		t.Fatalf("join after leave: %v", err)
	}
}

func TestHubCapsConfigurable(t *testing.T) {
	t.Parallel()
	tokens, agents := makeHubTokens([]string{"team-x"}, 2)
	st := startHubTest(t, hubTestOpts{
		tokens: tokens, agents: agents, teamCap: 2, broadcastRate: 2, durable: "hub-caps",
	})
	// One gen0 heartbeat bootstrap occupies a slot in the shared presence/lease registry.
	expectStatus(t, http.MethodPost, st.ts.URL+"/api/events", "tok-op",
		`{"id":"evt_hb_seed","team":"team-x","ws":"ws","from":"pi_hb","kind":"event","event_type":"heartbeat","state":"idle","summary":"hb"}`, http.StatusAccepted)

	ctx := context.Background()
	if err := client.New(st.ts.URL, agents[0].token, 2*time.Second).HubJoin(ctx); err != nil {
		t.Fatalf("first hub join: %v", err)
	}
	statsBody := expectJSON(t, http.MethodGet, st.ts.URL+"/hub/stats", "tok-op", http.StatusOK)
	var mixed struct {
		Joined int `json:"joined"`
	}
	if err := json.Unmarshal(statsBody, &mixed); err != nil || mixed.Joined != 2 {
		t.Fatalf("mixed hb+hub joined = %d (err=%v), want 2", mixed.Joined, err)
	}
	if err := client.New(st.ts.URL, agents[1].token, 2*time.Second).HubJoin(ctx); err == nil {
		t.Fatal("second hub join must exceed the configured mixed hb+hub cap of 2")
	}
	expectStatus(t, http.MethodPost, st.ts.URL+"/api/events", "tok-op",
		`{"id":"evt_hb_over","team":"team-x","ws":"ws","from":"pi_hb_2","kind":"event","event_type":"heartbeat","state":"idle","summary":"hb over"}`, http.StatusBadRequest)
	// Configured broadcast rate is 2/s (unit-level call avoids HTTP timing noise).
	for i := 0; i < 2; i++ {
		if !st.hub.allowBroadcast("team-y") {
			t.Fatalf("broadcast %d unexpectedly rejected", i)
		}
	}
	if st.hub.allowBroadcast("team-y") {
		t.Fatal("third broadcast must exceed the configured rate of 2/s")
	}
}

func TestHubRoutingAndAck(t *testing.T) {
	t.Parallel()
	tokens, agents := makeHubTokens([]string{"team-b", "team-q"}, 2)
	st := startHubTest(t, hubTestOpts{tokens: tokens, agents: agents, durable: "hub-routing"})
	b0 := openHubStream(t, st.ts.URL, agents[0].token)
	b1 := openHubStream(t, st.ts.URL, agents[1].token)
	q0 := openHubStream(t, st.ts.URL, agents[2].token)
	op := client.New(st.ts.URL, "tok-op", 2*time.Second)
	ctx := context.Background()
	pub := func(env *bus.Envelope) {
		t.Helper()
		if _, err := op.PublishEvent(ctx, env); err != nil {
			t.Fatalf("publish %s: %v", env.ID, err)
		}
	}
	pub(&bus.Envelope{ID: "evt_b1", Team: "team-b", ToTeam: "team-b", WS: "ws", From: "pi", Kind: bus.KindRequest, Delivery: bus.DeliveryBroadcast, Summary: "b"})
	pub(&bus.Envelope{ID: "evt_d1", Team: "team-b", ToTeam: "team-b", ToWS: "ws", To: "a0", WS: "ws", From: "pi", Kind: bus.KindRequest, Delivery: bus.DeliveryDirect, Summary: "d"})
	pub(&bus.Envelope{ID: "evt_q1", Team: "team-q", ToTeam: "team-q", WS: "ws", From: "pi", Kind: bus.KindRequest, Delivery: bus.DeliveryQueue, Summary: "q1"})
	pub(&bus.Envelope{ID: "evt_q2", Team: "team-q", ToTeam: "team-q", WS: "ws", From: "pi", Kind: bus.KindRequest, Delivery: bus.DeliveryQueue, Summary: "q2"})

	seenB0 := map[string]string{}
	for i := 0; i < 2; i++ {
		f := nextHubFrame(t, b0, 5*time.Second)
		env := frameEnvelope(t, f)
		if f.Replay || f.Reassigned || f.Sent == "" {
			t.Fatalf("unexpected flags on %s: %+v", env.ID, f)
		}
		seenB0[env.ID] = f.Kind
	}
	if seenB0["evt_b1"] != "b" || seenB0["evt_d1"] != "d" || len(seenB0) != 2 {
		t.Fatalf("b0 frames = %v, want broadcast+direct", seenB0)
	}
	f := nextHubFrame(t, b1, 5*time.Second)
	env := frameEnvelope(t, f)
	if env.ID != "evt_b1" || f.Kind != "b" {
		t.Fatalf("b1 frame = %s/%s, want evt_b1/b", env.ID, f.Kind)
	}
	qse := map[string]bool{}
	qids := make([]string, 0, 2)
	for i := 0; i < 2; i++ {
		f := nextHubFrame(t, q0, 5*time.Second)
		env := frameEnvelope(t, f)
		if f.Kind != "q" {
			t.Fatalf("queue frame kind = %q", f.Kind)
		}
		qse[env.ID] = true
		qids = append(qids, env.ID)
	}
	if !qse["evt_q1"] || !qse["evt_q2"] {
		t.Fatalf("queue frames = %v", qse)
	}
	applied, err := q0.st.Ack(ctx, api.AgentAckBatch(qids))
	if err != nil {
		t.Fatalf("batch ack: %v", err)
	}
	if len(applied) != 2 {
		t.Fatalf("batch ack applied = %v, want 2 IDs", applied)
	}
	// Broadcast frames are fanout-only (no pending/ownership ledger); /hub/ack must
	// accept the request but omit broadcast IDs from Applied.
	broadcastApplied, err := b0.st.Ack(ctx, api.AgentAckBatch([]string{"evt_b1"}))
	if err != nil {
		t.Fatalf("broadcast ack request: %v", err)
	}
	if len(broadcastApplied) != 0 {
		t.Fatalf("broadcast ack applied = %v, want no IDs", broadcastApplied)
	}
}

func reviewStatus(t *testing.T, baseURL, token, id string) string {
	t.Helper()
	body := expectJSON(t, http.MethodGet, baseURL+"/api/reviews", token, http.StatusOK)
	var resp api.ReviewsResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatalf("decode reviews: %v", err)
	}
	for _, item := range resp.Reviews {
		if item.DraftID == id {
			return item.Status
		}
	}
	return ""
}

func TestBroadcastReviewCap(t *testing.T) {
	t.Parallel()
	op := "tok-op"
	tokens, agents := makeHubTokens([]string{"team-a"}, 1)
	st := startHubTest(t, hubTestOpts{tokens: tokens, agents: agents, durable: "hub-funnel"})
	cli := client.New(st.ts.URL, op, 2*time.Second)
	ctx := context.Background()

	// 10 accepted broadcasts, then 429; direct/queue are exempt.
	for i := 0; i < 10; i++ {
		env := &bus.Envelope{ID: "evt_burst_" + string(rune('a'+i)), Team: "team-a", ToTeam: "team-a", WS: "ws", From: "pi", Kind: bus.KindRequest, Delivery: bus.DeliveryBroadcast, Summary: "burst"}
		if _, err := cli.PublishEvent(ctx, env); err != nil {
			t.Fatalf("broadcast %d: %v", i, err)
		}
	}
	st.hub.bcastMu.Lock()
	st.hub.bcastBuckets["team-a"].tokens = -5 // keep the bucket exhausted even on a slow race run
	st.hub.bcastMu.Unlock()
	if _, err := cli.PublishEvent(ctx, &bus.Envelope{ID: "evt_burst_over", Team: "team-a", ToTeam: "team-a", WS: "ws", From: "pi", Kind: bus.KindRequest, Delivery: bus.DeliveryBroadcast, Summary: "over"}); err == nil {
		t.Fatal("11th broadcast must be rate limited")
	} else if !strings.Contains(err.Error(), "429") {
		t.Fatalf("11th broadcast error = %v, want 429", err)
	}
	for i := 0; i < 3; i++ {
		if _, err := cli.PublishEvent(ctx, &bus.Envelope{ID: "evt_direct_exempt_" + string(rune('a'+i)), Team: "team-a", ToTeam: "team-a", ToWS: "ws", To: "a0", WS: "ws", From: "pi", Kind: bus.KindRequest, Delivery: bus.DeliveryDirect, Summary: "direct"}); err != nil {
			t.Fatalf("direct %d should be exempt: %v", i, err)
		}
		if _, err := cli.PublishEvent(ctx, &bus.Envelope{ID: "evt_queue_exempt_" + string(rune('a'+i)), Team: "team-a", ToTeam: "team-a", WS: "ws", From: "pi", Kind: bus.KindRequest, Delivery: bus.DeliveryQueue, Summary: "queue"}); err != nil {
			t.Fatalf("queue %d should be exempt: %v", i, err)
		}
	}

	// Approve under cap succeeds.
	expectStatus(t, http.MethodPost, st.ts.URL+"/api/events", op,
		`{"id":"evt_rev_ok","team":"team-a","to_team":"team-r","ws":"ws","from":"pi","kind":"artifact","artifact_type":"spec","state":"pending_review","delivery":"broadcast","summary":"draft"}`, http.StatusAccepted)
	expectStatus(t, http.MethodPost, st.ts.URL+"/api/reviews/evt_rev_ok/approve", op, `{}`, http.StatusAccepted)
	if got := reviewStatus(t, st.ts.URL, op, "evt_rev_ok"); got != "approved" {
		t.Fatalf("rev_ok status = %q, want approved", got)
	}

	// Over cap: approval is rejected BEFORE the review decision claim; state stays pending.
	expectStatus(t, http.MethodPost, st.ts.URL+"/api/events", op,
		`{"id":"evt_rev_over","team":"team-a","to_team":"team-r2","ws":"ws","from":"pi","kind":"artifact","artifact_type":"spec","state":"pending_review","delivery":"broadcast","summary":"draft"}`, http.StatusAccepted)
	for i := 0; i < 10; i++ {
		st.hub.allowBroadcast("team-r2")
	}
	expectStatus(t, http.MethodPost, st.ts.URL+"/api/reviews/evt_rev_over/approve", op, `{}`, http.StatusTooManyRequests)
	if got := reviewStatus(t, st.ts.URL, op, "evt_rev_over"); got != "pending" {
		t.Fatalf("rev_over status after 429 = %q, want pending", got)
	}
	// Reject is direct and succeeds while the broadcast bucket is empty.
	expectStatus(t, http.MethodPost, st.ts.URL+"/api/events", op,
		`{"id":"evt_rev_rej","team":"team-a","to_team":"team-r2","ws":"ws","from":"pi","kind":"artifact","artifact_type":"spec","state":"pending_review","delivery":"broadcast","summary":"draft"}`, http.StatusAccepted)
	expectStatus(t, http.MethodPost, st.ts.URL+"/api/reviews/evt_rev_rej/reject", op, `{"feedback":"no"}`, http.StatusAccepted)
	if got := reviewStatus(t, st.ts.URL, op, "evt_rev_rej"); got != "rejected" {
		t.Fatalf("rev_rej status = %q, want rejected", got)
	}
	time.Sleep(150 * time.Millisecond)
	expectStatus(t, http.MethodPost, st.ts.URL+"/api/reviews/evt_rev_over/approve", op, `{}`, http.StatusAccepted)
	if got := reviewStatus(t, st.ts.URL, op, "evt_rev_over"); got != "approved" {
		t.Fatalf("rev_over status after retry = %q, want approved", got)
	}
}

// TestHubStreamLogs verifies that join, leave, stream open and stream close are
// all logged in structured form without exposing tokens or free text.
func TestHubStreamLogs(t *testing.T) {
	tokens, agents := makeHubTokens([]string{"team-log"}, 3)
	st := startHubTest(t, hubTestOpts{tokens: tokens, agents: agents, durable: "hub-log", teamCap: 3})

	logFile, err := os.CreateTemp(t.TempDir(), "hub-log-*")
	if err != nil {
		t.Fatalf("create log file: %v", err)
	}
	useBridgeLog(t, logFile, logFormatText, "info")
	defer func() { _ = logFile.Close() }()
	readLog := func() string {
		data, rerr := os.ReadFile(logFile.Name())
		if rerr != nil {
			return ""
		}
		return string(data)
	}
	var offset int64
	since := func() string {
		text := readLog()
		if offset >= int64(len(text)) {
			return ""
		}
		return text[offset:]
	}
	mark := func() { offset = int64(len(readLog())) }

	ctx := context.Background()
	a0 := agents[0]
	closedBefore := map[string]int{}
	for _, reason := range []string{"client_closed", "replaced", "left"} {
		closedBefore[reason] = hubClosedCount(t, st.ts.URL, reason)
	}
	waitClosed := func(reason string) {
		t.Helper()
		testutil.WaitUntil(t, 2*time.Second, "closed counter "+reason, func() bool {
			return hubClosedCount(t, st.ts.URL, reason) == closedBefore[reason]+1
		})
	}

	// --- join succeeds ---
	mark()
	if err := client.New(st.ts.URL, a0.token, 2*time.Second).HubJoin(ctx); err != nil {
		t.Fatalf("join: %v", err)
	}
	joinLog := since()
	want := "msg=hub.join service=bus-bridge team=" + a0.team + " ws=" + a0.ws + " agent=" + a0.name
	if !strings.Contains(joinLog, want) {
		t.Fatalf("join log missing %q; got: %s", want, joinLog)
	}

	// --- over-cap join is rejected ---
	// join all remaining agents first
	for _, ag := range agents[1:] {
		if err := client.New(st.ts.URL, ag.token, 2*time.Second).HubJoin(ctx); err != nil {
			t.Fatalf("join agent %s: %v", ag.name, err)
		}
	}
	// add one more (over cap)
	extraTokens, extraAgents := makeHubTokens([]string{"team-log"}, 1)
	extraAgents[0].name = "extra0"
	extraTokens["tok-extra"] = Principal{Token: "tok-extra", Name: "extra0", Team: "team-log", Role: RoleAgent, AllowedWorkspaces: []string{"ws"}}
	st.srv.auth = newAuthStore(mergeTokens(tokens, extraTokens))
	mark()
	resp, err := doHTTPReq(t, http.MethodPost, st.ts.URL+"/hub/join", "tok-extra", "")
	if err != nil {
		t.Fatalf("over-cap join request: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("over-cap join status = %d, want 400", resp.StatusCode)
	}
	rejLog := since()
	if !strings.Contains(rejLog, "msg=hub.join_rejected") || !strings.Contains(rejLog, "code=400") {
		t.Fatalf("rejected join log missing; got: %s", rejLog)
	}

	// --- stream open and client_closed ---
	mark()
	sctx, cancel := context.WithCancel(ctx)
	cli0 := client.New(st.ts.URL, a0.token, 2*time.Second)
	stream0, err := cli0.OpenAgentStream(sctx)
	if err != nil {
		cancel()
		t.Fatalf("open stream: %v", err)
	}
	// wait for open log
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !strings.Contains(since(), "msg=hub.stream_open") {
		time.Sleep(10 * time.Millisecond)
	}
	openLog := since()
	if !strings.Contains(openLog, "msg=hub.stream_open service=bus-bridge team="+a0.team+" ws="+a0.ws+" agent="+a0.name) {
		t.Fatalf("stream open log missing; got: %s", openLog)
	}
	cancel() // closes the client side → reason=client_closed
	_ = stream0.Close()
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !strings.Contains(since(), "msg=hub.stream_close") {
		time.Sleep(10 * time.Millisecond)
	}
	closeLog := since()
	if !strings.Contains(closeLog, "msg=hub.stream_close") {
		t.Fatalf("stream close log missing; got: %s", closeLog)
	}
	waitClosed("client_closed")

	// --- second stream replaces the first ---
	mark()
	sctx1, cancel1 := context.WithCancel(ctx)
	defer cancel1()
	stream1, err := cli0.OpenAgentStream(sctx1)
	if err != nil {
		t.Fatalf("open stream1: %v", err)
	}
	defer stream1.Close()
	// Open a second stream for the same identity: should log reason=replaced for stream1.
	sctx2, cancel2 := context.WithCancel(ctx)
	defer cancel2()
	stream2, err := cli0.OpenAgentStream(sctx2)
	if err != nil {
		t.Fatalf("open stream2: %v", err)
	}
	defer stream2.Close()
	deadline = time.Now().Add(2 * time.Second)
	closeLine := "msg=hub.stream_close service=bus-bridge team=" + a0.team + " ws=" + a0.ws + " agent=" + a0.name
	hasCloseReason := func(text, reason string) bool {
		for _, line := range strings.Split(text, "\n") {
			if strings.Contains(line, closeLine) && strings.HasSuffix(line, " reason="+reason) {
				return true
			}
		}
		return false
	}
	for time.Now().Before(deadline) && !hasCloseReason(since(), "replaced") {
		time.Sleep(10 * time.Millisecond)
	}
	repLog := since()
	if !hasCloseReason(repLog, "replaced") {
		t.Fatalf("replaced log missing; got: %s", repLog)
	}
	waitClosed("replaced")

	// --- leave logs and closes stream, reason=left ---
	mark()
	if err := cli0.HubLeave(ctx); err != nil {
		t.Fatalf("leave: %v", err)
	}
	leaveLog := since()
	if !strings.Contains(leaveLog, "msg=hub.leave service=bus-bridge team="+a0.team+" ws="+a0.ws+" agent="+a0.name) {
		t.Fatalf("leave log missing; got: %s", leaveLog)
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !hasCloseReason(since(), "left") {
		time.Sleep(10 * time.Millisecond)
	}
	leftLog := since()
	if !hasCloseReason(leftLog, "left") {
		t.Fatalf("leave stream close (reason=left) missing; got: %s", leftLog)
	}
	waitClosed("left")

	// connected drops to 0 after leave closes the stream
	testutil.WaitUntil(t, 2*time.Second, "hub connected 0", func() bool {
		_, connected := hubStatsCounts(t, st.ts.URL)
		return connected == 0
	})
}

// hubClosedCount reads nervebus_hub_stream_closed_total{reason} from a /metrics scrape.
func hubClosedCount(t *testing.T, baseURL, reason string) int {
	t.Helper()
	prefix := `nervebus_hub_stream_closed_total{reason="` + reason + `"} `
	for _, line := range strings.Split(scrapeMetrics(t, baseURL, "tok-op"), "\n") {
		if rest, ok := strings.CutPrefix(line, prefix); ok {
			n, err := strconv.Atoi(strings.TrimSpace(rest))
			if err != nil {
				t.Fatalf("parse %q: %v", line, err)
			}
			return n
		}
	}
	t.Fatalf("series for reason=%s missing from /metrics", reason)
	return 0
}

// failConn is a net.Conn whose writes always fail, standing in for a peer that
// vanished before the hub's first flush.
type failConn struct{ net.Conn }

func (failConn) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

type hijackRecorder struct {
	*httptest.ResponseRecorder
	conn net.Conn
}

func (h hijackRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return h.conn, bufio.NewReadWriter(bufio.NewReader(h.conn), bufio.NewWriter(h.conn)), nil
}

// TestHubFlushFailLog verifies that a stream that fails its
// initial flush still emits a matching close line with reason=write_error.
func TestHubFlushFailLog(t *testing.T) {
	tokens, agents := makeHubTokens([]string{"team-wf"}, 1)
	st := startHubTest(t, hubTestOpts{tokens: tokens, agents: agents, durable: "hub-wf", teamCap: 1})
	a0 := agents[0]

	logFile, err := os.CreateTemp(t.TempDir(), "hub-wf-log-*")
	if err != nil {
		t.Fatalf("create log file: %v", err)
	}
	useBridgeLog(t, logFile, logFormatText, "info")
	defer func() { _ = logFile.Close() }()

	c1, c2 := net.Pipe()
	defer c2.Close()
	defer c1.Close()
	rec := hijackRecorder{ResponseRecorder: httptest.NewRecorder(), conn: failConn{c1}}
	st.hub.serveAgent(rec, httptest.NewRequest(http.MethodGet, "/hub/agent", nil), a0.team, a0.ws, a0.name, nil)

	prefix := "msg=hub.stream_open service=bus-bridge team=" + a0.team + " ws=" + a0.ws + " agent=" + a0.name
	want := "msg=hub.stream_close service=bus-bridge team=" + a0.team + " ws=" + a0.ws + " agent=" + a0.name
	raw, err := os.ReadFile(logFile.Name())
	if err != nil {
		t.Fatalf("read log file: %v", err)
	}
	got := string(raw)
	if !strings.Contains(got, prefix) {
		t.Fatalf("stream open log missing; got: %s", got)
	}
	found := false
	for _, line := range strings.Split(got, "\n") {
		if strings.Contains(line, want) && strings.HasSuffix(line, " reason=write_error") {
			found = true
		}
	}
	if !found {
		t.Fatalf("close log with reason=write_error missing; got: %s", got)
	}
	if n := hubClosedCount(t, st.ts.URL, "write_error"); n != 1 {
		t.Fatalf("write_error counter = %d, want 1", n)
	}
}

func mergeTokens(a, b map[string]Principal) map[string]Principal {
	out := make(map[string]Principal, len(a)+len(b))
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		out[k] = v
	}
	return out
}

func doHTTPReq(t *testing.T, method, url, token, body string) (*http.Response, error) {
	t.Helper()
	var reqBody io.Reader
	if body != "" {
		reqBody = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, url, reqBody)
	if err != nil {
		return nil, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set("Content-Type", "application/json")
	return http.DefaultClient.Do(req)
}

type rawHubStream struct {
	body io.ReadCloser
	rd   *bufio.Reader
}

func openRawHubStream(t *testing.T, baseURL, token string) *rawHubStream {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/hub/agent", nil)
	if err != nil {
		cancel()
		t.Fatalf("new raw hub stream request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		cancel()
		t.Fatalf("open raw hub stream: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		cancel()
		_ = resp.Body.Close()
		t.Fatalf("open raw hub stream status = %d", resp.StatusCode)
	}
	s := &rawHubStream{body: resp.Body, rd: bufio.NewReader(resp.Body)}
	t.Cleanup(func() {
		cancel()
		_ = resp.Body.Close()
	})
	return s
}

func (s *rawHubStream) readLine(t *testing.T, timeout time.Duration) string {
	t.Helper()
	timer := time.AfterFunc(timeout, func() {
		_ = s.body.Close()
	})
	defer timer.Stop()
	line, err := s.rd.ReadString('\n')
	if err != nil {
		t.Fatalf("read raw hub stream: %v", err)
	}
	return line
}

func hubStatsCounts(t *testing.T, baseURL string) (joined, connected int) {
	t.Helper()
	body := expectJSON(t, http.MethodGet, baseURL+"/hub/stats", "tok-op", http.StatusOK)
	var sm struct {
		Joined    int `json:"joined"`
		Connected int `json:"connected"`
	}
	if err := json.Unmarshal(body, &sm); err != nil {
		t.Fatalf("decode hub stats: %v", err)
	}
	return sm.Joined, sm.Connected
}

func publishDirect(t *testing.T, baseURL, id, team, to string) {
	t.Helper()
	op := client.New(baseURL, "tok-op", 2*time.Second)
	_, err := op.PublishEvent(context.Background(), &bus.Envelope{
		ID: id, Team: team, ToTeam: team, ToWS: "ws", To: to, WS: "ws", From: "pi",
		Kind: bus.KindRequest, Delivery: bus.DeliveryDirect, Summary: id,
	})
	if err != nil {
		t.Fatalf("publish %s: %v", id, err)
	}
}

func TestHubKeepaliveOrder(t *testing.T) {
	t.Parallel()
	tokens, agents := makeHubTokens([]string{"team-ka"}, 1)
	st := startHubTest(t, hubTestOpts{
		tokens: tokens, agents: agents, durable: "hub-keepalive", keepalive: 300 * time.Millisecond,
	})
	ctx := context.Background()
	a0 := agents[0]
	if err := client.New(st.ts.URL, a0.token, 2*time.Second).HubJoin(ctx); err != nil {
		t.Fatalf("join: %v", err)
	}
	raw := openRawHubStream(t, st.ts.URL, a0.token)
	publishDirect(t, st.ts.URL, "evt_ka_1", a0.team, a0.name)
	for {
		line := raw.readLine(t, 3*time.Second)
		if strings.Contains(line, `"id":"evt_ka_1"`) {
			break
		}
		if line != "\n" {
			t.Fatalf("unexpected line before evt_ka_1: %q", line)
		}
	}
	for {
		line := raw.readLine(t, 3*time.Second)
		if line == "\n" {
			break
		}
		t.Fatalf("unexpected frame before keepalive: %q", line)
	}
	publishDirect(t, st.ts.URL, "evt_ka_2", a0.team, a0.name)
	for {
		line := raw.readLine(t, 3*time.Second)
		if strings.Contains(line, `"id":"evt_ka_2"`) {
			break
		}
		if line != "\n" {
			t.Fatalf("unexpected line before evt_ka_2: %q", line)
		}
	}
}

func TestHubClientClose(t *testing.T) {
	t.Parallel()
	tokens, agents := makeHubTokens([]string{"team-cc"}, 1)
	st := startHubTest(t, hubTestOpts{
		tokens: tokens, agents: agents, durable: "hub-client-close", keepalive: time.Hour,
	})
	ctx := context.Background()
	a0 := agents[0]
	cli := client.New(st.ts.URL, a0.token, 2*time.Second)
	if err := cli.HubJoin(ctx); err != nil {
		t.Fatalf("join: %v", err)
	}
	sctx, cancel := context.WithCancel(context.Background())
	stream, err := cli.OpenAgentStream(sctx)
	if err != nil {
		cancel()
		t.Fatalf("open stream: %v", err)
	}
	testutil.WaitUntil(t, 3*time.Second, "hub connected 1", func() bool {
		_, connected := hubStatsCounts(t, st.ts.URL)
		return connected == 1
	})
	cancel()
	_ = stream.Close()
	testutil.WaitUntil(t, 3*time.Second, "hub connected 0", func() bool {
		_, connected := hubStatsCounts(t, st.ts.URL)
		return connected == 0
	})
}

func TestHubLeaveClose(t *testing.T) {
	t.Parallel()
	tokens, agents := makeHubTokens([]string{"team-lv"}, 1)
	st := startHubTest(t, hubTestOpts{
		tokens: tokens, agents: agents, durable: "hub-leave-stream", keepalive: time.Hour,
	})
	ctx := context.Background()
	a0 := agents[0]
	cli := client.New(st.ts.URL, a0.token, 2*time.Second)
	if err := cli.HubJoin(ctx); err != nil {
		t.Fatalf("join: %v", err)
	}
	sctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := cli.OpenAgentStream(sctx)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	defer stream.Close()
	testutil.WaitUntil(t, 3*time.Second, "hub connected 1", func() bool {
		_, connected := hubStatsCounts(t, st.ts.URL)
		return connected == 1
	})
	ended := make(chan error, 1)
	go func() {
		_, err := stream.Next()
		ended <- err
	}()
	if err := cli.HubLeave(ctx); err != nil {
		t.Fatalf("leave: %v", err)
	}
	select {
	case err := <-ended:
		if err == nil {
			t.Fatal("stream returned a frame after leave, want end")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not end after /hub/leave")
	}
	testutil.WaitUntil(t, 3*time.Second, "hub connected 0", func() bool {
		_, connected := hubStatsCounts(t, st.ts.URL)
		return connected == 0
	})
}
