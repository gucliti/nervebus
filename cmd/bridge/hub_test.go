package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
	"github.com/gucliti/nervebus/internal/testutil"
	"github.com/nats-io/nats.go/jetstream"
)

type hubAgentInfo struct {
	token, team, ws, name string
}

func makeHubTokens(teams []string, perTeam int) (map[string]Principal, []hubAgentInfo) {
	tokens := map[string]Principal{
		"tok-op": {Token: "tok-op", Name: "human_op", Role: RoleOperator, Team: "team-a", AllowedWorkspaces: []string{"*"}},
	}
	agents := make([]hubAgentInfo, 0, len(teams)*perTeam)
	for _, team := range teams {
		for i := 0; i < perTeam; i++ {
			name := fmt.Sprintf("a%d", i)
			token := fmt.Sprintf("tok-%s-%d", team, i)
			tokens[token] = Principal{Token: token, Name: name, Team: team, Role: RoleAgent, AllowedWorkspaces: []string{"ws"}}
			agents = append(agents, hubAgentInfo{token: token, team: team, ws: "ws", name: name})
		}
	}
	return tokens, agents
}

type hubTestOpts struct {
	natsURL, ledgerPath, checkpointPath, durable string
	tokens                                       map[string]Principal
	agents                                       []hubAgentInfo
	ackWait, goneTimeout, ownerlessNakDelay      time.Duration
	reconnectWait                                time.Duration
	keepalive                                    time.Duration
	teamCap                                      int
	broadcastRate                                float64
}

type hubTestStack struct {
	ts      *httptest.Server
	srv     *Server
	hub     *hub
	agents  []hubAgentInfo
	ledger  string
	ckpt    string
	durable string
}

func startHubTest(t *testing.T, opts hubTestOpts) *hubTestStack {
	t.Helper()
	if opts.tokens == nil {
		opts.tokens, opts.agents = makeHubTokens([]string{"team-a"}, 1)
	}
	if opts.ackWait == 0 {
		opts.ackWait = 500 * time.Millisecond
	}
	if opts.goneTimeout == 0 {
		opts.goneTimeout = time.Second
	}
	if opts.durable == "" {
		opts.durable = "hub"
	}
	dir := t.TempDir()
	if opts.ledgerPath == "" {
		opts.ledgerPath = filepath.Join(dir, "ledger.log")
	}
	if opts.checkpointPath == "" {
		opts.checkpointPath = opts.ledgerPath + ".ckpt"
	}
	hubCfg := hubConfig{
		ledgerPath: opts.ledgerPath, checkpointPath: opts.checkpointPath, durable: opts.durable,
		ackWait: opts.ackWait, goneTimeout: opts.goneTimeout, keepalive: opts.keepalive, qcap: 1024,
		groupWindow: time.Millisecond, fetchMaxWait: 10 * time.Millisecond,
		ownerlessNakDelay: opts.ownerlessNakDelay, reconnectWait: opts.reconnectWait,
		teamCap: opts.teamCap, broadcastRate: opts.broadcastRate,
	}
	ts, srv := startBridgeTestServer(t, testBridgeOpts{natsURL: opts.natsURL, connName: "hub-test", hubConfig: &hubCfg})
	srv.auth = newAuthStore(opts.tokens)
	h := srv.hub
	return &hubTestStack{ts: ts, srv: srv, hub: h, agents: opts.agents, ledger: opts.ledgerPath, ckpt: opts.checkpointPath, durable: opts.durable}
}

type hubStream struct {
	st     *client.AgentStream
	cancel context.CancelFunc
	cli    *client.Client
}

func openHubStream(t *testing.T, baseURL, token string) *hubStream {
	t.Helper()
	cli := client.New(baseURL, token, 2*time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	if err := cli.HubJoin(ctx); err != nil {
		cancel()
		t.Fatalf("hub join: %v", err)
	}
	st, err := cli.OpenAgentStream(ctx)
	if err != nil {
		cancel()
		t.Fatalf("open hub stream: %v", err)
	}
	h := &hubStream{st: st, cancel: cancel, cli: cli}
	t.Cleanup(h.Close)
	return h
}

func (h *hubStream) Close() {
	if h.cancel != nil {
		h.cancel()
		h.cancel = nil
	}
	if h.st != nil {
		_ = h.st.Close()
	}
	if h.cli != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		_ = h.cli.HubLeave(ctx)
		cancel()
		h.cli = nil
	}
}

type hubFrameResult struct {
	frame api.AgentFrame
	err   error
}

func nextHubFrame(t *testing.T, st *hubStream, timeout time.Duration) api.AgentFrame {
	t.Helper()
	ch := make(chan hubFrameResult, 1)
	go func() {
		f, err := st.st.Next()
		ch <- hubFrameResult{frame: f, err: err}
	}()
	select {
	case res := <-ch:
		if res.err != nil {
			t.Fatalf("next hub frame: %v", res.err)
		}
		return res.frame
	case <-time.After(timeout):
		t.Fatalf("timed out waiting for hub frame")
		return api.AgentFrame{}
	}
}

func frameEnvelope(t *testing.T, f api.AgentFrame) bus.Envelope {
	t.Helper()
	var env bus.Envelope
	if err := json.Unmarshal(f.Envelope, &env); err != nil {
		t.Fatalf("decode frame envelope: %v (kind=%s id=%s)", err, f.Kind, f.ID)
	}
	return env
}

func TestHubRenderFrameFields(t *testing.T) {
	raw := []byte(`{"id":"evt_1","team":"team-a","ws":"ws","from":"pi","kind":"request","delivery":"direct","to":"a0","to_ws":"ws","summary":"x"}`)
	it := &item{id: "evt_1", seq: 7, kind: 'd', sent: "2026-01-01T00:00:00Z", raw: raw}
	line := renderLine(it, true, false)
	var f api.AgentFrame
	if err := json.Unmarshal(line, &f); err != nil {
		t.Fatalf("frame is not valid JSON: %v (%s)", err, line)
	}
	if f.Seq != 7 || f.Kind != "d" || f.ID != "evt_1" || f.Sent != it.sent || !f.Replay || f.Reassigned {
		t.Fatalf("unexpected frame: %+v", f)
	}
	if string(f.Envelope) != string(raw) {
		t.Fatalf("envelope mismatch: %s", f.Envelope)
	}
}

func TestHubOrderBarrier(t *testing.T) {
	h := &hub{
		agents: map[string]*agent{}, byTeam: map[string][]*agent{},
		rr:   map[string]*atomic.Uint64{},
		owns: map[string]*ownRec{}, msgs: map[string]jetstream.Msg{},
		msgKind: map[string]byte{}, msgSeq: map[string]uint64{},
		cursors: map[string]uint64{}, left: map[string]bool{}, gone: map[string]time.Time{},
		checkpoints: map[string]uint64{}, bcastBuckets: map[string]*rateBucket{},
	}
	a := h.getOrCreate("team-a.ws.a0", "team-a", "a0")
	a.connected = true
	a.ch = make(chan []byte, 8)
	h.offer(a, &item{id: "evt_1", seq: 1, kind: 'd', line: []byte("one\n")})
	select {
	case got := <-a.ch:
		if string(got) != "one\n" {
			t.Fatalf("first delivery = %q", got)
		}
	default:
		t.Fatal("expected first delivery")
	}
	a.holes[2] = time.Now()
	h.offer(a, &item{id: "evt_3", seq: 3, kind: 'd', line: []byte("three\n")})
	if len(a.held) != 1 {
		t.Fatalf("newer delivery must be held behind hole, held=%d", len(a.held))
	}
	select {
	case got := <-a.ch:
		t.Fatalf("held item delivered early: %q", got)
	default:
	}
	delete(a.holes, 2)
	h.flushHeld(a)
	select {
	case got := <-a.ch:
		if string(got) != "three\n" {
			t.Fatalf("held delivery = %q", got)
		}
	default:
		t.Fatal("expected held delivery after hole cleared")
	}
	if a.lastDelivered != 3 || a.pending["evt_3"] == nil {
		t.Fatalf("unexpected barrier state: last=%d pending=%v", a.lastDelivered, a.pending)
	}
}

func TestHubBroadcastRate(t *testing.T) {
	h := &hub{bcastBuckets: map[string]*rateBucket{}}
	for i := 0; i < 10; i++ {
		if !h.allowBroadcast("team-a") {
			t.Fatalf("broadcast %d unexpectedly rejected", i)
		}
	}
	if h.allowBroadcast("team-a") {
		t.Fatal("11th broadcast in a burst must be rejected")
	}
	time.Sleep(150 * time.Millisecond)
	if !h.allowBroadcast("team-a") {
		t.Fatal("broadcast token did not refill")
	}
}

func TestHubCheckpointRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "checkpoint.json")
	h := &hub{
		agents: map[string]*agent{}, byTeam: map[string][]*agent{},
		rr:          map[string]*atomic.Uint64{},
		checkpoints: map[string]uint64{}, checkpointPath: path,
	}
	a := h.getOrCreate("team-a.ws.a0", "team-a", "a0")
	a.lastDelivered = 42
	h.writeCheckpoint()
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("checkpoint not written: %v", err)
	}
	h2 := &hub{checkpoints: map[string]uint64{}, checkpointPath: path}
	if err := h2.loadCheckpoints(); err != nil {
		t.Fatalf("load checkpoint: %v", err)
	}
	if h2.checkpoints["team-a.ws.a0"] != 42 || !h2.hadCheckpoint {
		t.Fatalf("checkpoint round trip = %v", h2.checkpoints)
	}
}

func TestHubSameOwnerRedelivery(t *testing.T) {
	st := startHubTest(t, hubTestOpts{durable: "hub-same-owner-redeliv", ackWait: 200 * time.Millisecond})
	hs := openHubStream(t, st.ts.URL, st.agents[0].token)
	expectStatus(t, "POST", st.ts.URL+"/api/events", "tok-op",
		`{"id":"evt_redeliv_1","team":"team-a","to_team":"team-a","ws":"ws","from":"human_op","kind":"request","summary":"retry","delivery":"queue"}`, 202)

	f1 := nextHubFrame(t, hs, 3*time.Second)
	if f1.ID != "evt_redeliv_1" || f1.Replay || f1.NumDelivered != 1 {
		t.Fatalf("frame 1 = %+v, want id=evt_redeliv_1 replay=false num_delivered=1", f1)
	}
	// Do not ack or disconnect: hub must re-send full frames on AckWait redelivery.
	f2 := nextHubFrame(t, hs, 3*time.Second)
	if f2.ID != "evt_redeliv_1" || !f2.Replay || f2.NumDelivered != 2 {
		t.Fatalf("frame 2 = %+v, want id=evt_redeliv_1 replay=true num_delivered=2", f2)
	}
	f3 := nextHubFrame(t, hs, 3*time.Second)
	if f3.ID != "evt_redeliv_1" || !f3.Replay || f3.NumDelivered != 3 {
		t.Fatalf("frame 3 = %+v, want id=evt_redeliv_1 replay=true num_delivered=3", f3)
	}
	if st.hub.replays.Load() < 2 {
		t.Fatalf("replays = %d, want >= 2", st.hub.replays.Load())
	}
	if _, err := hs.cli.HubAck(context.Background(), []string{f3.ID}); err != nil {
		t.Fatalf("hub ack: %v", err)
	}
	testutil.WaitUntil(t, 2*time.Second, "acked_queue >= 1 after ack", func() bool {
		return st.hub.ackedQ.Load() >= 1
	})
	ch := make(chan hubFrameResult, 1)
	go func() {
		f, err := hs.st.Next()
		ch <- hubFrameResult{frame: f, err: err}
	}()
	select {
	case res := <-ch:
		t.Fatalf("unexpected frame after ack: %+v (err=%v)", res.frame, res.err)
	case <-time.After(500 * time.Millisecond):
	}
}

func TestHubOwnerlessFairness(t *testing.T) {
	tokens, agents := makeHubTokens([]string{"active-team"}, 1)
	st := startHubTest(t, hubTestOpts{
		tokens: tokens, agents: agents, durable: "hub-fairness", ackWait: 300 * time.Millisecond,
	})
	hs := openHubStream(t, st.ts.URL, agents[0].token)
	ctx := context.Background()
	const filler = 10_000
	for i := 0; i < filler; i++ {
		if _, err := st.srv.js.PublishAsync("agents.inbox.idle-team.request", []byte(`{}`)); err != nil {
			t.Fatalf("publish filler %d: %v", i, err)
		}
	}
	select {
	case <-st.srv.js.PublishAsyncComplete():
	case <-time.After(10 * time.Second):
		t.Fatal("timed out publishing filler backlog")
	}
	testutil.WaitUntil(t, 10*time.Second, "ownerless backlog parked", func() bool {
		return st.hub.naks.Load() >= filler
	})
	naksAtPark := st.hub.naks.Load()

	op := client.New(st.ts.URL, "tok-op", 2*time.Second)
	start := time.Now()
	if _, err := op.PublishEvent(ctx, &bus.Envelope{
		ID: "evt_active_1", Team: "active-team", ToTeam: "active-team", WS: "ws", From: "human_op",
		Kind: bus.KindRequest, Summary: "active", Delivery: bus.DeliveryQueue,
	}); err != nil {
		t.Fatalf("publish active: %v", err)
	}
	f := nextHubFrame(t, hs, 3*time.Second)
	if f.ID != "evt_active_1" {
		t.Fatalf("active frame = %+v, want evt_active_1", f)
	}
	t.Logf("active team delivered in %s with %d filler naks", time.Since(start), naksAtPark)

	time.Sleep(600 * time.Millisecond)
	if got := st.hub.naks.Load(); got != naksAtPark {
		t.Fatalf("ownerless backlog kept NAK-looping: before=%d after=%d", naksAtPark, got)
	}
}

// TestHubDirectNakBounded: direct mail for an agent that never joined must not be
// NAKed every 200ms; it waits for the join, which redrives it at once.
func TestHubDirectNakBounded(t *testing.T) {
	tokens, agents := makeHubTokens([]string{"dn-team"}, 1)
	st := startHubTest(t, hubTestOpts{tokens: tokens, agents: agents, durable: "hub-direct-nak"})
	publishDirect(t, st.ts.URL, "evt_dn_1", "dn-team", agents[0].name)
	testutil.WaitUntil(t, 3*time.Second, "direct mail parked", func() bool { return st.hub.naks.Load() >= 1 })
	time.Sleep(1200 * time.Millisecond) // the old 200ms loop NAKed about 6 times here
	if got := st.hub.naks.Load(); got > 2 {
		t.Fatalf("unconnected direct mail NAKed %d times in ~1.2s, want <= 2", got)
	}

	hs := openHubStream(t, st.ts.URL, agents[0].token)
	f := nextHubFrame(t, hs, 2*time.Second)
	if f.ID != "evt_dn_1" {
		t.Fatalf("delivered %q on join, want evt_dn_1", f.ID)
	}
	if _, err := hs.cli.HubAck(context.Background(), []string{f.ID}); err != nil {
		t.Fatalf("ack: %v", err)
	}
	testutil.WaitUntil(t, 2*time.Second, "direct acked", func() bool { return st.hub.ackedD.Load() >= 1 })
	before := st.hub.naks.Load()
	time.Sleep(400 * time.Millisecond)
	if got, acked := st.hub.naks.Load(), st.hub.ackedD.Load(); got != before || acked != 1 {
		t.Fatalf("after delivery naks %d -> %d, acked=%d; want no further naks and exactly 1 ack", before, got, acked)
	}
}

// TestHoleKeepsTimestamp: re-recording a hole (a redelivery) must not reset its age.
func TestHoleKeepsTimestamp(t *testing.T) {
	a := &agent{holeIDs: map[uint64]string{}}
	(&hub{}).recordHoleLocked(a, 7, "evt_a")
	first := a.holes[7]
	time.Sleep(5 * time.Millisecond)
	(&hub{}).recordHoleLocked(a, 7, "evt_a")
	if !a.holes[7].Equal(first) {
		t.Fatalf("hole timestamp reset: %v -> %v", first, a.holes[7])
	}
	(&hub{}).recordHoleLocked(a, 8, "evt_b")
	if len(a.holes) != 2 || a.holeIDs[8] != "evt_b" || !a.holes[8].After(first) {
		t.Fatalf("a new seq must get its own fresh entry: %v %v", a.holes, a.holeIDs)
	}
}

func TestHubJoinAfterBacklog(t *testing.T) {
	tokens, agents := makeHubTokens([]string{"lazy-team"}, 1)
	st := startHubTest(t, hubTestOpts{
		tokens: tokens, agents: agents, durable: "hub-join-backlog", ackWait: 300 * time.Millisecond,
	})
	op := client.New(st.ts.URL, "tok-op", 2*time.Second)
	ctx := context.Background()
	const count = 600 // spans multiple ownerlessDrainBatch (256) batches
	for i := 0; i < count; i++ {
		if _, err := op.PublishEvent(ctx, &bus.Envelope{
			ID: fmt.Sprintf("evt_lazy_%d", i), Team: "lazy-team", ToTeam: "lazy-team", WS: "ws", From: "human_op",
			Kind: bus.KindRequest, Summary: "queued", Delivery: bus.DeliveryQueue,
		}); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	testutil.WaitUntil(t, 10*time.Second, "lazy backlog parked", func() bool {
		return st.hub.naks.Load() >= count
	})
	hs := openHubStream(t, st.ts.URL, agents[0].token)
	seen := make(map[string]bool, count)
	ids := make([]string, 0, count)
	for i := 0; i < count; i++ {
		f := nextHubFrame(t, hs, 5*time.Second)
		if !seen[f.ID] {
			seen[f.ID] = true
			ids = append(ids, f.ID)
		}
	}
	if len(seen) != count {
		t.Fatalf("delivered %d distinct backlog messages, want %d", len(seen), count)
	}
	if _, err := hs.cli.HubAck(ctx, ids); err != nil {
		t.Fatalf("ack backlog: %v", err)
	}
	testutil.WaitUntil(t, 5*time.Second, "backlog acked", func() bool {
		return st.hub.ackedQ.Load() >= count
	})
}

func TestHubLedgerRequired(t *testing.T) {
	bin := testutil.BridgeBinary(t)
	cmd := exec.Command(bin, "-addr", "127.0.0.1:0", "-nats", "nats://127.0.0.1:1")
	cmd.SysProcAttr = testutil.ChildAttr()
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected non-zero exit without -hub-ledger, got output: %s", out)
	}
	if !strings.Contains(string(out), "-hub-ledger is required") {
		t.Fatalf("unexpected error output without -hub-ledger: %s", out)
	}
}

func TestHubOwnerlessRedeliveryPending(t *testing.T) {
	tokens, agents := makeHubTokens([]string{"slow-team"}, 1)
	st := startHubTest(t, hubTestOpts{
		tokens: tokens, agents: agents, durable: "hub-ownerless-redeliv",
		ackWait: 250 * time.Millisecond, ownerlessNakDelay: 250 * time.Millisecond,
	})
	op := client.New(st.ts.URL, "tok-op", 2*time.Second)
	ctx := context.Background()
	if _, err := op.PublishEvent(ctx, &bus.Envelope{
		ID: "evt_pend_1", Team: "slow-team", ToTeam: "slow-team", WS: "ws", From: "human_op",
		Kind: bus.KindRequest, Summary: "hold", Delivery: bus.DeliveryQueue,
	}); err != nil {
		t.Fatalf("publish: %v", err)
	}
	testutil.WaitUntil(t, 5*time.Second, "message parked", func() bool {
		return st.hub.naks.Load() >= 1
	})
	hs := openHubStream(t, st.ts.URL, agents[0].token)
	f1 := nextHubFrame(t, hs, 3*time.Second)
	if f1.ID != "evt_pend_1" {
		t.Fatalf("first frame = %+v, want evt_pend_1", f1)
	}
	// Do not ack: the scheduled redelivery must resend via resendPendingQueue, never drop/ack.
	f2 := nextHubFrame(t, hs, 3*time.Second)
	if f2.ID != "evt_pend_1" || !f2.Replay {
		t.Fatalf("second frame = %+v, want replay evt_pend_1", f2)
	}
	if st.hub.ackedQ.Load() != 0 {
		t.Fatalf("unacked pending message was acked: ackedQ=%d", st.hub.ackedQ.Load())
	}
	if _, err := hs.cli.HubAck(ctx, []string{f2.ID}); err != nil {
		t.Fatalf("ack: %v", err)
	}
	testutil.WaitUntil(t, 3*time.Second, "acked after explicit ack", func() bool {
		return st.hub.ackedQ.Load() >= 1
	})
}

func TestHubOwnerlessParkOverflow(t *testing.T) {
	tokens, agents := makeHubTokens([]string{"ovf-team"}, 1)
	st := startHubTest(t, hubTestOpts{
		tokens: tokens, agents: agents, durable: "hub-ownerless-overflow",
		ackWait: 2 * time.Second, ownerlessNakDelay: 2 * time.Second,
	})
	const total = ownerlessParkCap + 20
	for i := 0; i < total; i++ {
		raw := fmt.Sprintf(`{"id":"evt_ovf_%d","team":"ovf-team","to_team":"ovf-team","ws":"ws","from":"human_op","kind":"request","summary":"ovf","delivery":"queue","schema_version":2}`, i)
		if _, err := st.srv.js.PublishAsync("agents.inbox.ovf-team.request", []byte(raw)); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	select {
	case <-st.srv.js.PublishAsyncComplete():
	case <-time.After(10 * time.Second):
		t.Fatal("timed out publishing overflow backlog")
	}
	testutil.WaitUntil(t, 10*time.Second, "overflow backlog parked at cap", func() bool {
		st.hub.parkMu.Lock()
		parkedLen := len(st.hub.parked["ovf-team"].itemsOrNil())
		st.hub.parkMu.Unlock()
		return parkedLen == ownerlessParkCap && st.hub.naks.Load() >= total
	})
	st.hub.parkMu.Lock()
	parkedLen, totalLen := len(st.hub.parked["ovf-team"].itemsOrNil()), st.hub.parkTotal
	st.hub.parkMu.Unlock()
	if parkedLen != ownerlessParkCap || totalLen != ownerlessParkCap {
		t.Fatalf("parked = %d (total=%d), want cap %d", parkedLen, totalLen, ownerlessParkCap)
	}
	// Overflow messages must not be dropped or acked: once an agent joins, every single
	// message arrives (first cap from park, remainder from the scheduled NAK redelivery).
	hs := openHubStream(t, st.ts.URL, agents[0].token)
	seen := make(map[string]bool, total)
	deadline := time.Now().Add(10 * time.Second)
	for len(seen) < total && time.Now().Before(deadline) {
		f := nextHubFrame(t, hs, 5*time.Second)
		seen[f.ID] = true
	}
	if len(seen) != total {
		t.Fatalf("delivered %d/%d messages after overflow join", len(seen), total)
	}
	if st.hub.ackedQ.Load() != 0 {
		t.Fatalf("unacked overflow messages were acked: ackedQ=%d", st.hub.ackedQ.Load())
	}
}
