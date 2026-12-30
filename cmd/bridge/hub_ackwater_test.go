package main

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
	"github.com/nats-io/nats.go/jetstream"
)

func hubMail(id string, delivery string) *bus.Envelope {
	env := &bus.Envelope{ID: id, Team: "team-a", ToTeam: "team-a", WS: "ws", From: "pi", Kind: bus.KindRequest, Delivery: delivery, Summary: id}
	if delivery == bus.DeliveryDirect {
		env.ToWS, env.To = "ws", "a0"
	}
	return env
}

func publishMail(t *testing.T, st *hubTestStack, delivery string, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if _, _, err := bus.PublishEnvelope(context.Background(), st.srv.js, hubMail(id, delivery)); err != nil {
			t.Fatalf("publish %s: %v", id, err)
		}
	}
}

// quietFor fails if the stream yields any frame within d.
func quietFor(t *testing.T, s *hubStream, d time.Duration) {
	t.Helper()
	got := make(chan api.AgentFrame, 1)
	go func() {
		if f, err := s.st.Next(); err == nil {
			got <- f
		}
	}()
	select {
	case f := <-got:
		t.Fatalf("unexpected frame %s (replay=%v)", f.ID, f.Replay)
	case <-time.After(d):
	}
}

// deliverFirst starts a hub, joins a0, publishes id as direct mail and waits for it.
func deliverFirst(t *testing.T, opts hubTestOpts, id string) (*hubTestStack, *hubStream) {
	t.Helper()
	st := startHubTest(t, opts)
	s := openHubStream(t, st.ts.URL, opts.agents[0].token)
	publishMail(t, st, bus.DeliveryDirect, id)
	if f := nextHubFrame(t, s, 5*time.Second); f.ID != id {
		t.Fatalf("first frame = %s, want %s", f.ID, id)
	}
	return st, s
}

// TestRestartUnackedDirect (T1): a direct message delivered but never acked comes back
// as a replay after a hub restart.
func TestRestartUnackedDirect(t *testing.T) {
	t.Parallel()
	opts := newRestartOpts(t, "ackw-unacked", 300*time.Millisecond)
	st1, s1 := deliverFirst(t, opts, "evt_unacked")
	closeHubForRestart(t, s1, st1)

	st2 := startHubTest(t, opts)
	s2 := openHubStream(t, st2.ts.URL, opts.agents[0].token)
	f := nextHubFrame(t, s2, 5*time.Second)
	if f.ID != "evt_unacked" || !f.Replay {
		t.Fatalf("frame after restart = %+v, want evt_unacked replay", f)
	}
}

// TestRestartAckedDirect (T2): an acked direct message is not delivered again.
func TestRestartAckedDirect(t *testing.T) {
	t.Parallel()
	const ackWait = 300 * time.Millisecond
	opts := newRestartOpts(t, "ackw-acked", ackWait)
	st1, s1 := deliverFirst(t, opts, "evt_acked")
	if _, err := s1.st.Ack(context.Background(), []string{"evt_acked"}); err != nil {
		t.Fatalf("ack: %v", err)
	}
	closeHubForRestart(t, s1, st1)

	st2 := startHubTest(t, opts)
	s2 := openHubStream(t, st2.ts.URL, opts.agents[0].token)
	// The stream is ordered and replays come first: if the acked message were replayed, it
	// would arrive before the sentinel. Acking the sentinel keeps the quiet window below free
	// of redeliveries, and the window covers a full ackWait cycle plus margin.
	publishMail(t, st2, bus.DeliveryDirect, "evt_acked_sentinel")
	if f := nextHubFrame(t, s2, 5*time.Second); f.ID != "evt_acked_sentinel" {
		t.Fatalf("first frame after restart = %s (replay=%v), want the sentinel only", f.ID, f.Replay)
	}
	if _, err := s2.st.Ack(context.Background(), []string{"evt_acked_sentinel"}); err != nil {
		t.Fatalf("ack sentinel: %v", err)
	}
	quietFor(t, s2, ackWait+200*time.Millisecond)
}

// TestRestartLateJoin (T3): mail that arrived while the hub was down, with its agent
// absent past the reconnect wait, is delivered within a second of the agent's join.
func TestRestartLateJoin(t *testing.T) {
	t.Parallel()
	opts := newRestartOpts(t, "ackw-late", 300*time.Millisecond)
	opts.reconnectWait = 300 * time.Millisecond // the agent is absent on purpose
	st1, s1 := deliverFirst(t, opts, "evt_seed")
	if _, err := s1.st.Ack(context.Background(), []string{"evt_seed"}); err != nil {
		t.Fatalf("ack: %v", err)
	}
	closeHubForRestart(t, s1, st1)
	publishMail(t, st1, bus.DeliveryDirect, "evt_late_d")
	publishMail(t, st1, bus.DeliveryQueue, "evt_late_q")

	st2 := startHubTest(t, opts)
	testutil.WaitUntil(t, 20*time.Second, "replay finished without the agent", func() bool { return st2.hub.replayDone.Load() })
	// The durable consumer redelivers the mail: the queue item parks, the direct one leaves a hole.
	testutil.WaitUntil(t, 5*time.Second, "mail parked or held", func() bool {
		st2.hub.parkMu.Lock()
		parked := st2.hub.parkTotal
		st2.hub.parkMu.Unlock()
		a := st2.hub.get("team-a.ws.a0")
		if a == nil {
			return false
		}
		a.mu.Lock()
		defer a.mu.Unlock()
		return parked >= 1 && len(a.holes) >= 1
	})
	start := time.Now()
	s2 := openHubStream(t, st2.ts.URL, opts.agents[0].token)
	seen := map[string]bool{}
	for len(seen) < 2 {
		seen[nextHubFrame(t, s2, time.Second).ID] = true
	}
	if !seen["evt_late_d"] || !seen["evt_late_q"] {
		t.Fatalf("late join frames = %v", seen)
	}
	t.Logf("both delivered %s after join", time.Since(start))
}

// TestRestartBroadcastOnce (T4): a delivered broadcast is not delivered again after restart.
func TestRestartBroadcastOnce(t *testing.T) {
	t.Parallel()
	const ackWait = 300 * time.Millisecond
	opts := newRestartOpts(t, "ackw-bcast", ackWait)
	st1 := startHubTest(t, opts)
	s1 := openHubStream(t, st1.ts.URL, opts.agents[0].token)
	publishMail(t, st1, bus.DeliveryBroadcast, "evt_bc")
	if f := nextHubFrame(t, s1, 5*time.Second); f.ID != "evt_bc" {
		t.Fatalf("broadcast frame = %s", f.ID)
	}
	closeHubForRestart(t, s1, st1)

	st2 := startHubTest(t, opts)
	s2 := openHubStream(t, st2.ts.URL, opts.agents[0].token)
	// An ordered sentinel proves the restart flush is done: a repeated evt_bc would come first.
	publishMail(t, st2, bus.DeliveryBroadcast, "evt_bc_sentinel")
	if f := nextHubFrame(t, s2, 5*time.Second); f.ID != "evt_bc_sentinel" {
		t.Fatalf("first frame after restart = %s (replay=%v), want the sentinel only", f.ID, f.Replay)
	}
	quietFor(t, s2, ackWait+200*time.Millisecond)
	// The sentinel is offered live or, if it lands before the replay finishes, as a replay.
	if n := st2.hub.bcastDeliv.Load() + st2.hub.replayBcast.Load(); n != 1 {
		t.Fatalf("broadcast offers after restart = %d, want 1 (the sentinel only)", n)
	}
}

// TestAckedDirectWatermark (T5, -race): the watermark only advances past a contiguous run
// of acked messages, survives concurrent acks and checkpoint writes, and is persisted.
func TestAckedDirectWatermark(t *testing.T) {
	t.Parallel()
	tokens, agents := makeHubTokens([]string{"team-a"}, 1)
	st := startHubTest(t, hubTestOpts{tokens: tokens, agents: agents, durable: "ackw-mark"})
	a := st.hub.getOrCreate("team-a.ws.a0", "team-a", "a0")

	// Out of order: acking 6 while 5 is still pending must not cover 5.
	a.mu.Lock()
	a.pending["d5"] = &item{id: "d5", seq: 5, kind: 'd'}
	a.noteDirectAckedLocked(6)
	low := a.ackedDirect
	delete(a.pending, "d5")
	a.noteDirectAckedLocked(5)
	high := a.ackedDirect
	a.mu.Unlock()
	if low != 4 || high != 6 {
		t.Fatalf("watermark with a gap = %d, after the gap closed = %d, want 4 then 6", low, high)
	}

	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				a.mu.Lock()
				a.noteDirectAckedLocked(uint64(10 + i))
				a.mu.Unlock()
				st.hub.writeCheckpoint()
			}
		}()
	}
	wg.Wait()
	st.hub.writeCheckpoint()

	h2 := &hub{checkpoints: map[string]uint64{}, checkpointPath: st.hub.checkpointPath}
	if err := h2.loadCheckpoints(); err != nil {
		t.Fatal(err)
	}
	if got := h2.ackedCkpt["team-a.ws.a0"]; got != 209 {
		t.Fatalf("persisted watermark = %d, want 209", got)
	}
	if _, leaked := h2.checkpoints["d:team-a.ws.a0"]; leaked {
		t.Fatalf("ack watermark leaked into delivery cursors: %v", h2.checkpoints)
	}
	a.mu.Lock()
	holes := len(a.holes)
	a.mu.Unlock()
	if holes != 0 {
		t.Fatalf("%d holes after acks", holes)
	}
}

type fakeJSMsg struct{ jetstream.Msg }

// TestSettleDirectRedelivery: a durable redelivery of mail the agent already acked is
// acked at once, one whose replay copy is pending adopts the JetStream handle without
// another push, and fresh mail is left for normal routing.
func TestSettleDirectRedelivery(t *testing.T) {
	t.Parallel()
	h := &hub{msgs: map[string]jetstream.Msg{}, msgKind: map[string]byte{}, msgSeq: map[string]uint64{}}
	a := &agent{pending: map[string]*item{}, ackedDirect: 5}
	a.pending["replayed"] = &item{id: "replayed", seq: 8, kind: 'd'}
	m := fakeJSMsg{}

	var plan batchPlan
	if !h.settleDirectRedelivery(a, &item{id: "old", seq: 5, kind: 'd'}, m, &plan) || len(plan.acks) != 1 {
		t.Fatalf("acked mail not settled: acks=%d", len(plan.acks))
	}
	plan = batchPlan{}
	if !h.settleDirectRedelivery(a, &item{id: "replayed", seq: 8, kind: 'd'}, m, &plan) || len(plan.acks) != 0 || a.pending["replayed"].msg == nil {
		t.Fatalf("replayed copy did not adopt the handle: %+v", a.pending["replayed"])
	}
	if h.settleDirectRedelivery(a, &item{id: "fresh", seq: 9, kind: 'd'}, m, &plan) {
		t.Fatal("fresh mail must be routed, not settled")
	}
}

// TestWatermarkLostCopy (unit): a replay copy dropped with its connection, and an
// unresolved hole, both keep the watermark below them when a newer direct is acked.
func TestWatermarkLostCopy(t *testing.T) {
	t.Parallel()
	h := &hub{}
	a := &agent{pending: map[string]*item{}, holes: map[uint64]time.Time{}, holeIDs: map[uint64]string{}}
	a.pending["evt_1"] = &item{id: "evt_1", seq: 1, kind: 'd'} // replay copy: no JetStream handle
	h.dropAgentPendingLocked(a)
	a.noteDirectAckedLocked(2)
	if a.ackedDirect != 0 {
		t.Fatalf("watermark jumped to %d over a dropped replay copy", a.ackedDirect)
	}
	a.noteDirectAckedLocked(1)
	if a.ackedDirect != 2 {
		t.Fatalf("watermark = %d after the copy was acked, want 2", a.ackedDirect)
	}

	b := &agent{pending: map[string]*item{}, holes: map[uint64]time.Time{3: time.Now()}, holeIDs: map[uint64]string{3: "evt_3"}}
	b.noteDirectAckedLocked(4)
	if b.ackedDirect != 2 {
		t.Fatalf("watermark = %d past hole 3, want 2", b.ackedDirect)
	}
}

// TestRestartLostCopyDelivered (e2e): after a restart the replay copy of an unacked direct
// is dropped with its connection; a newer direct acked on reconnect must not turn the
// durable redelivery into a silent ack.
func TestRestartLostCopyDelivered(t *testing.T) {
	t.Parallel()
	opts := newRestartOpts(t, "ackw-lost", 2*time.Second)
	st1, s1 := deliverFirst(t, opts, "evt_lost1")
	closeHubForRestart(t, s1, st1)

	st2 := startHubTest(t, opts)
	s2 := openHubStream(t, st2.ts.URL, opts.agents[0].token)
	if f := nextHubFrame(t, s2, 5*time.Second); f.ID != "evt_lost1" || !f.Replay {
		t.Fatalf("replay frame = %+v", f)
	}
	dropHubStream(s2)
	a := st2.hub.get("team-a.ws.a0")
	testutil.WaitUntil(t, 2*time.Second, "agent disconnected", func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		return !a.connected
	})
	publishMail(t, st2, bus.DeliveryDirect, "evt_lost2")

	s3 := openHubStream(t, st2.ts.URL, opts.agents[0].token)
	seen := map[string]bool{}
	for len(seen) < 2 {
		f := nextHubFrame(t, s3, 6*time.Second)
		seen[f.ID] = true
		if f.ID == "evt_lost2" {
			if _, err := s3.st.Ack(context.Background(), []string{f.ID}); err != nil {
				t.Fatalf("ack: %v", err)
			}
		}
	}
}

func newTestAgent() *agent {
	return &agent{pending: map[string]*item{}, holes: map[uint64]time.Time{}, holeIDs: map[uint64]string{}}
}

// TestWatermarkHeld: a direct held behind an older item is still owed. Live, it clamps the
// watermark; dropped with its connection, it is kept (hole with a JetStream handle,
// unsettled without one) so the watermark still cannot pass it.
func TestWatermarkHeld(t *testing.T) {
	t.Parallel()
	h := &hub{}
	live := newTestAgent()
	live.held = []*item{{id: "d7", seq: 7, kind: 'd'}}
	live.noteDirectAckedLocked(8)
	if live.ackedDirect >= 7 {
		t.Fatalf("live held direct 7 not clamping: watermark %d", live.ackedDirect)
	}

	for name, it := range map[string]*item{
		"replay copy":    {id: "d7", seq: 7, kind: 'd'},
		"durable direct": {id: "d7", seq: 7, kind: 'd', msg: fakeJSMsg{}},
	} {
		a := newTestAgent()
		a.held = []*item{it, {id: "b9", seq: 9, kind: 'b'}}
		h.dropAgentPendingLocked(a)
		if len(a.held) != 0 {
			t.Fatalf("%s: held not cleared", name)
		}
		a.noteDirectAckedLocked(8)
		if a.ackedDirect >= 7 {
			t.Fatalf("%s: watermark %d jumped over a dropped held direct", name, a.ackedDirect)
		}
		if _, hole := a.holes[9]; hole {
			t.Fatalf("%s: broadcast must not leave a hole", name)
		}
		delete(a.holes, 7) // the real ack path clears the hole before moving the watermark
		a.noteDirectAckedLocked(7)
		if a.ackedDirect != 8 {
			t.Fatalf("%s: watermark %d after the held direct was acked, want 8", name, a.ackedDirect)
		}
	}
}

// TestSettleHeldCopy: a durable redelivery upgrades a replay copy that is still held,
// without queueing it twice, and keeps the handle so a later drop can redrive it.
func TestSettleHeldCopy(t *testing.T) {
	t.Parallel()
	h := &hub{msgs: map[string]jetstream.Msg{}, msgKind: map[string]byte{}, msgSeq: map[string]uint64{}}
	a := newTestAgent()
	a.held = []*item{{id: "d7", seq: 7, kind: 'd'}}
	var plan batchPlan
	if !h.settleDirectRedelivery(a, &item{id: "d7", seq: 7, kind: 'd'}, fakeJSMsg{}, &plan) {
		t.Fatal("held replay copy was not upgraded")
	}
	if len(a.held) != 1 || a.held[0].msg == nil || h.msgs["d7"] == nil || h.msgKind["d7"] != 'd' {
		t.Fatalf("held=%d msg=%v retained=%v", len(a.held), a.held[0].msg, h.msgs["d7"])
	}
	h.dropAgentPendingLocked(a)
	if _, ok := a.holes[7]; !ok || len(a.unsettled) != 0 {
		t.Fatalf("upgraded copy must drop as a hole: holes=%v unsettled=%v", a.holes, a.unsettled)
	}
}

// TestRestartHeldDirect (e2e): a replay copy held behind an unresolved item is lost with
// the connection; a newer direct acked on reconnect must not turn its durable redelivery
// into a silent ack.
func TestRestartHeldDirect(t *testing.T) {
	t.Parallel()
	opts := newRestartOpts(t, "ackw-held", 2*time.Second)
	st1, s1 := deliverFirst(t, opts, "evt_held0")
	if _, err := s1.st.Ack(context.Background(), []string{"evt_held0"}); err != nil {
		t.Fatalf("ack: %v", err)
	}
	publishMail(t, st1, bus.DeliveryDirect, "evt_held1") // seq 2: unacked at the restart
	if f := nextHubFrame(t, s1, 5*time.Second); f.ID != "evt_held1" {
		t.Fatalf("frame = %s", f.ID)
	}
	closeHubForRestart(t, s1, st1)

	st2 := startHubTest(t, opts)
	const key = "team-a.ws.a0"
	a := st2.hub.getOrCreate(key, "team-a", "a0")
	a.mu.Lock()
	st2.hub.recordHoleLocked(a, 1, "") // an older unresolved item: the replay copy is held behind it
	a.mu.Unlock()
	s2 := openHubStream(t, st2.ts.URL, opts.agents[0].token)
	testutil.WaitUntil(t, 5*time.Second, "replay copy held", func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		return len(a.held) == 1
	})
	dropHubStream(s2)
	testutil.WaitUntil(t, 2*time.Second, "agent disconnected", func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		return !a.connected
	})
	a.mu.Lock()
	delete(a.holes, 1) // the older item is resolved
	a.mu.Unlock()
	publishMail(t, st2, bus.DeliveryDirect, "evt_held2")

	s3 := openHubStream(t, st2.ts.URL, opts.agents[0].token)
	seen := map[string]bool{}
	for len(seen) < 2 {
		f := nextHubFrame(t, s3, 6*time.Second)
		seen[f.ID] = true
		if f.ID == "evt_held2" {
			if _, err := s3.st.Ack(context.Background(), []string{f.ID}); err != nil {
				t.Fatalf("ack: %v", err)
			}
		}
	}
}
