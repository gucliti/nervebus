package main

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
	"github.com/gucliti/nervebus/internal/testutil"
	"github.com/nats-io/nats.go/jetstream"
)

func dropHubStream(h *hubStream) {
	if h.cancel != nil {
		h.cancel()
		h.cancel = nil
	}
	if h.st != nil {
		_ = h.st.Close()
		h.st = nil
	}
}

func newRestartOpts(t *testing.T, durable string, ackWait time.Duration) hubTestOpts {
	t.Helper()
	natsURL := testutil.StartNATS(t)
	tokens, agents := makeHubTokens([]string{"team-a"}, 1)
	dir := t.TempDir()
	return hubTestOpts{
		natsURL: natsURL, tokens: tokens, agents: agents,
		ledgerPath: filepath.Join(dir, "ledger.log"), checkpointPath: filepath.Join(dir, "checkpoint.json"),
		durable: durable, ackWait: ackWait, goneTimeout: 500 * time.Millisecond,
	}
}

func closeHubForRestart(t *testing.T, s *hubStream, st *hubTestStack) {
	t.Helper()
	dropHubStream(s)
	if err := st.hub.Close(); err != nil {
		t.Fatalf("close first hub: %v", err)
	}
	st.ts.Close()
}

func assertRestartQueueAndDirect(t *testing.T, s2 *hubStream) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var qframe frameSeen
	seenDirectReplay := false
	for time.Now().Before(deadline) && (qframe.kind == "" || !seenDirectReplay) {
		f := nextHubFrame(t, s2, 5*time.Second)
		switch frameEnvelope(t, f).ID {
		case "evt_q1":
			qframe = frameSeen{kind: f.Kind, reassigned: f.Reassigned, replay: f.Replay}
		case "evt_d2":
			if !f.Replay {
				t.Fatalf("direct published during downtime was not marked replay: %+v", f)
			}
			seenDirectReplay = true
		}
	}
	if qframe.kind != "q" {
		t.Fatal("queue message was not redelivered after hub restart")
	}
	if qframe.reassigned {
		t.Fatal("queue redelivery after restart must stay with its sticky owner, not be reassigned")
	}
	if !seenDirectReplay {
		t.Fatal("direct message published during hub downtime was not replayed")
	}
}

func TestHubRestartQueue(t *testing.T) {
	opts := newRestartOpts(t, "hub-restart", 300*time.Millisecond)
	st1 := startHubTest(t, opts)
	s1 := openHubStream(t, st1.ts.URL, opts.agents[0].token)
	op := client.New(st1.ts.URL, "tok-op", 2*time.Second)
	ctx := context.Background()
	for _, env := range []*bus.Envelope{
		{ID: "evt_b1", Team: "team-a", ToTeam: "team-a", WS: "ws", From: "pi", Kind: bus.KindRequest, Delivery: bus.DeliveryBroadcast, Summary: "b"},
		{ID: "evt_d1", Team: "team-a", ToTeam: "team-a", ToWS: "ws", To: "a0", WS: "ws", From: "pi", Kind: bus.KindRequest, Delivery: bus.DeliveryDirect, Summary: "d"},
		{ID: "evt_q1", Team: "team-a", ToTeam: "team-a", WS: "ws", From: "pi", Kind: bus.KindRequest, Delivery: bus.DeliveryQueue, Summary: "q"},
	} {
		if _, err := op.PublishEvent(ctx, env); err != nil {
			t.Fatalf("publish %s: %v", env.ID, err)
		}
	}
	seen := map[string]bool{}
	for i := 0; i < 3; i++ {
		seen[frameEnvelope(t, nextHubFrame(t, s1, 5*time.Second)).ID] = true
	}
	if !seen["evt_b1"] || !seen["evt_d1"] || !seen["evt_q1"] {
		t.Fatalf("first hub frames = %v", seen)
	}
	closeHubForRestart(t, s1, st1)
	if _, _, err := bus.PublishEnvelope(ctx, st1.srv.js, &bus.Envelope{
		ID: "evt_d2", Team: "team-a", ToTeam: "team-a", ToWS: "ws", To: "a0", WS: "ws", From: "pi",
		Kind: bus.KindRequest, Delivery: bus.DeliveryDirect, Summary: "d",
	}); err != nil {
		t.Fatalf("publish direct while hub down: %v", err)
	}

	st2 := startHubTest(t, opts)
	s2 := openHubStream(t, st2.ts.URL, opts.agents[0].token)
	defer s2.Close()
	assertRestartQueueAndDirect(t, s2)
	if _, err := s2.st.Ack(ctx, []string{"evt_q1"}); err != nil {
		t.Fatalf("ack redelivered queue message: %v", err)
	}
	st2.hub.ckptMu.Lock()
	cp := st2.hub.checkpoints[opts.agents[0].team+"."+opts.agents[0].ws+"."+opts.agents[0].name]
	st2.hub.ckptMu.Unlock()
	if cp == 0 {
		t.Fatal("direct/broadcast checkpoint was not restored after hub restart")
	}
}

type frameSeen struct {
	kind       string
	reassigned bool
	replay     bool
}

func publishAndAckBatch(t *testing.T, ctx context.Context, op *client.Client, s *hubStream, count int) {
	t.Helper()
	ids := make([]string, 0, count)
	for i := 0; i < count; i++ {
		id := fmt.Sprintf("evt_own_%d", i)
		ids = append(ids, id)
		if _, err := op.PublishEvent(ctx, &bus.Envelope{
			ID: id, Team: "team-a", ToTeam: "team-a", WS: "ws", From: "pi",
			Kind: bus.KindRequest, Delivery: bus.DeliveryQueue, Summary: "own",
		}); err != nil {
			t.Fatalf("publish %s: %v", id, err)
		}
	}
	for i := 0; i < count; i++ {
		if f := nextHubFrame(t, s, 5*time.Second); f.Kind != "q" {
			t.Fatalf("frame %d kind = %q, want q", i, f.Kind)
		}
	}
	if applied, err := s.st.Ack(ctx, api.AgentAckBatch(ids)); err != nil || len(applied) != count {
		t.Fatalf("ack batch applied=%d err=%v, want %d", len(applied), err, count)
	}
}

// Acked ownership is terminal and must not accumulate in memory. Unacked ownership must
// still rebuild from the fsynced ledger after a restart.
func TestHubOwnershipPruned(t *testing.T) {
	// The first phase must not see JetStream redeliveries: publishing and acking 250 messages
	// takes several seconds on a loaded machine, so its ack wait is far longer than that.
	opts := newRestartOpts(t, "hub-own-prune", 30*time.Second)
	st1 := startHubTest(t, opts)
	s1 := openHubStream(t, st1.ts.URL, opts.agents[0].token)
	op := client.New(st1.ts.URL, "tok-op", 2*time.Second)
	ctx := context.Background()
	const acked = 250
	publishAndAckBatch(t, ctx, op, s1, acked)
	testutil.WaitUntil(t, 10*time.Second, "acked ownership pruned", func() bool {
		st1.hub.om.Lock()
		defer st1.hub.om.Unlock()
		return len(st1.hub.owns) == 0 && len(st1.hub.msgs) == 0 &&
			len(st1.hub.msgKind) == 0 && len(st1.hub.msgSeq) == 0 &&
			len(st1.hub.ackedIDs) == acked && st1.hub.ackedQ.Load() >= acked
	})

	if _, err := op.PublishEvent(ctx, &bus.Envelope{
		ID: "evt_keep", Team: "team-a", ToTeam: "team-a", WS: "ws", From: "pi",
		Kind: bus.KindRequest, Delivery: bus.DeliveryQueue, Summary: "keep",
	}); err != nil {
		t.Fatalf("publish keep: %v", err)
	}
	if env := frameEnvelope(t, nextHubFrame(t, s1, 5*time.Second)); env.ID != "evt_keep" {
		t.Fatalf("keep frame id = %q", env.ID)
	}
	testutil.WaitUntil(t, 5*time.Second, "unacked ownership retained", func() bool {
		st1.hub.om.Lock()
		defer st1.hub.om.Unlock()
		_, ok := st1.hub.owns["evt_keep"]
		return ok && len(st1.hub.owns) == 1
	})
	closeHubForRestart(t, s1, st1)

	opts.ackWait = 300 * time.Millisecond
	st2 := startHubTest(t, opts)
	assertOwnershipRebuilt(t, st2.hub, acked)
	s2 := openHubStream(t, st2.ts.URL, opts.agents[0].token)
	redelivered := nextHubFrame(t, s2, 5*time.Second)
	if env := frameEnvelope(t, redelivered); env.ID != "evt_keep" || redelivered.Reassigned {
		t.Fatalf("restart redelivery = id %q reassigned=%v; want sticky evt_keep", env.ID, redelivered.Reassigned)
	}
	if _, err := s2.st.Ack(ctx, api.AgentAckBatch{"evt_keep"}); err != nil {
		t.Fatalf("ack keep: %v", err)
	}
	testutil.WaitUntil(t, 5*time.Second, "restarted ownership pruned", func() bool {
		st2.hub.om.Lock()
		defer st2.hub.om.Unlock()
		return len(st2.hub.owns) == 0
	})
}

// A redelivered copy of an acked queue message (JetStream resends it when the ack outlives
// the ack wait) is acknowledged again and must not be retained: nothing would ever prune it.
func TestHubAckedRedelivery(t *testing.T) {
	t.Parallel()
	h := &hub{
		owns: map[string]*ownRec{}, msgs: map[string]jetstream.Msg{},
		msgKind: map[string]byte{}, msgSeq: map[string]uint64{},
	}
	h.om.Lock()
	h.rememberAckedLocked("evt_pruned") // acked and pruned: only the recent-ack cache knows it
	h.om.Unlock()
	h.owns["evt_marked"] = &ownRec{ID: "evt_marked", Seq: 7, State: "acked", K: "q"}

	for _, id := range []string{"evt_pruned", "evt_marked"} {
		plan := batchPlan{h: h, cursors: map[string]uint64{}}
		h.routeQueueItem(&item{id: id, seq: 9, kind: 'q'}, fakeJSMsg{}, "team-a", false, &plan)
		if len(plan.acks) != 1 || len(plan.offers) != 0 {
			t.Fatalf("%s: acks=%d offers=%d, want the redelivery acked and not offered", id, len(plan.acks), len(plan.offers))
		}
		if len(h.msgs) != 0 || len(h.msgKind) != 0 || len(h.msgSeq) != 0 {
			t.Fatalf("%s retained: msgs=%d msgKind=%d msgSeq=%d", id, len(h.msgs), len(h.msgKind), len(h.msgSeq))
		}
	}

	// A message that is not acked is still retained for its ack to find.
	h.owns["evt_open"] = &ownRec{ID: "evt_open", Seq: 11, Owner: "team-a.ws.gone", State: "owned", K: "q"}
	plan := batchPlan{h: h, cursors: map[string]uint64{}}
	h.routeQueueItem(&item{id: "evt_open", seq: 11, kind: 'q'}, fakeJSMsg{}, "team-a", true, &plan)
	if h.msgs["evt_open"] == nil || h.msgKind["evt_open"] != 'q' || h.msgSeq["evt_open"] != 11 {
		t.Fatalf("an unacked redelivery must stay retained: msgs=%v kind=%v seq=%v", h.msgs["evt_open"], h.msgKind["evt_open"], h.msgSeq["evt_open"])
	}
}

func assertOwnershipRebuilt(t *testing.T, h *hub, wantAcked int) {
	t.Helper()
	h.om.Lock()
	rebuilt, ownsLen, ackedReloaded := h.rebuiltOwn, len(h.owns), len(h.ackedIDs)
	_, keepOwned := h.owns["evt_keep"]
	h.om.Unlock()
	if rebuilt != 1 || !keepOwned || ownsLen != 1 {
		t.Fatalf("restart rebuilt_owns=%d, owns=%d, keep=%v; want 1,1,true", rebuilt, ownsLen, keepOwned)
	}
	if ackedReloaded != wantAcked {
		t.Fatalf("restart reloaded acked cache = %d, want %d", ackedReloaded, wantAcked)
	}
}

func TestHubAckedCacheBounded(t *testing.T) {
	var h hub
	for i := 0; i < hubAckedCacheCap+100; i++ {
		h.rememberAckedLocked(fmt.Sprintf("evt_ack_cache_%d", i))
	}
	if len(h.ackedIDs) != hubAckedCacheCap || len(h.ackedRing) != hubAckedCacheCap {
		t.Fatalf("acked cache size = %d/%d, want %d", len(h.ackedIDs), len(h.ackedRing), hubAckedCacheCap)
	}
	if h.wasAckedLocked("evt_ack_cache_0") {
		t.Fatal("oldest acked id was not evicted")
	}
	if !h.wasAckedLocked(fmt.Sprintf("evt_ack_cache_%d", hubAckedCacheCap+99)) {
		t.Fatal("newest acked id missing")
	}
}
