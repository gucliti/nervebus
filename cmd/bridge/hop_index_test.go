package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
	"github.com/gucliti/nervebus/internal/testutil"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func TestHopIndex(t *testing.T) {
	t.Parallel()
	h := hopIndex{cap: 2}
	h.record("evt_p1", hopMeta{hop: 1, maxHops: 3, team: "t1"})
	h.record("evt_p1", hopMeta{hop: 9, maxHops: 9, team: "t1"}) // duplicate must not overwrite
	child := &bus.Envelope{ID: "evt_c1", ParentID: "evt_p1", Hop: 0, MaxHops: 64, Team: "t1"}
	h.applyParentHop(child)
	if child.Hop != 2 || child.MaxHops != 3 {
		t.Fatalf("expected (hop=2, max_hops=3), got (%d, %d)", child.Hop, child.MaxHops)
	}
	h.record("evt_def", hopMeta{hop: 2, maxHops: 0, team: "t1"}) // omitted max_hops implies DefaultMaxHops
	childDef := &bus.Envelope{ID: "evt_c2", ParentID: "evt_def", Hop: 0, MaxHops: 64, Team: "t1"}
	h.applyParentHop(childDef)
	if childDef.Hop != 3 || childDef.MaxHops != bus.DefaultMaxHops {
		t.Fatalf("expected (hop=3, max_hops=%d), got (%d, %d)", bus.DefaultMaxHops, childDef.Hop, childDef.MaxHops)
	}
	h.record("evt_legacy", hopMeta{hop: 1, maxHops: 999999, team: "t1"}) // pre-cap legacy stream entry
	childLeg := &bus.Envelope{ID: "evt_c_leg", ParentID: "evt_legacy", Hop: 0, MaxHops: 0, Team: "t1"}
	h.applyParentHop(childLeg)
	if childLeg.Hop != 2 || childLeg.MaxHops != bus.MaxAllowedHops {
		t.Fatalf("legacy parent must clamp to MaxAllowedHops=%d, got (%d, %d)", bus.MaxAllowedHops, childLeg.Hop, childLeg.MaxHops)
	}
	evAudit := &bus.Envelope{ID: "evt_audit", Kind: bus.KindEvent, ParentID: "evt_def", Hop: 0, MaxHops: 64, Team: "t1"}
	h.recordEnvelope(evAudit)
	h.applyParentHop(evAudit)
	if _, stored := h.lookup("evt_audit"); stored || evAudit.Hop != 0 || evAudit.MaxHops != 64 {
		t.Fatal("kind=event must neither be bumped nor recorded as a relay parent")
	}
	h.record("evt_p3", hopMeta{hop: 0, maxHops: 5, team: "t1"})
	if _, ok := h.lookup("evt_p1"); ok {
		t.Fatal("expected evt_p1 evicted")
	}
	unknown := &bus.Envelope{ID: "evt_c3", ParentID: "evt_p1", Hop: 0, MaxHops: 5, Team: "t1"}
	h.applyParentHop(unknown)
	if unknown.Hop != 0 || unknown.MaxHops != 5 {
		t.Fatalf("evicted parent must leave envelope unchanged, got (%d, %d)", unknown.Hop, unknown.MaxHops)
	}
}

func TestParentHopHTTP(t *testing.T) {
	natsURL := testutil.StartNATS(t)
	ctx := context.Background()
	nc, js, stream, err := bus.ConnectAndEnsureStream(ctx, natsURL, "bridge-hop-test")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)
	newSrv := func() *httptest.Server {
		s := &Server{nc: nc, js: js, stream: stream, auth: NewDisabledAuth(), shutdownCtx: ctx, metrics: newBridgeMetrics()}
		s.warmHopIndex(ctx)
		return httptest.NewServer(s.newHandler(nil))
	}
	publishAndGet := func(baseURL string, env bus.Envelope) bus.Envelope {
		t.Helper()
		ack, err := client.New(baseURL, "", 5*time.Second).PublishEvent(ctx, &env)
		if err != nil {
			t.Fatalf("publish %s: %v", env.ID, err)
		}
		raw, err := stream.GetMsg(ctx, ack.Seq)
		if err != nil {
			t.Fatalf("get seq %d: %v", ack.Seq, err)
		}
		var out bus.Envelope
		if err := json.Unmarshal(raw.Data, &out); err != nil {
			t.Fatalf("decode seq %d: %v", ack.Seq, err)
		}
		return out
	}

	ts1 := newSrv()
	defer ts1.Close()

	publishAndGet(ts1.URL, bus.Envelope{
		ID: "evt_root_1", Team: "team-a", ToTeam: "team-b", WS: "ws_a", From: "agent_a",
		Kind: bus.KindRequest, Hop: 1, MaxHops: 4, Summary: "root",
		Delivery: bus.DeliveryQueue,
	})
	gotChild := publishAndGet(ts1.URL, bus.Envelope{
		ID: "evt_child_1", ParentID: "evt_root_1", Team: "team-b", ToTeam: "team-c", WS: "ws_b", From: "agent_b",
		Kind: bus.KindRequest, Hop: 0, MaxHops: 64, Summary: "child",
		Delivery: bus.DeliveryQueue,
	})
	if gotChild.Hop != 2 || gotChild.MaxHops != 4 || gotChild.ParentID != "evt_root_1" {
		t.Fatalf("server failed to stamp child hop/max_hops: %+v", gotChild)
	}

	ts2 := newSrv()
	defer ts2.Close()
	gotGrand := publishAndGet(ts2.URL, bus.Envelope{
		ID: "evt_grand_1", ParentID: "evt_child_1", Team: "team-c", ToTeam: "team-a", WS: "ws_c", From: "agent_c",
		Kind: bus.KindResponse, Hop: 0, MaxHops: 64, Summary: "grandchild",
		Delivery: bus.DeliveryQueue,
	})
	if gotGrand.Hop != 3 || gotGrand.MaxHops != 4 || gotGrand.ParentID != "evt_child_1" {
		t.Fatalf("restarted server failed to stamp grandchild hop/max_hops: %+v", gotGrand)
	}
	// The next hop would be 4/4, which the A1 gate rejects: a chain cannot run past its budget.
	if _, err := client.New(ts2.URL, "", 5*time.Second).PublishEvent(ctx, &bus.Envelope{
		ID: "evt_great_1", ParentID: "evt_grand_1", Team: "team-a", ToTeam: "team-b", WS: "ws_a", From: "agent_a",
		Kind: bus.KindRequest, Hop: 0, MaxHops: 64, Summary: "over budget",
		Delivery: bus.DeliveryQueue,
	}); err == nil {
		t.Fatal("expected over-budget grandchild chain to be rejected")
	}
	if _, err := client.New(ts2.URL, "", 5*time.Second).PublishEvent(ctx, &bus.Envelope{
		ID: "evt_self", ParentID: "evt_self", Team: "team-a", WS: "ws_a", From: "a", Kind: bus.KindEvent, State: bus.StateIdle,
	}); err == nil {
		t.Fatal("expected self-parent rejected")
	}
	if nc.Status() != nats.CONNECTED {
		t.Fatalf("expected connected NATS, got %v", nc.Status())
	}
}

func TestParentVisibility(t *testing.T) {
	t.Parallel()
	h := hopIndex{}
	h.record("p_team", hopMeta{hop: 2, maxHops: 4, team: "a", toTeam: "b", ws: "w1"})
	h.record("p_legacy", hopMeta{hop: 2, maxHops: 4, ws: "w1"})
	h.record("p_blank", hopMeta{hop: 2, maxHops: 4})
	cases := []struct {
		name    string
		parent  string
		team    string
		ws      string
		applied bool
	}{
		{"cross-team same-ws ignored", "p_team", "c", "w1", false},
		{"same-team cross-ws allowed", "p_team", "b", "w9", true},
		{"sender team allowed", "p_team", "a", "w9", true},
		{"legacy same-ws allowed", "p_legacy", "", "w1", true},
		{"legacy other-ws ignored", "p_legacy", "c", "w2", false},
		{"empty equality ignored", "p_blank", "", "", false},
	}
	for _, c := range cases {
		env := &bus.Envelope{ID: "c", ParentID: c.parent, Team: c.team, WS: c.ws, MaxHops: 64}
		h.applyParentHop(env)
		if applied := env.Hop == 3; applied != c.applied {
			t.Fatalf("%s: applied=%v want %v (hop=%d)", c.name, applied, c.applied, env.Hop)
		}
	}
}

func TestHopWarmMetadata(t *testing.T) {
	natsURL := testutil.StartNATS(t)
	ctx := context.Background()
	nc, js, stream, err := bus.ConnectAndEnsureStream(ctx, natsURL, "bridge-hop-warm")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer nc.Close()
	raw := `{"id":"evt_warm","kind":"request","team":"a","to_team":"b","ws":"w1","from":"x","hop":2,"max_hops":4,"delivery":"queue"}`
	if _, err := js.Publish(ctx, "agents.inbox.b.request", []byte(raw)); err != nil {
		t.Fatalf("publish: %v", err)
	}
	srv := &Server{stream: stream, metrics: newBridgeMetrics()}
	srv.warmHopIndex(ctx)
	m, ok := srv.hops.lookup("evt_warm")
	if !ok || m.team != "a" || m.toTeam != "b" || m.ws != "w1" || m.hop != 2 {
		t.Fatalf("warm must populate metadata, ok=%v meta=%+v", ok, m)
	}
}

func TestHopWarmWindowRetention(t *testing.T) {
	t.Parallel()
	if maxHopIndexEntries != bus.MaxMsgs {
		t.Fatalf("maxHopIndexEntries = %d, want bus.MaxMsgs = %d", maxHopIndexEntries, bus.MaxMsgs)
	}
	cases := []struct {
		name      string
		state     jetstream.StreamState
		wantStart uint64
		wantCount uint64
	}{
		{"empty stream", jetstream.StreamState{}, 0, 0},
		{"small stream", jetstream.StreamState{FirstSeq: 5, LastSeq: 6, Msgs: 2}, 5, 2},
		{"beyond old 10k window", jetstream.StreamState{FirstSeq: 1, LastSeq: 20_000, Msgs: 20_000}, 1, 20_000},
		{"clamped to max window", jetstream.StreamState{FirstSeq: 1, LastSeq: bus.MaxMsgs + 10, Msgs: bus.MaxMsgs + 10}, 11, bus.MaxMsgs},
	}
	for _, c := range cases {
		start, count := hopWarmWindow(c.state)
		if start != c.wantStart || count != c.wantCount {
			t.Fatalf("%s: hopWarmWindow = (%d,%d), want (%d,%d)", c.name, start, count, c.wantStart, c.wantCount)
		}
	}
}

func TestHopIndexRingBound(t *testing.T) {
	t.Parallel()
	h := hopIndex{}
	h.record("evt_a", hopMeta{hop: 1, maxHops: 2, team: "t"})
	if h.cap != bus.MaxMsgs {
		t.Fatalf("default hop ring cap = %d, want %d", h.cap, bus.MaxMsgs)
	}
	if _, ok := h.lookup("evt_a"); !ok {
		t.Fatal("recorded entry missing")
	}
}

func TestHopIndexInternEviction(t *testing.T) {
	t.Parallel()
	const ringCap = 8
	const total = 200
	h := hopIndex{cap: ringCap}
	for i := range total {
		id := fmt.Sprintf("e_%d", i)
		h.record(id, hopMeta{
			hop:     i % 5,
			maxHops: 8,
			team:    fmt.Sprintf("team_%d", i),
			toTeam:  fmt.Sprintf("to_%d", i),
			ws:      fmt.Sprintf("ws_%d", i),
		})
	}
	maxIntern := 3 * ringCap
	if len(h.intern) != maxIntern {
		t.Fatalf("intern map size = %d, want %d", len(h.intern), maxIntern)
	}
	if len(h.internStrs) != maxIntern || len(h.internCounts) != maxIntern {
		t.Fatalf("intern table grew past cap: strs=%d counts=%d want=%d", len(h.internStrs), len(h.internCounts), maxIntern)
	}
	if len(h.internFree) != 0 {
		t.Fatalf("expected all freed intern indices reused, got %d free", len(h.internFree))
	}
	if _, ok := h.intern["team_0"]; ok {
		t.Fatal("evicted team_0 must be removed from intern map")
	}
	if _, ok := h.lookup("e_0"); ok {
		t.Fatal("evicted e_0 must not resolve")
	}
	// Retained entries resolve exact metadata after many ring wraps.
	for i := total - ringCap; i < total; i++ {
		m, ok := h.lookup(fmt.Sprintf("e_%d", i))
		if !ok || m.team != fmt.Sprintf("team_%d", i) || m.toTeam != fmt.Sprintf("to_%d", i) || m.ws != fmt.Sprintf("ws_%d", i) || m.hop != i%5 {
			t.Fatalf("entry %d mismatch: ok=%v meta=%+v", i, ok, m)
		}
	}
	var sum uint32
	for _, c := range h.internCounts {
		sum += c
	}
	if sum != uint32(maxIntern) {
		t.Fatalf("refcount sum = %d, want %d", sum, maxIntern)
	}
}

func TestHopInternReuse(t *testing.T) {
	t.Parallel()
	h := hopIndex{cap: 2}
	h.record("e1", hopMeta{hop: 1, maxHops: 4, team: "shared", toTeam: "shared", ws: "shared"})
	// Duplicate ID must not bump refcount.
	h.record("e1", hopMeta{hop: 2, maxHops: 4, team: "shared", toTeam: "shared", ws: "shared"})
	if idx := h.intern["shared"]; h.internCounts[idx] != 3 {
		t.Fatalf("refcount after e1 (with dup) = %d, want 3", h.internCounts[idx])
	}
	// e2 shares "shared" on one field and adds two unique strings.
	h.record("e2", hopMeta{hop: 1, maxHops: 4, team: "shared", toTeam: "t2", ws: "w2"})
	sharedIdx := h.intern["shared"]
	if h.internCounts[sharedIdx] != 4 {
		t.Fatalf("refcount after e2 = %d, want 4", h.internCounts[sharedIdx])
	}
	// Evicting e1 leaves "shared" alive with refcount 1; parent lookup for e2 stays valid.
	h.record("e3", hopMeta{hop: 2, maxHops: 5, team: "t3", toTeam: "t3", ws: "w3"})
	if h.internCounts[sharedIdx] != 1 {
		t.Fatalf("refcount after e1 evicted = %d, want 1", h.internCounts[sharedIdx])
	}
	if _, ok := h.intern["shared"]; !ok {
		t.Fatal("shared must remain interned while referenced by e2")
	}
	if m, ok := h.lookup("e2"); !ok || m.team != "shared" || m.toTeam != "t2" || m.ws != "w2" {
		t.Fatalf("e2 metadata corrupted: ok=%v meta=%+v", ok, m)
	}
	// Evicting e2 frees "shared", "t2", and "w2"; incoming slot immediately reuses those indices.
	h.record("e4", hopMeta{hop: 3, maxHops: 6, team: "t4", toTeam: "t5", ws: "w4"})
	for _, old := range []string{"shared", "t2", "w2"} {
		if _, ok := h.intern[old]; ok {
			t.Fatalf("evicted string %q must be removed from intern map", old)
		}
	}
	// e3 (t3, w3) + e4 (t4, t5, w4) hold 5 unique strings total; all 3 freed indices are reused.
	if len(h.internStrs) != 5 || len(h.internFree) != 0 {
		t.Fatalf("expected index reuse without table growth: strs=%d free=%d", len(h.internStrs), len(h.internFree))
	}
	// Verify lookup and parent hop propagation after wrap.
	child := &bus.Envelope{ID: "e_child", ParentID: "e4", Hop: 0, MaxHops: 64, Team: "t4"}
	h.applyParentHop(child)
	if child.Hop != 4 || child.MaxHops != 6 {
		t.Fatalf("parent lookup after wrap failed: hop=%d max_hops=%d", child.Hop, child.MaxHops)
	}
	// Evicting e3 leaves only e4; cleared string slots must be empty for GC.
	h.record("e5", hopMeta{hop: 0, maxHops: 4, team: "t4", toTeam: "t4", ws: "t4"})
	for i, c := range h.internCounts {
		if c == 0 && h.internStrs[i] != "" {
			t.Fatalf("freed intern slot %d retained string %q", i, h.internStrs[i])
		}
	}
}
