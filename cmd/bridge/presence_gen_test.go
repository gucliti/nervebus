package main

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
)

// leaseOf returns the registry entry for an identity without the team prefix helpers.
func leaseOf(reg *presenceLeaseRegistry, team, ws, agent string) (presenceLeaseEntry, bool) {
	reg.mu.Lock()
	defer reg.mu.Unlock()
	e, ok := reg.entries[hubLeaseKey(team, ws, agent)]
	return e, ok
}

// TestHubLeaseGen0 (T1): a hub-held lease always has gen >= 1, so a generation-less
// heartbeat cannot renew it or overwrite its state, summary or hub ownership.
func TestHubLeaseGen0(t *testing.T) {
	t.Parallel()
	reg, _ := newLeaseRegistryForTest()
	if code, msg := reg.HubJoin("team-a", "ws", "a1", 50); code != 202 {
		t.Fatalf("hub join = %d %s", code, msg)
	}
	before, _ := leaseOf(reg, "team-a", "ws", "a1")
	if before.gen == 0 || !before.hubAgent {
		t.Fatalf("hub lease must carry gen >= 1 and hub ownership: %+v", before)
	}
	if res := reg.RenewLease("team-a", "ws", "a1", 0, bus.StateWorking, "forged", 50); res != renewStale {
		t.Fatalf("gen0 heartbeat on a hub lease = %v, want renewStale", res)
	}
	after, _ := leaseOf(reg, "team-a", "ws", "a1")
	if after.state != before.state || after.summary != before.summary || !after.hubAgent || after.gen != before.gen {
		t.Fatalf("rejected heartbeat changed the lease: before=%+v after=%+v", before, after)
	}
	if !reg.HubActive("team-a", "ws", "a1") {
		t.Fatal("hub lease must stay active")
	}
	// A legacy generation-less lease that later hub-joins is upgraded to a real generation.
	if !reg.RenewTeamState("team-a", "ws", "legacy", 0, bus.StateIdle, "hb") {
		t.Fatal("gen0 heartbeat must bootstrap an unseen agent")
	}
	reg.HubJoin("team-a", "ws", "legacy", 50)
	if up, _ := leaseOf(reg, "team-a", "ws", "legacy"); up.gen == 0 {
		t.Fatal("hub join must replace the generation-less gen")
	}
}

// TestLeaseJoinRevive (T2): after gen0 -> leave, only event_type=join revives; the
// old generation stays dead and an older join sequence cannot move the generation back.
func TestLeaseJoinRevive(t *testing.T) {
	t.Parallel()
	reg, _ := newLeaseRegistryForTest()
	if res := reg.RenewLease("t", "ws", "a", 0, bus.StateIdle, "hb", 50); res != renewOK {
		t.Fatalf("bootstrap = %v", res)
	}
	reg.ApplyLifecycleTeamStateCapped("t", "ws", "a", 5, false, bus.StateOffline, "bye", 50)
	if res := reg.RenewLease("t", "ws", "a", 0, bus.StateIdle, "hb", 50); res != renewReleased {
		t.Fatalf("heartbeat after leave = %v, want renewReleased", res)
	}
	if applied, full := reg.ApplyLifecycleTeamStateCapped("t", "ws", "a", 8, true, bus.StateIdle, "back", 50); !applied || full {
		t.Fatalf("join must revive: applied=%v full=%v", applied, full)
	}
	if res := reg.RenewLease("t", "ws", "a", 0, bus.StateIdle, "hb", 50); res != renewStale {
		t.Fatalf("gen0 heartbeat after rejoin = %v, want renewStale", res)
	}
	if res := reg.RenewLease("t", "ws", "a", 5, bus.StateIdle, "hb", 50); res != renewStale {
		t.Fatalf("old-generation heartbeat = %v, want renewStale", res)
	}
	if applied, _ := reg.ApplyLifecycleTeamStateCapped("t", "ws", "a", 6, true, bus.StateIdle, "replay", 50); applied {
		t.Fatal("an older join must be inert")
	}
	if e, _ := leaseOf(reg, "t", "ws", "a"); e.gen != 8 {
		t.Fatalf("generation moved back to %d, want 8", e.gen)
	}
	if res := reg.RenewLease("t", "ws", "a", 8, bus.StateIdle, "hb", 50); res != renewOK {
		t.Fatalf("current-generation heartbeat = %v", res)
	}
}

// TestLeaseTombstoneTTL (T3): a tombstone refuses heartbeats until tombstoneTTL, is then
// purged, and its sequence floor still keeps an older join from reviving it.
func TestLeaseTombstoneTTL(t *testing.T) {
	t.Parallel()
	reg, now := newLeaseRegistryForTest()
	reg.join("ws", "a", 4)
	reg.leave("ws", "a", 6)

	*now = now.Add(tombstoneTTL - time.Second)
	if res := reg.RenewLease("", "ws", "a", 0, "", "", 0); res != renewReleased {
		t.Fatalf("heartbeat inside the TTL = %v, want renewReleased", res)
	}

	*now = now.Add(2 * time.Second)
	reg.snapshot()
	if _, ok := leaseOf(reg, "", "ws", "a"); ok {
		t.Fatal("tombstone must be purged after the TTL")
	}
	if reg.lifecycle("ws", "a", 5, true) {
		t.Fatal("an older join must not revive a purged tombstone")
	}
	if _, ok := leaseOf(reg, "", "ws", "a"); ok {
		t.Fatal("a rejected join created a lease")
	}
	if !reg.lifecycle("ws", "a", 9, true) {
		t.Fatal("a newer join must revive")
	}
	if e, _ := leaseOf(reg, "", "ws", "a"); e.gen != 9 || e.status != leaseActive {
		t.Fatalf("revived lease = %+v", e)
	}

	// Floors are bounded too: both maps drain once nothing refreshes them.
	reg.leave("ws", "a", 11)
	*now = now.Add(2*tombstoneTTL + time.Second)
	reg.snapshot()
	*now = now.Add(tombstoneTTL + time.Second)
	reg.snapshot()
	reg.mu.Lock()
	entries, floors := len(reg.entries), len(reg.floors)
	reg.mu.Unlock()
	if entries != 0 || floors != 0 {
		t.Fatalf("registry kept %d entries and %d floors after the TTLs", entries, floors)
	}
}

// TestJoinEventTeamCap (T4): event_type=join opens a lease under the team cap; a full team
// gets a 400 and no stream event, while an already active identity may rejoin.
func TestJoinEventTeamCap(t *testing.T) {
	t.Parallel()
	reg, _ := newLeaseRegistryForTest()
	for _, id := range []string{"a1", "a2"} {
		if applied, full := reg.ApplyLifecycleTeamStateCapped("t", "ws", id, uint64(len(id)), true, bus.StateIdle, "on", 2); !applied || full {
			t.Fatalf("%s join: applied=%v full=%v", id, applied, full)
		}
	}
	if applied, full := reg.ApplyLifecycleTeamStateCapped("t", "ws", "a3", 10, true, bus.StateIdle, "on", 2); applied || !full {
		t.Fatalf("third join: applied=%v full=%v, want refused as full", applied, full)
	}
	if !reg.JoinBlockedByCap("t", "ws", "a3", 2) || reg.JoinBlockedByCap("t", "ws", "a1", 2) {
		t.Fatal("pre-check must block a new identity and allow an active one")
	}
	if applied, full := reg.ApplyLifecycleTeamStateCapped("t", "ws", "a1", 11, true, bus.StateWorking, "again", 2); !applied || full {
		t.Fatalf("active identity rejoin: applied=%v full=%v", applied, full)
	}

	// Over HTTP: a refused join is a 400 that leaves the stream untouched.
	ts, srv := startBridgeTestServer(t, testBridgeOpts{hubConfig: &hubConfig{teamCap: 1}})
	if code, msg := srv.presenceLeases().HubJoin("frontend-squad", "other_ws", "other_agent", 50); code != 202 {
		t.Fatalf("seed hub join = %d %s", code, msg)
	}
	before, err := srv.stream.Info(context.Background())
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	code, body := leasePost(t, ts.URL, "evt_join_full", bus.EventTypeJoin, bus.StateIdle, 0)
	if msg, _ := body["error"].(string); code != http.StatusBadRequest || !strings.Contains(msg, "team full") {
		t.Fatalf("join into a full team = %d %v, want 400 team full", code, body)
	}
	after, err := srv.stream.Info(context.Background())
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	if after.State.Msgs != before.State.Msgs {
		t.Fatalf("refused join published an event: msgs %d -> %d", before.State.Msgs, after.State.Msgs)
	}
}

// TestJoinEventReviveHTTP: leave -> heartbeat 400 (released text) -> join revives, and only
// the generation returned by the join renews.
func TestJoinEventReviveHTTP(t *testing.T) {
	t.Parallel()
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})
	if code, body := leasePost(t, ts.URL, "evt_rv_hb", bus.EventTypeHeartbeat, bus.StateIdle, 0); code != http.StatusAccepted {
		t.Fatalf("bootstrap heartbeat = %d %v", code, body)
	}
	if code, body := leasePost(t, ts.URL, "evt_rv_leave", bus.EventTypeLeave, bus.StateOffline, 0); code != http.StatusAccepted {
		t.Fatalf("leave = %d %v", code, body)
	}
	code, body := leasePost(t, ts.URL, "evt_rv_late", bus.EventTypeHeartbeat, bus.StateIdle, 0)
	if msg, _ := body["error"].(string); code != http.StatusBadRequest || !strings.Contains(msg, "released (agent left); send event_type=join or rejoin") {
		t.Fatalf("heartbeat after leave = %d %v", code, body)
	}
	code, body = leasePost(t, ts.URL, "evt_rv_join", bus.EventTypeJoin, bus.StateIdle, 0)
	seq, _ := body["seq"].(float64)
	if code != http.StatusAccepted || seq < 1 {
		t.Fatalf("join = %d %v", code, body)
	}
	if !leasePresent(t, srv, ts.URL) {
		t.Fatal("join must make the agent present")
	}
	if code, _ := leasePost(t, ts.URL, "evt_rv_hb0", bus.EventTypeHeartbeat, bus.StateIdle, 0); code != http.StatusBadRequest {
		t.Fatalf("gen0 heartbeat after join = %d, want 400", code)
	}
	if code, body := leasePost(t, ts.URL, "evt_rv_hbg", bus.EventTypeHeartbeat, bus.StateIdle, uint64(seq)); code != http.StatusAccepted {
		t.Fatalf("heartbeat with the join generation = %d %v", code, body)
	}
}

// TestHubGenRaceFree (T5, run with -race): concurrent hub joins and mixed heartbeats never
// race, a hub lease never has gen 0, and gen0 never renews one.
func TestHubGenRaceFree(t *testing.T) {
	t.Parallel()
	reg := newPresenceLeaseRegistry(nil)
	if code, _ := reg.HubJoin("t", "ws", "h", 50); code != 202 {
		t.Fatalf("seed hub join = %d", code)
	}
	seed, _ := leaseOf(reg, "t", "ws", "h")

	var gen0Renewed atomic.Int32
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			own := fmt.Sprintf("own-%d", i)
			for range 200 {
				reg.HubJoin("t", "ws", "h", 50)
				reg.HubJoin("t", "ws", own, 50)
				if reg.RenewLease("t", "ws", "h", 0, bus.StateIdle, "forged", 50) == renewOK {
					gen0Renewed.Add(1)
				}
				reg.RenewLease("t", "ws", "h", seed.gen+1000, bus.StateIdle, "forged", 50)
				reg.RenewLease("t", "ws", own, 0, bus.StateIdle, "forged", 50)
				reg.snapshot()
			}
		}()
	}
	wg.Wait()

	if n := gen0Renewed.Load(); n != 0 {
		t.Fatalf("gen0 heartbeat renewed a hub lease %d times", n)
	}
	reg.mu.Lock()
	defer reg.mu.Unlock()
	seen := map[uint64]string{}
	for k, e := range reg.entries {
		if !e.hubAgent {
			continue
		}
		if e.gen == 0 {
			t.Fatalf("hub lease %q has gen 0", k)
		}
		if other, dup := seen[e.gen]; dup {
			t.Fatalf("hub leases %q and %q share gen %d", k, other, e.gen)
		}
		seen[e.gen] = k
	}
	if e := reg.entries[hubLeaseKey("t", "ws", "h")]; e.gen != seed.gen || e.summary == "forged" {
		t.Fatalf("idempotent hub joins changed the lease: seed gen %d, now %+v", seed.gen, e)
	}
}

// TestHubGenIsolated: hub generations live in their own number space, so a generation
// taken from a stream sequence by an event join can never renew a hub-held lease.
func TestHubGenIsolated(t *testing.T) {
	t.Parallel()
	// Path 1: event join (seq 1) -> leave -> hub join. The old seq-valued gen stays dead.
	reg, _ := newLeaseRegistryForTest()
	reg.ApplyLifecycleTeamStateCapped("t", "ws", "a", 1, true, bus.StateIdle, "on", 50)
	reg.ApplyLifecycleTeamStateCapped("t", "ws", "a", 2, false, bus.StateOffline, "bye", 50)
	if code, msg := reg.HubJoin("t", "ws", "a", 50); code != 202 {
		t.Fatalf("hub join = %d %s", code, msg)
	}
	if res := reg.RenewLease("t", "ws", "a", 1, bus.StateIdle, "old", 50); res != renewStale {
		t.Fatalf("old event-join generation renewed a hub lease: %v", res)
	}
	if e, _ := leaseOf(reg, "t", "ws", "a"); e.gen < hubGenBase {
		t.Fatalf("hub gen %d is outside the hub namespace", e.gen)
	}

	// Path 2: hub join -> event join (seq 7). The hub lease keeps its generation and owner.
	reg2, _ := newLeaseRegistryForTest()
	reg2.HubJoin("t", "ws", "b", 50)
	hub, _ := leaseOf(reg2, "t", "ws", "b")
	if applied, _ := reg2.ApplyLifecycleTeamStateCapped("t", "ws", "b", 7, true, bus.StateWorking, "rejoin", 50); !applied {
		t.Fatal("event join on an active hub lease must still apply its state")
	}
	after, _ := leaseOf(reg2, "t", "ws", "b")
	if after.gen != hub.gen || !after.hubAgent || after.state != bus.StateWorking {
		t.Fatalf("event join changed the hub lease: before=%+v after=%+v", hub, after)
	}
	if res := reg2.RenewLease("t", "ws", "b", 7, bus.StateIdle, "old", 50); res != renewStale {
		t.Fatalf("event-join generation renewed a hub lease: %v", res)
	}
	if res := reg2.RenewLease("t", "ws", "b", hub.gen, bus.StateIdle, "ok", 50); res != renewOK {
		t.Fatalf("hub generation must keep renewing: %v", res)
	}

	// A plain lease that later hub-joins also moves into the hub namespace.
	reg2.ApplyLifecycleTeamStateCapped("t", "ws", "c", 3, true, bus.StateIdle, "on", 50)
	reg2.HubJoin("t", "ws", "c", 50)
	if e, _ := leaseOf(reg2, "t", "ws", "c"); e.gen < hubGenBase {
		t.Fatalf("upgraded lease kept stream-space gen %d", e.gen)
	}
}
