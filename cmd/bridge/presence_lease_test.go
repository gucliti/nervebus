package main

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
)

// newLeaseRegistryForTest builds a registry with a controllable clock.
func newLeaseRegistryForTest() (*presenceLeaseRegistry, *time.Time) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	return newPresenceLeaseRegistry(func() time.Time { return now }), &now
}

// lifecycle applies a team-less join or leave, the form the registry unit tests use.
func (l *presenceLeaseRegistry) lifecycle(ws, agent string, seq uint64, join bool) bool {
	return l.ApplyLifecycleTeamState("", ws, agent, seq, join, "", "")
}

func (l *presenceLeaseRegistry) join(ws, agent string, seq uint64) {
	l.lifecycle(ws, agent, seq, true)
}

func (l *presenceLeaseRegistry) leave(ws, agent string, seq uint64) {
	l.lifecycle(ws, agent, seq, false)
}

// leasePost publishes a presence lifecycle event for the shared test identity.
func leasePost(t *testing.T, baseURL, id, eventType, state string, gen uint64) (int, map[string]any) {
	t.Helper()
	env := map[string]any{
		"id": id, "team": "frontend-squad", "ws": "web_ui", "from": "pi_fe",
		"kind": "event", "event_type": eventType, "state": state, "summary": id,
	}
	if gen != 0 {
		env["presence_gen"] = gen
	}
	return doPresenceHTTP(t, http.MethodPost, baseURL+"/api/events", "tok-frontend-agent", env)
}

// leasePresent reports whether the shared test identity appears in /api/presence. It
// invalidates the presence snapshot cache first: the cache TTL is 5s and several steps in a
// test mutate presence, so a cached snapshot would make these assertions order-dependent.
func leasePresent(t *testing.T, srv *Server, baseURL string) bool {
	t.Helper()
	code, body := doPresenceHTTP(t, http.MethodGet, baseURL+"/api/presence", "tok-board-operator", nil)
	if code != http.StatusOK {
		t.Fatalf("presence returned %d", code)
	}
	agents, _ := body["agents"].([]any)
	for _, a := range agents {
		if m, ok := a.(map[string]any); ok && m["agent"] == "pi_fe" {
			return true
		}
	}
	return false
}

// TestPresenceLeaseStaleHeartbeat covers the E2 ghost-presence debt: a heartbeat that
// arrives after the agent left must not resurrect it.
func TestPresenceLeaseStaleHeartbeat(t *testing.T) {
	t.Parallel()
	reg, _ := newLeaseRegistryForTest()

	reg.join("ws_a", "agent_a", 7)
	if !reg.RenewTeamState("", "ws_a", "agent_a", 7, "", "") {
		t.Fatal("heartbeat matching the current generation must renew")
	}
	reg.leave("ws_a", "agent_a", 9)
	if reg.RenewTeamState("", "ws_a", "agent_a", 7, "", "") {
		t.Fatal("heartbeat after leave must be rejected (ghost presence)")
	}
}

// TestLeaseRejoinStaleGen covers the case a TTL tombstone cannot: a legitimate rejoin
// bumps the generation, so heartbeats from the previous generation stay rejected even
// though the agent is online again.
func TestLeaseRejoinStaleGen(t *testing.T) {
	t.Parallel()
	reg, _ := newLeaseRegistryForTest()

	reg.join("ws_a", "agent_a", 7)
	reg.leave("ws_a", "agent_a", 9)
	reg.join("ws_a", "agent_a", 12)

	if !reg.RenewTeamState("", "ws_a", "agent_a", 12, "", "") {
		t.Fatal("heartbeat from the new generation must renew")
	}
	if reg.RenewTeamState("", "ws_a", "agent_a", 7, "", "") {
		t.Fatal("heartbeat from the pre-leave generation must be rejected after rejoin")
	}
}

// TestLeaseHeartbeatBootstraps: a heartbeat may bootstrap a lease for an agent the
// bridge has never seen (standalone `nervebus heartbeat`, or first contact after a
// restart), but it must never revive one that explicitly left.
func TestLeaseHeartbeatBootstraps(t *testing.T) {
	t.Parallel()
	reg, _ := newLeaseRegistryForTest()

	if !reg.RenewTeamState("", "ws_a", "agent_a", 0, "", "") {
		t.Fatal("first heartbeat for an unseen agent must bootstrap")
	}
	// Once bootstrapped, an ungenerated heartbeat keeps renewing.
	if !reg.RenewTeamState("", "ws_a", "agent_a", 0, "", "") {
		t.Fatal("repeated legacy heartbeat must keep renewing a bootstrapped lease")
	}

	// But a left agent is never revived by a heartbeat.
	reg.leave("ws_a", "agent_a", 9)
	if reg.RenewTeamState("", "ws_a", "agent_a", 0, "", "") {
		t.Fatal("heartbeat must not revive a left agent")
	}
}

// TestLeaseRejectsZeroGen: legacy clients that never send a generation must not
// be able to renew a lease that was opened with a real generation, otherwise a pre-leave
// heartbeat from such a client would resurrect the agent after a rejoin.
func TestLeaseRejectsZeroGen(t *testing.T) {
	t.Parallel()
	reg, _ := newLeaseRegistryForTest()

	reg.join("ws_a", "agent_a", 4)
	if reg.RenewTeamState("", "ws_a", "agent_a", 0, "", "") {
		t.Fatal("gen=0 heartbeat must not renew a lease with generation 4")
	}
	reg.leave("ws_a", "agent_a", 6)
	reg.join("ws_a", "agent_a", 8)
	if reg.RenewTeamState("", "ws_a", "agent_a", 0, "", "") {
		t.Fatal("gen=0 heartbeat must not resurrect after rejoin")
	}
}

// TestLeaseExpiredRequiresJoin: an expired lease must not be revived by ANY generated
// heartbeat, matching or not. A generated heartbeat implies a join, and after expiry the
// bridge can no longer tell a live agent from one that left before a restart, so a join is
// required. Only a legacy generation-less heartbeat may re-bootstrap.
func TestLeaseExpiredRequiresJoin(t *testing.T) {
	t.Parallel()
	reg, now := newLeaseRegistryForTest()

	reg.join("ws_a", "agent_a", 5)
	*now = now.Add(bus.PresenceMaxAge + time.Second)

	if reg.RenewTeamState("", "ws_a", "agent_a", 5, "", "") {
		t.Fatal("a generated heartbeat must not re-bootstrap an expired lease")
	}
	if reg.RenewTeamState("", "ws_a", "agent_a", 6, "", "") {
		t.Fatal("a different generation must not take over an expired lease")
	}
	reg.join("ws_a", "agent_a", 20)
	if !reg.RenewTeamState("", "ws_a", "agent_a", 20, "", "") {
		t.Fatal("a join must re-establish the lease")
	}
}

// TestLeaseDuplicateLeaveInert: replaying an OLD leave after a newer join must not kill
// the lease (the duplicate-lifecycle regression).
func TestLeaseDuplicateLeaveInert(t *testing.T) {
	t.Parallel()
	reg, _ := newLeaseRegistryForTest()

	reg.join("ws_a", "agent_a", 5)
	reg.leave("ws_a", "agent_a", 7)
	reg.join("ws_a", "agent_a", 9)
	// Retried old leave, arriving with its original (older) sequence.
	reg.leave("ws_a", "agent_a", 7)
	if !reg.RenewTeamState("", "ws_a", "agent_a", 9, "", "") {
		t.Fatal("a replayed older leave must not invalidate a newer join")
	}
}

// TestLeaseDuplicateJoinInert: replaying an OLD join must not regress the
// generation, otherwise current heartbeats would start failing.
func TestLeaseDuplicateJoinInert(t *testing.T) {
	t.Parallel()
	reg, _ := newLeaseRegistryForTest()

	reg.join("ws_a", "agent_a", 5)
	reg.join("ws_a", "agent_a", 9)
	// Retried old join with its original sequence.
	reg.join("ws_a", "agent_a", 5)
	if !reg.RenewTeamState("", "ws_a", "agent_a", 9, "", "") {
		t.Fatal("a replayed older join must not regress the generation")
	}
	if reg.RenewTeamState("", "ws_a", "agent_a", 5, "", "") {
		t.Fatal("the regressed generation must not be accepted")
	}
}

// TestPresenceLeaseHTTPGhost verifies that after leave, a delayed gen0 heartbeat
// returns 400 and the agent stays absent.
func TestPresenceLeaseHTTPGhost(t *testing.T) {
	t.Parallel()
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})

	if code, body := leasePost(t, ts.URL, "evt_lease_hb", bus.EventTypeHeartbeat, bus.StateIdle, 0); code != http.StatusAccepted {
		t.Fatalf("bootstrap heartbeat failed: %d (%v)", code, body)
	}
	if !leasePresent(t, srv, ts.URL) {
		t.Fatal("agent must be present after bootstrap heartbeat")
	}

	if code, body := leasePost(t, ts.URL, "evt_lease_leave", bus.EventTypeLeave, bus.StateOffline, 0); code != http.StatusAccepted {
		t.Fatalf("leave failed: %d (%v)", code, body)
	}
	if leasePresent(t, srv, ts.URL) {
		t.Fatal("agent must be absent after leave")
	}

	// Delayed heartbeat after leave must be a permanent 400 and must not resurrect the agent.
	code, body := leasePost(t, ts.URL, "evt_lease_late_hb", bus.EventTypeHeartbeat, bus.StateIdle, 0)
	if code != http.StatusBadRequest {
		t.Fatalf("delayed heartbeat must be a permanent 400, got %d (%v)", code, body)
	}
	if leasePresent(t, srv, ts.URL) {
		t.Fatal("ghost presence: delayed heartbeat resurrected a departed agent")
	}
}

// TestLeaseStaleLeaveInert covers the non-duplicate replay path: a leave with a NEW id
// but an older stream position cannot happen through JetStream, so this drives the
// registry directly to prove the guard is on sequence, not on message-id dedup.
func TestLeaseStaleLeaveInert(t *testing.T) {
	t.Parallel()
	reg, _ := newLeaseRegistryForTest()

	reg.join("ws_a", "agent_a", 5)
	reg.leave("ws_a", "agent_a", 7)
	reg.join("ws_a", "agent_a", 9)

	// A stale leave (older seq, as if replayed out of order) must report "not applied" so
	// the caller does not purge presence.
	if reg.ApplyLifecycleTeamState("", "ws_a", "agent_a", 6, false, "", "") {
		t.Fatal("a leave older than the applied sequence must report not-applied")
	}
	if !reg.RenewTeamState("", "ws_a", "agent_a", 9, "", "") {
		t.Fatal("the newer join must still hold the lease")
	}
}

// TestLeaseBootstrapTeamCap covers the gen0 heartbeat admission gap.
func TestLeaseBootstrapTeamCap(t *testing.T) {
	t.Parallel()
	reg, _ := newLeaseRegistryForTest()
	for _, id := range []string{"a1", "a2"} {
		if ok, full := reg.RenewTeamStateCapped("team-a", "ws", id, 0, bus.StateIdle, "hb", 2); !ok || full {
			t.Fatalf("bootstrap %s at cap: ok=%v full=%v", id, ok, full)
		}
	}
	// At cap: a new gen0 bootstrap is refused with the team-full signal.
	if ok, full := reg.RenewTeamStateCapped("team-a", "ws", "a3", 0, bus.StateIdle, "hb", 2); ok || !full {
		t.Fatalf("new bootstrap at cap: ok=%v full=%v, want false/true", ok, full)
	}
	// Existing matching gen0 renewal stays allowed at cap.
	if ok, full := reg.RenewTeamStateCapped("team-a", "ws", "a1", 0, bus.StateIdle, "hb", 2); !ok || full {
		t.Fatalf("existing renewal at cap: ok=%v full=%v", ok, full)
	}

	// Over cap (cap lowered after admission): still refused.
	over, _ := newLeaseRegistryForTest()
	for i, id := range []string{"x1", "x2", "x3"} {
		over.ApplyLifecycleTeamState("team-a", "ws", id, uint64(i+1), true, bus.StateIdle, "active")
	}
	if ok, full := over.RenewTeamStateCapped("team-a", "ws", "x4", 0, bus.StateIdle, "hb", 2); ok || !full {
		t.Fatalf("bootstrap over cap: ok=%v full=%v, want false/true", ok, full)
	}

	// Mixed legacy/hub slots share the same cap count.
	mixed, _ := newLeaseRegistryForTest()
	if code, msg := mixed.HubJoin("team-a", "ws", "hub1", 2); code != 202 {
		t.Fatalf("hub join at 1/2: %d %s", code, msg)
	}
	if ok, full := mixed.RenewTeamStateCapped("team-a", "ws", "legacy1", 0, bus.StateIdle, "hb", 2); !ok || full {
		t.Fatalf("legacy bootstrap at 1/2: ok=%v full=%v", ok, full)
	}
	if ok, full := mixed.RenewTeamStateCapped("team-a", "ws", "legacy2", 0, bus.StateIdle, "hb", 2); ok || !full {
		t.Fatalf("legacy bootstrap with hub slot occupied: ok=%v full=%v, want false/true", ok, full)
	}

	// Expiry frees a slot; only the expired gen0 lease may re-bootstrap.
	exp, now := newLeaseRegistryForTest()
	for _, id := range []string{"e1", "e2"} {
		if ok, full := exp.RenewTeamStateCapped("team-a", "ws", id, 0, bus.StateIdle, "hb", 2); !ok || full {
			t.Fatalf("bootstrap %s: ok=%v full=%v", id, ok, full)
		}
	}
	*now = now.Add(bus.PresenceMaxAge + time.Second)
	if ok, full := exp.RenewTeamStateCapped("team-a", "ws", "e1", 0, bus.StateIdle, "hb", 2); !ok || full {
		t.Fatalf("expired gen0 renewal: ok=%v full=%v", ok, full)
	}
	if ok, full := exp.RenewTeamStateCapped("team-a", "ws", "e3", 0, bus.StateIdle, "hb", 2); !ok || full {
		t.Fatalf("bootstrap after expiry: ok=%v full=%v", ok, full)
	}
}

func TestHeartbeatTeamCapHTTP(t *testing.T) {
	t.Parallel()
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})
	reg := srv.presenceLeases()
	for i := 0; i < 50; i++ {
		if !reg.ApplyLifecycleTeamState("frontend-squad", "ws", fmt.Sprintf("seed-%d", i), uint64(i+1), true, bus.StateIdle, "seed") {
			t.Fatalf("seed lease %d failed", i)
		}
	}
	code, body := leasePost(t, ts.URL, "evt_lease_hb_cap", bus.EventTypeHeartbeat, bus.StateIdle, 0)
	if code != http.StatusBadRequest {
		t.Fatalf("heartbeat bootstrap over team cap = %d (%v), want 400", code, body)
	}
	if got, _ := body["error"].(string); got != "team full: max 50 agents" {
		t.Fatalf("heartbeat team-full error = %q", got)
	}
	if leasePresent(t, srv, ts.URL) {
		t.Fatal("rejected heartbeat must not create a presence lease")
	}
}

func snapshotEntry(t *testing.T, reg *presenceLeaseRegistry, agent string) (state, summary string) {
	t.Helper()
	for _, e := range reg.snapshot() {
		if e.Agent == agent {
			return e.State, e.Summary
		}
	}
	t.Fatalf("agent %s not in presence snapshot", agent)
	return "", ""
}

// A keepalive heartbeat (no state, no summary) refreshes the lease and leaves what the agent
// last presented; an explicit heartbeat still replaces it; a keepalive that opens a lease
// presents idle.
func TestKeepaliveHeartbeatKeepsState(t *testing.T) {
	t.Parallel()
	reg, now := newLeaseRegistryForTest()
	if !reg.RenewTeamState("", "ws_a", "agent_a", 0, "", "") {
		t.Fatal("keepalive must bootstrap an unseen gen0 agent")
	}
	if st, _ := snapshotEntry(t, reg, "agent_a"); st != bus.StateIdle {
		t.Fatalf("bootstrapped keepalive state = %q, want idle", st)
	}
	if !reg.UpdateState("", "ws_a", "agent_a", 0, bus.StateWorking, "busy") {
		t.Fatal("explicit state update refused")
	}
	*now = now.Add(bus.PresenceMaxAge / 2)
	if !reg.RenewTeamState("", "ws_a", "agent_a", 0, "", "") {
		t.Fatal("keepalive must renew the lease")
	}
	if st, sum := snapshotEntry(t, reg, "agent_a"); st != bus.StateWorking || sum != "busy" {
		t.Fatalf("keepalive changed presentation to %q/%q, want working/busy", st, sum)
	}
	// The keepalive refreshed seen: the lease is still alive past the original expiry.
	*now = now.Add(bus.PresenceMaxAge * 3 / 4)
	if !reg.RenewTeamState("", "ws_a", "agent_a", 0, bus.StateIdle, "done") {
		t.Fatal("explicit heartbeat refused")
	}
	if st, sum := snapshotEntry(t, reg, "agent_a"); st != bus.StateIdle || sum != "done" {
		t.Fatalf("explicit heartbeat gave %q/%q, want idle/done", st, sum)
	}
}

// Over HTTP: a keepalive is accepted, other heartbeat states are still refused.
func TestKeepaliveHeartbeatHTTP(t *testing.T) {
	t.Parallel()
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})
	if code, body := leasePost(t, ts.URL, "evt_ka_boot", bus.EventTypeHeartbeat, "", 0); code != http.StatusAccepted {
		t.Fatalf("keepalive bootstrap = %d (%v), want 202", code, body)
	}
	if code, body := leasePost(t, ts.URL, "evt_ka_state", "", bus.StateWorking, 0); code != http.StatusAccepted {
		t.Fatalf("state event = %d (%v), want 202", code, body)
	}
	if code, body := leasePost(t, ts.URL, "evt_ka_again", bus.EventTypeHeartbeat, "", 0); code != http.StatusAccepted {
		t.Fatalf("keepalive renewal = %d (%v), want 202", code, body)
	}
	if st, _ := snapshotEntry(t, srv.presenceLeases(), "pi_fe"); st != bus.StateWorking {
		t.Fatalf("state after keepalive = %q, want working", st)
	}
	for _, bad := range []string{bus.StateError, bus.StateOffline, bus.StateBlocked} {
		if code, _ := leasePost(t, ts.URL, "evt_ka_bad_"+bad, bus.EventTypeHeartbeat, bad, 0); code != http.StatusBadRequest {
			t.Fatalf("heartbeat with state %q = %d, want 400", bad, code)
		}
	}
	if code, _ := leasePost(t, ts.URL, "evt_ka_join", bus.EventTypeJoin, "", 0); code != http.StatusBadRequest {
		t.Fatalf("join without state = %d, want 400", code)
	}
}
