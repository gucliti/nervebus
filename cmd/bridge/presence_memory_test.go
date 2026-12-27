package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime/debug"
	"sort"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
)

func raceInstrumented() bool {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range info.Settings {
		if s.Key == "-race" {
			return s.Value == "true"
		}
	}
	return false
}

func presenceP95(d []time.Duration) time.Duration {
	if len(d) == 0 {
		return 0
	}
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	idx := int(float64(len(d)) * 0.95)
	if idx >= len(d) {
		idx = len(d) - 1
	}
	return d[idx]
}

func TestPresenceMemState(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	reg := newPresenceLeaseRegistry(func() time.Time { return now })
	if !reg.ApplyLifecycleTeamState("team-a", "ws1", "a1", 1, true, bus.StateIdle, "online") {
		t.Fatal("join a1 failed")
	}
	if !reg.ApplyLifecycleTeamState("team-b", "ws2", "a2", 1, true, bus.StateWorking, "busy") {
		t.Fatal("join a2 failed")
	}
	if !reg.UpdateState("team-b", "ws2", "a2", 2, bus.StateDone, "finished") {
		t.Fatal("state update failed")
	}
	if !reg.RenewTeamState("team-a", "ws1", "a1", 1, bus.StateWorking, "working") {
		t.Fatal("heartbeat renew failed")
	}
	snap := reg.snapshot()
	if len(snap) != 2 || snap[0].Team != "team-a" || snap[1].Team != "team-b" {
		t.Fatalf("snapshot not sorted/complete: %+v", snap)
	}
	if snap[0].State != bus.StateWorking || snap[0].Summary != "working" || snap[1].State != bus.StateDone || snap[1].Summary != "finished" {
		t.Fatalf("state/summary not updated: %+v", snap)
	}
	if _, err := time.Parse("2006-01-02T15:04:05.000Z", snap[0].TS); err != nil {
		t.Fatalf("presence ts invalid: %q", snap[0].TS)
	}

	now = now.Add(bus.PresenceMaxAge + time.Second)
	if got := reg.snapshot(); len(got) != 0 {
		t.Fatalf("expired snapshot = %d entries, want 0", len(got))
	}
	// A restart is a fresh registry: empty until rejoin/heartbeat rebuilds it.
	restarted := newPresenceLeaseRegistry(func() time.Time { return now })
	if got := restarted.snapshot(); len(got) != 0 {
		t.Fatalf("restarted snapshot = %d, want empty", len(got))
	}
	if !restarted.RenewTeamState("team-a", "ws1", "a1", 0, bus.StateIdle, "bootstrap") {
		t.Fatal("legacy bootstrap heartbeat failed")
	}
	if got := restarted.snapshot(); len(got) != 1 {
		t.Fatalf("heartbeat rebuild = %d, want 1", len(got))
	}
	// Explicit leave removes immediately.
	if !restarted.ApplyLifecycleTeamState("team-a", "ws1", "a1", 1, false, bus.StateOffline, "bye") {
		t.Fatal("leave failed")
	}
	if got := restarted.snapshot(); len(got) != 0 {
		t.Fatalf("snapshot after leave = %d, want 0", len(got))
	}
}

func presenceLeaseRegistryForSize(size int) *presenceLeaseRegistry {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	reg := newPresenceLeaseRegistry(func() time.Time { return now })
	for i := 0; i < size; i++ {
		reg.ApplyLifecycleTeamState(fmt.Sprintf("team-%02d", i%50), "ws", fmt.Sprintf("agent-%04d", i), uint64(i+1), true, bus.StateIdle, "online")
	}
	return reg
}

func TestPresenceMemorySnapshotLatency(t *testing.T) {
	if raceInstrumented() {
		t.Skip("wall-clock p95 thresholds are measured without the race detector")
	}
	for _, size := range []int{500, 2000} {
		reg := presenceLeaseRegistryForSize(size)
		for i := 0; i < 5; i++ {
			_ = reg.snapshot()
		}
		samples := make([]time.Duration, 0, 40)
		for i := 0; i < 40; i++ {
			start := time.Now()
			snap := reg.snapshot()
			samples = append(samples, time.Since(start))
			if len(snap) != size {
				t.Fatalf("size %d: snapshot entries=%d", size, len(snap))
			}
		}
		if p95 := presenceP95(samples); p95 > 10*time.Millisecond {
			t.Fatalf("size %d: snapshot build p95=%s > 10ms", size, p95)
		} else {
			t.Logf("size %d: snapshot build p95=%s", size, p95)
		}
	}
}

func TestPresenceMemoryHTTPLatency(t *testing.T) {
	if raceInstrumented() {
		t.Skip("wall-clock p95 thresholds are measured without the race detector")
	}
	for _, size := range []int{500, 2000} {
		reg := presenceLeaseRegistryForSize(size)
		srv := &Server{auth: NewDisabledAuth(), presence: presenceState{leases: reg}, shutdownCtx: context.Background()}
		ts := httptest.NewServer(srv.newHandler(nil))
		for i := 0; i < 3; i++ {
			resp, err := http.Get(ts.URL + "/api/presence")
			if err != nil {
				ts.Close()
				t.Fatalf("warm GET: %v", err)
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
		samples := make([]time.Duration, 0, 30)
		for i := 0; i < 30; i++ {
			start := time.Now()
			resp, err := http.Get(ts.URL + "/api/presence")
			if err != nil {
				ts.Close()
				t.Fatalf("GET: %v", err)
			}
			var body struct {
				Agents []json.RawMessage `json:"agents"`
			}
			err = json.NewDecoder(resp.Body).Decode(&body)
			_ = resp.Body.Close()
			samples = append(samples, time.Since(start))
			if err != nil || len(body.Agents) != size {
				ts.Close()
				t.Fatalf("size %d: agents=%d err=%v", size, len(body.Agents), err)
			}
		}
		ts.Close()
		if p95 := presenceP95(samples); p95 > 50*time.Millisecond {
			t.Fatalf("size %d: HTTP p95=%s > 50ms", size, p95)
		} else {
			t.Logf("size %d: HTTP p95=%s", size, p95)
		}
	}
}
