package main

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
)

func sseIDs(out string) []uint64 {
	var ids []uint64
	for _, line := range strings.Split(out, "\n") {
		if !strings.HasPrefix(line, "id: ") {
			continue
		}
		if n, err := strconv.ParseUint(strings.TrimPrefix(line, "id: "), 10, 64); err == nil {
			ids = append(ids, n)
		}
	}
	return ids
}

func TestSSEHubFanout(t *testing.T) {
	e := newOrderedEnv(t)
	for i := 1; i <= 10; i++ {
		expectStatus(t, "POST", e.ts.URL+"/api/events", "tok-board-operator",
			`{"id":"evt_shared_fan_`+strconv.Itoa(i)+`","team":"team-a","ws":"ws_a","from":"pi_a","kind":"event","state":"idle","summary":"fan"}`, 202)
	}
	want := []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	for i := 0; i < 3; i++ {
		out := readSSEForTest(t, e.ts.URL, "/api/stream?since_seq=0", 250*time.Millisecond)
		got := sseIDs(out)
		if len(got) != len(want) {
			t.Fatalf("client %d got %d frames (%v), want %v", i, len(got), got, want)
		}
		for j := range want {
			if got[j] != want[j] {
				t.Fatalf("client %d order = %v, want %v", i, got, want)
			}
		}
	}
	waitConsumers(t, e.stream, 1)

	// Three live clients share the one reader; consumer count must not grow.
	closures := make([]func(), 0, 3)
	for i := 0; i < 3; i++ {
		resp, _, cancel := openSSE(t, e.ts.URL, "tok-board-operator")
		if resp.StatusCode != 200 {
			t.Fatalf("open SSE %d: %d", i, resp.StatusCode)
		}
		closures = append(closures, func() {
			cancel()
			_ = resp.Body.Close()
		})
	}
	waitConsumers(t, e.stream, 1)
	for _, c := range closures {
		c()
	}
}

func TestSSEMetricSharedReader(t *testing.T) {
	e := newOrderedEnv(t)
	r1, _, c1 := openSSE(t, e.ts.URL, "tok-board-operator")
	r2, _, c2 := openSSE(t, e.ts.URL, "tok-board-operator")
	if r1.StatusCode != http.StatusOK || r2.StatusCode != http.StatusOK {
		t.Fatalf("open SSE status = %d, %d", r1.StatusCode, r2.StatusCode)
	}
	testutil.WaitUntil(t, 5*time.Second, "two clients and one shared reader", func() bool {
		return e.srv.metrics.sseClients.Load() == 2 && e.srv.metrics.orderedConsumers.Load() == 1
	})
	c1()
	_ = r1.Body.Close()
	c2()
	_ = r2.Body.Close()
	testutil.WaitUntil(t, 5*time.Second, "clients closed while shared reader remains", func() bool {
		return e.srv.metrics.sseClients.Load() == 0 && e.srv.metrics.orderedConsumers.Load() == 1
	})
	if shared := e.srv.sharedSSE(); shared != nil {
		shared.cancel()
	}
	testutil.WaitUntil(t, 5*time.Second, "shared reader stopped", func() bool {
		return e.srv.metrics.orderedConsumers.Load() == 0
	})
}

func TestSSEHubReplay(t *testing.T) {
	e := newOrderedEnv(t)
	for i := 1; i <= 5; i++ {
		expectStatus(t, "POST", e.ts.URL+"/api/events", "tok-board-operator",
			`{"id":"evt_shared_rep_`+strconv.Itoa(i)+`","team":"team-a","ws":"ws_a","from":"pi_a","kind":"event","state":"idle","summary":"rep"}`, 202)
	}
	out := readSSEForTest(t, e.ts.URL, "/api/stream?last_n=2", 250*time.Millisecond)
	if got := sseIDs(out); len(got) != 2 || got[0] != 4 || got[1] != 5 {
		t.Fatalf("last_n=2 replay = %v, want [4 5]", got)
	}
	out = readSSEForTest(t, e.ts.URL, "/api/stream?since_seq=3", 250*time.Millisecond)
	if got := sseIDs(out); len(got) != 2 || got[0] != 4 || got[1] != 5 {
		t.Fatalf("since_seq=3 replay = %v, want [4 5]", got)
	}
	out = readSSEForTest(t, e.ts.URL, "/api/stream?since_seq=99", 250*time.Millisecond)
	if !strings.Contains(out, "event: reset") || !strings.Contains(out, `"reason":"reset"`) {
		t.Fatalf("future cursor must reset, got:\n%s", out)
	}
}

func readSSEForTest(t *testing.T, baseURL, path string, wait time.Duration) string {
	t.Helper()
	return testutil.ReadSSEPath(t, baseURL, path, "tok-board-operator", wait)
}

func TestSSEHubSlowClient(t *testing.T) {
	h := newSSEShared(&Server{})
	slowCtx, slowCancel := context.WithCancel(context.Background())
	fastCtx, fastCancel := context.WithCancel(context.Background())
	_, _, slow := h.subscribe(false, 0, 200, slowCancel)
	_, _, fast := h.subscribe(false, 0, 200, fastCancel)
	stopDrain := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopDrain:
				return
			case d := <-fast.ch:
				h.releaseBytes(fast, d.size)
			}
		}
	}()
	for i := 1; i <= 300; i++ {
		h.publish(&sseEvent{seq: uint64(i), size: 1, payload: []byte("{}")})
		if i%16 == 0 {
			time.Sleep(time.Millisecond)
		}
	}
	close(stopDrain)
	wg.Wait()
	if slowCtx.Err() == nil {
		t.Fatal("slow client queue overflow must cancel that client")
	}
	if fastCtx.Err() != nil {
		t.Fatal("fast client must not be disconnected by another client's overflow")
	}
	h.mu.Lock()
	_, fastStill := h.clients[fast]
	_, slowStill := h.clients[slow]
	h.mu.Unlock()
	if !fastStill || slowStill {
		t.Fatalf("client set after overflow: fast=%v slow=%v", fastStill, slowStill)
	}
	// Reconnect with Last-Event-ID inside the ring: replay is complete and ordered.
	_, reCancel := context.WithCancel(context.Background())
	defer reCancel()
	replay, reset, _ := h.subscribe(true, 0, 200, reCancel)
	if reset != nil || len(replay) != 300 {
		t.Fatalf("reconnect replay len=%d reset=%v, want 300/no reset", len(replay), reset)
	}
	for i, ev := range replay {
		if ev.seq != uint64(i+1) {
			t.Fatalf("reconnect order at %d = %d", i, ev.seq)
		}
	}
}

func TestSSEHubRing(t *testing.T) {
	h := newSSEShared(&Server{})
	for i := 1; i <= 2001; i++ {
		h.publish(&sseEvent{seq: uint64(i), size: 1, payload: []byte("{}")})
	}
	_, cancel := context.WithCancel(context.Background())
	defer cancel()
	replay, reset, client := h.subscribe(true, 0, 200, cancel)
	if reset == nil || reset.Reason != "evicted" || reset.FirstSeq != 2 || reset.LastSeq != 2001 {
		t.Fatalf("ring eviction reset = %+v, want evicted 2..2001", reset)
	}
	if len(replay) != 2000 || replay[0].seq != 2 || replay[1999].seq != 2001 {
		t.Fatalf("ring replay = %d first=%d last=%d", len(replay), replay[0].seq, replay[1999].seq)
	}
	// Reader recovery clears the ring and emits a reset delivery without an OK cursor.
	h.resetForReconnect()
	select {
	case d := <-client.ch:
		if d.reset == nil || d.reset.Reason != "reset" {
			t.Fatalf("reset delivery = %+v", d)
		}
	default:
		t.Fatal("reader reset must enqueue a reset frame")
	}
	h.removeClient(client)
	h.mu.Lock()
	count := h.ringCount
	h.mu.Unlock()
	if count != 0 {
		t.Fatalf("ring count after reset = %d", count)
	}
}

func TestSSEHubRecreate(t *testing.T) {
	e := newOrderedEnv(t)
	resp, br, cancel := openSSE(t, e.ts.URL, "tok-board-operator")
	defer func() {
		cancel()
		_ = resp.Body.Close()
	}()
	ctx := context.Background()
	if _, err := e.js.Publish(ctx, "agents.inbox.team-a.request", []byte(`{"id":"evt_before_wipe","team":"team-a","ws":"ws_a","from":"pi_a","kind":"event","state":"idle","summary":"before"}`)); err != nil {
		t.Fatalf("publish before wipe: %v", err)
	}
	if !sseDelivers(t, br, "evt_before_wipe", 5*time.Second) {
		t.Fatal("timed out waiting for evt_before_wipe")
	}

	if err := e.js.DeleteStream(ctx, bus.StreamName); err != nil {
		t.Fatalf("delete stream: %v", err)
	}
	if _, err := e.js.CreateOrUpdateStream(ctx, bus.StreamConfig()); err != nil {
		t.Fatalf("recreate stream: %v", err)
	}
	if !sseDelivers(t, br, "event: reset", 5*time.Second) {
		t.Fatal("timed out waiting for reset")
	}
	if _, err := e.js.Publish(ctx, "agents.inbox.team-a.request", []byte(`{"id":"evt_after_wipe","team":"team-a","ws":"ws_a","from":"pi_a","kind":"event","state":"idle","summary":"after"}`)); err != nil {
		t.Fatalf("publish after wipe: %v", err)
	}
	if !sseDelivers(t, br, "evt_after_wipe", 5*time.Second) {
		t.Fatal("timed out waiting for evt_after_wipe")
	}
}
