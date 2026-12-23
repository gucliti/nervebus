package main

import (
	"slices"
	"testing"
	"time"
)

func TestGenCacheLifecycle(t *testing.T) {
	t.Parallel()
	cur := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	c := &genCache[[]string]{
		ttl:   5 * time.Second,
		clone: slices.Clone[[]string],
		now:   func() time.Time { return cur },
	}

	// Empty cache miss returns gen=0.
	if _, gen, ok := c.Get(); ok || gen != 0 {
		t.Fatalf("expected initial miss gen=0, got ok=%v gen=%d", ok, gen)
	}

	// Non-nil empty slice still hits when valid=true.
	c.StoreIfCurrent(0, []string{})
	got, gen, ok := c.Get()
	if !ok || gen != 0 || got == nil || len(got) != 0 {
		t.Fatalf("expected valid empty slice hit, got ok=%v gen=%d got=%#v", ok, gen, got)
	}

	// Stale generation write is discarded after Invalidate.
	_, g1, _ := c.Get()
	c.Invalidate()
	c.StoreIfCurrent(g1, []string{"stale"})
	if _, g2, ok := c.Get(); ok || g2 <= g1 {
		t.Fatalf("stale store should be discarded, ok=%v g2=%d", ok, g2)
	}

	// Clone isolates caller mutations.
	_, g2, _ := c.Get()
	c.StoreIfCurrent(g2, []string{"a"})
	hit, _, ok := c.Get()
	if !ok {
		t.Fatal("expected hit")
	}
	hit[0] = "mutated"
	hit2, _, _ := c.Get()
	if hit2[0] != "a" {
		t.Fatalf("cache corrupted by caller mutation: %v", hit2)
	}

	// TTL expiration forces a miss without invalidation.
	cur = cur.Add(6 * time.Second)
	if _, _, ok := c.Get(); ok {
		t.Fatal("expected TTL expiration miss")
	}
}

func TestReconnectDispatcherFanout(t *testing.T) {
	t.Parallel()
	srv := &Server{}
	calledA := make(chan struct{}, 1)
	calledB := make(chan struct{}, 1)

	srv.reconnectMu.Lock()
	srv.onReconnect = append(srv.onReconnect,
		func() { calledA <- struct{}{} },
		func() { calledB <- struct{}{} },
	)
	srv.reconnectMu.Unlock()

	srv.dispatchReconnect()
	select {
	case <-calledA:
	case <-time.After(time.Second):
		t.Fatal("listener A not called")
	}
	select {
	case <-calledB:
	case <-time.After(time.Second):
		t.Fatal("listener B not called")
	}
}
