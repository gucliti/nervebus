package main

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/nats-io/nats.go/jetstream"
)

// countingKV wraps a jetstream.KeyValue and counts ListKeys (the review-scan
// entry point) calls, adding a delay so concurrent deriveReviews callers overlap.
type countingKV struct {
	jetstream.KeyValue
	scans atomic.Int64
	delay time.Duration
}

func (c *countingKV) ListKeys(ctx context.Context, opts ...jetstream.WatchOpt) (jetstream.KeyLister, error) {
	c.scans.Add(1)
	if c.delay > 0 {
		select {
		case <-time.After(c.delay):
		case <-ctx.Done():
		}
	}
	return c.KeyValue.ListKeys(ctx, opts...)
}

// TestDeriveReviewsSingleflight: with a cold snapshot cache,
// N concurrent deriveReviews callers must trigger exactly ONE KV scan; a warm
// cache triggers zero.
func TestDeriveReviewsSingleflight(t *testing.T) {
	t.Parallel()
	natsURL := startLocalNATS(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	nc, js, stream, err := bus.ConnectAndEnsureStream(ctx, natsURL, "bridge-sf-test")
	if err != nil {
		t.Fatalf("connect nats: %v", err)
	}
	t.Cleanup(nc.Close)
	kv, err := bus.EnsureReviewKV(ctx, js)
	if err != nil {
		t.Fatalf("ensure review kv: %v", err)
	}

	ckv := &countingKV{KeyValue: kv, delay: 150 * time.Millisecond}
	srv := &Server{nc: nc, js: js, stream: stream, reviewKV: ckv, auth: NewDisabledAuth()}

	const n = 8
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, errs[i] = srv.deriveReviews(context.Background())
		}(i)
	}
	wg.Wait()
	for i, e := range errs {
		if e != nil {
			t.Fatalf("deriveReviews[%d] error: %v", i, e)
		}
	}

	if got := ckv.scans.Load(); got != 1 {
		t.Fatalf("expected exactly 1 KV scan for %d concurrent cold readers (singleflight), got %d", n, got)
	}

	// A second wave on the warm cache must add zero scans.
	ckv.scans.Store(0)
	for i := 0; i < n; i++ {
		if _, err := srv.deriveReviews(context.Background()); err != nil {
			t.Fatalf("warm deriveReviews[%d] error: %v", i, err)
		}
	}
	if got := ckv.scans.Load(); got != 0 {
		t.Fatalf("expected 0 KV scans on warm cache, got %d", got)
	}
}

// TestReviewsSingleflightCancel: caller A's context is cancelled
// (WithCancel) mid-scan while caller B still succeeds from the shared scan.
func TestReviewsSingleflightCancel(t *testing.T) {
	t.Parallel()
	natsURL := startLocalNATS(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	nc, js, stream, err := bus.ConnectAndEnsureStream(ctx, natsURL, "bridge-sf-ctx")
	if err != nil {
		t.Fatalf("connect nats: %v", err)
	}
	t.Cleanup(nc.Close)
	kv, err := bus.EnsureReviewKV(ctx, js)
	if err != nil {
		t.Fatalf("ensure review kv: %v", err)
	}

	ckv := &countingKV{KeyValue: kv, delay: 300 * time.Millisecond}
	srv := &Server{nc: nc, js: js, stream: stream, reviewKV: ckv, auth: NewDisabledAuth()}

	callerCtx, cancelCaller := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	var waiterErr error
	wg.Add(2)
	go func() {
		defer wg.Done()
		// Caller A leads the flight and is cancelled mid-scan.
		_, _ = srv.deriveReviews(callerCtx)
	}()
	go func() {
		defer wg.Done()
		time.Sleep(50 * time.Millisecond)
		// Caller B joins the same flight and must still succeed.
		_, waiterErr = srv.deriveReviews(context.Background())
	}()
	time.Sleep(80 * time.Millisecond)
	cancelCaller()
	wg.Wait()

	if waiterErr != nil {
		t.Fatalf("caller B must still get the shared scan result after caller A ctx cancelled: %v", waiterErr)
	}
	if got := ckv.scans.Load(); got != 1 {
		t.Fatalf("expected exactly 1 shared KV scan, got %d", got)
	}
}
