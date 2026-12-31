package main

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/testutil"
	"github.com/nats-io/nats.go/jetstream"
)

// closedWatcher is a KV watcher whose update channel is already closed.
type closedWatcher struct{ ch chan jetstream.KeyValueEntry }

func newClosedWatcher() closedWatcher {
	ch := make(chan jetstream.KeyValueEntry)
	close(ch)
	return closedWatcher{ch: ch}
}

func (closedWatcher) Context() context.Context { return context.Background() }
func (w closedWatcher) Updates() <-chan jetstream.KeyValueEntry {
	return w.ch
}
func (closedWatcher) Stop() error { return nil }

// flakyWatchKV makes its first closeFirst watchers end right after they open.
type flakyWatchKV struct {
	jetstream.KeyValue
	closeFirst int64
	watches    atomic.Int64
}

func (f *flakyWatchKV) Watch(ctx context.Context, keys string, opts ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	if f.watches.Add(1) <= f.closeFirst {
		return newClosedWatcher(), nil
	}
	return f.KeyValue.Watch(ctx, keys, opts...)
}

// gatedGetKV holds the first Get after it has read its value, so a read that began before an
// outage can finish after it.
type gatedGetKV struct {
	jetstream.KeyValue
	gated   atomic.Bool
	read    chan struct{} // closed once the first Get holds its value
	release chan struct{} // closed to let that Get return
}

func (g *gatedGetKV) Get(ctx context.Context, key string) (jetstream.KeyValueEntry, error) {
	e, err := g.KeyValue.Get(ctx, key)
	if g.gated.CompareAndSwap(false, true) {
		close(g.read)
		<-g.release
	}
	return e, err
}

// A read that began before the KV disappeared and answers after a failed read must not mark
// the control plane healthy again: the newer failure is the current state.
func TestKVStaleRead(t *testing.T) {
	t.Parallel()
	s := startKVStack(t, "team-a")
	g := &gatedGetKV{KeyValue: s.k.kv, read: make(chan struct{}), release: make(chan struct{})}
	k := newKVAuth(g, NewDisabledAuth(), nil)
	ctx := context.Background()
	done := make(chan struct{})
	go func() {
		defer close(done)
		k.resync(ctx, "stale")
	}()
	select {
	case <-g.read:
	case <-time.After(10 * time.Second):
		t.Fatal("the first read never reached the KV")
	}
	if err := s.srv.js.DeleteKeyValue(ctx, authBucket); err != nil {
		t.Fatal(err)
	}
	k.resync(ctx, "outage")
	if k.Healthy() {
		t.Fatal("a failed read must mark the KV unhealthy")
	}
	close(g.release)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the held read never finished")
	}
	if k.Healthy() {
		t.Fatal("a read that began before the outage marked the KV healthy again")
	}
}

// A watcher that ends is re-opened at once and followed by a full read, so a dropped watch
// does not wait for the long resync interval; one that closes right after opening is
// re-opened with a growing pause instead of a spin.
func TestKVWatchReopenResync(t *testing.T) {
	s := startKVStack(t, "team-a")
	fk := &flakyWatchKV{KeyValue: s.k.kv, closeFirst: 3}
	k := newKVAuth(fk, NewDisabledAuth(), nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := k.Run(ctx, time.Hour)
	defer func() {
		cancel()
		<-done
	}()
	testutil.WaitUntil(t, 3*time.Second, "resync after the watcher was re-opened", func() bool { return k.syncs.Load() >= 1 })
	testutil.WaitUntil(t, 5*time.Second, "a live watcher after the failures", func() bool { return fk.watches.Load() >= 4 })
	if n := fk.watches.Load(); n > 8 {
		t.Fatalf("%d watcher opens, want a bounded backoff", n)
	}
}
