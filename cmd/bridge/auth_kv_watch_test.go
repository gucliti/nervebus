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
