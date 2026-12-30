package main

import (
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/testutil"
	"github.com/nats-io/nats.go/jetstream"
)

// countingMsg is a fake JetStream message that records acks.
type countingMsg struct {
	jetstream.Msg
	id   int
	acks *atomic.Int64
}

func (m countingMsg) Ack() error { m.acks.Add(1); return nil }

// fakeIter is a MessagesContext fed through a channel; Next blocks until a message or Stop.
type fakeIter struct {
	msgs    chan jetstream.Msg
	stopped chan struct{}
	closeFn func()
	stops   atomic.Int64
}

func newFakeIter() *fakeIter {
	f := &fakeIter{msgs: make(chan jetstream.Msg, 64), stopped: make(chan struct{})}
	f.closeFn = sync.OnceFunc(func() { close(f.stopped) })
	return f
}

func (f *fakeIter) Next(...jetstream.NextOpt) (jetstream.Msg, error) {
	select {
	case m := <-f.msgs:
		return m, nil
	case <-f.stopped:
		return nil, jetstream.ErrMsgIteratorClosed
	}
}

func (f *fakeIter) Stop() {
	f.stops.Add(1)
	f.closeFn()
}

func (f *fakeIter) Drain() { f.Stop() }

// A single message is handed to processing at once, without waiting to fill a batch.
func TestHubConsumeIterLatency(t *testing.T) {
	t.Parallel()
	h := &hub{stopCh: make(chan struct{})}
	it := newFakeIter()
	got := make(chan []jetstream.Msg, 4)
	done := make(chan bool, 1)
	go func() { done <- h.consumeIter(it, func(m []jetstream.Msg) { got <- m }) }()

	var acks atomic.Int64
	best := time.Hour
	for i := 0; i < 5; i++ {
		t0 := time.Now()
		it.msgs <- countingMsg{id: i, acks: &acks}
		select {
		case b := <-got:
			if len(b) != 1 {
				t.Fatalf("batch %d has %d messages, want 1", i, len(b))
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("message %d not processed", i)
		}
		if d := time.Since(t0); d < best {
			best = d
		}
	}
	if best >= 50*time.Millisecond {
		t.Fatalf("fastest single-message hand-off took %v, want < 50ms", best)
	}
	close(h.stopCh)
	if stopped := <-done; !stopped {
		t.Fatal("consumeIter must report a hub stop")
	}
	if it.stops.Load() == 0 {
		t.Fatal("iterator not stopped")
	}
}

// On stop, messages buffered behind a running batch are neither processed nor acked.
func TestHubConsumeIterStop(t *testing.T) {
	t.Parallel()
	h := &hub{stopCh: make(chan struct{})}
	it := newFakeIter()
	var acks atomic.Int64
	entered, release := make(chan struct{}), make(chan struct{})
	var batches atomic.Int64
	done := make(chan bool, 1)
	go func() {
		done <- h.consumeIter(it, func(msgs []jetstream.Msg) {
			if batches.Add(1) == 1 {
				close(entered)
				<-release
			}
			for _, m := range msgs {
				_ = m.Ack()
			}
		})
	}()
	it.msgs <- countingMsg{id: 0, acks: &acks}
	<-entered
	for i := 1; i <= 5; i++ {
		it.msgs <- countingMsg{id: i, acks: &acks}
	}
	testutil.WaitUntil(t, 2*time.Second, "messages buffered", func() bool { return len(it.msgs) == 0 })
	close(h.stopCh)
	close(release)
	select {
	case stopped := <-done:
		if !stopped {
			t.Fatal("consumeIter must report a hub stop")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("consumeIter did not stop")
	}
	if n := batches.Load(); n != 1 {
		t.Fatalf("processed %d batches after stop, want only the first", n)
	}
	if n := acks.Load(); n != 1 {
		t.Fatalf("acked %d messages, want only the one processed before stop", n)
	}
	if it.stops.Load() == 0 {
		t.Fatal("iterator not stopped")
	}
}

// An iterator failure ends consumeIter without a stop so the caller reopens it, after the
// already buffered messages were processed.
func TestHubConsumeIterReopen(t *testing.T) {
	t.Parallel()
	h := &hub{stopCh: make(chan struct{})}
	it := newFakeIter()
	var acks atomic.Int64
	var n atomic.Int64
	it.msgs <- countingMsg{acks: &acks}
	go func() {
		for n.Load() < 1 {
			time.Sleep(time.Millisecond)
		}
		it.Stop()
	}()
	if h.consumeIter(it, func(m []jetstream.Msg) { n.Add(int64(len(m))) }) {
		t.Fatal("an iterator failure must not report a hub stop")
	}
	if n.Load() != 1 {
		t.Fatalf("processed %d messages, want 1", n.Load())
	}
	close(h.stopCh)
}

// The checkpoint loop writes nothing while state is unchanged; direct writeCheckpoint
// calls still write every time.
func TestHubIdleCheckpoint(t *testing.T) {
	st := startHubTest(t, hubTestOpts{durable: "hub-idle-ckpt"})
	h := st.hub
	a := h.getOrCreate("team-a.ws.a0", "team-a", "a0")
	a.mu.Lock()
	a.lastDelivered = 7
	a.mu.Unlock()
	h.markCkptDirty() // what offer/flushHeld do when a delivery cursor advances
	testutil.WaitUntil(t, 3*time.Second, "changed checkpoint written", func() bool {
		raw, err := os.ReadFile(h.checkpointPath)
		return err == nil && string(raw) == `{"team-a.ws.a0":7}`
	})
	idle := h.checkpointWrites.Load()
	idleWakes := h.ckptWakes.Load()
	time.Sleep(4 * h.checkpointInterval)
	if n := h.checkpointWrites.Load(); n != idle {
		t.Fatalf("idle hub wrote %d checkpoints", n-idle)
	}
	if n := h.ckptWakes.Load(); n != idleWakes {
		t.Fatalf("idle checkpoint loop woke %d times, want 0", n-idleWakes)
	}
	h.writeCheckpoint()
	h.writeCheckpoint()
	if n := h.checkpointWrites.Load(); n != idle+2 {
		t.Fatalf("direct writeCheckpoint wrote %d times, want 2", n-idle)
	}
	wakes := h.ckptWakes.Load()
	a.mu.Lock()
	a.lastDelivered = 9
	a.mu.Unlock()
	h.markCkptDirty()
	testutil.WaitUntil(t, 3*time.Second, "next change written", func() bool { return h.checkpointWrites.Load() == idle+3 })
	if h.ckptWakes.Load() == wakes {
		t.Fatal("the change did not wake the checkpoint loop")
	}
}

// The processed watermark survives a crash (no Close): the kept-open file always holds one
// fixed-width record, also when it overwrites a legacy unpadded value.
func TestHubProcessedCrash(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "ckpt.seq")
	if err := os.WriteFile(path, []byte("42"), 0o600); err != nil {
		t.Fatal(err)
	}
	h := &hub{processedPath: path}
	t.Cleanup(h.closeProcessed)
	h.loadProcessed()
	if h.oldProcessed != 42 {
		t.Fatalf("legacy watermark = %d, want 42", h.oldProcessed)
	}
	for _, seq := range []uint64{7, 43, 9, 123456789, 100, 18446744073709551615} {
		h.noteProcessed(seq)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if want := processedRecord(18446744073709551615); string(raw) != want {
		t.Fatalf("file = %q, want %q", raw, want)
	}
	if fi, err := os.Stat(path); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("file mode = %v err=%v, want 0600", fi.Mode().Perm(), err)
	}

	// Crash: no Close. A new hub reads the last record as the old watermark.
	path2 := filepath.Join(t.TempDir(), "ckpt.seq")
	h1 := &hub{processedPath: path2}
	t.Cleanup(h1.closeProcessed)
	for seq := uint64(1); seq <= 1000; seq += 37 {
		h1.noteProcessed(seq)
	}
	h2 := &hub{processedPath: path2}
	h2.loadProcessed()
	if h2.oldProcessed != 1000 || h2.processedSeq.Load() != 1000 {
		t.Fatalf("restart watermark = %d/%d, want 1000", h2.oldProcessed, h2.processedSeq.Load())
	}
	if _, err := os.Stat(path2 + ".tmp"); !os.IsNotExist(err) {
		t.Fatalf("no temp file expected, stat err=%v", err)
	}
}

func processedRecord(seq uint64) string {
	digits := fmt.Sprintf("%020d", seq)
	return fmt.Sprintf("%s %08x\n", digits, crc32.ChecksumIEEE([]byte(digits)))
}

// A write torn at any byte offset never reads back as a watermark above the real one:
// the file parses as the previous value, the new value, or invalid (0).
func TestHubProcessedTorn(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ old, next uint64 }{{19999, 20000}, {9, 10}, {99999999999, 100000000000}, {1, 18446744073709551615}} {
		oldRec, newRec := processedRecord(tc.old), processedRecord(tc.next)
		if len(oldRec) != len(newRec) {
			t.Fatalf("records differ in width: %d vs %d", len(oldRec), len(newRec))
		}
		for k := 0; k <= len(newRec); k++ {
			torn := newRec[:k] + oldRec[k:]
			n, ok := parseProcessed([]byte(torn))
			if ok && n != tc.old && n != tc.next {
				t.Fatalf("%d->%d torn at %d reads %d (%q)", tc.old, tc.next, k, n, torn)
			}
		}
		// A tear that leaves the new digits with the old checksum (k=20) must be rejected.
		if n, ok := parseProcessed([]byte(newRec[:20] + oldRec[20:])); ok && n != tc.old {
			t.Fatalf("new digits with old checksum accepted: %d", n)
		}
	}
	if n, ok := parseProcessed([]byte("00000000000000020000 deadbeef\n")); ok {
		t.Fatalf("wrong checksum accepted: %d", n)
	}
	if n, ok := parseProcessed([]byte("42")); !ok || n != 42 {
		t.Fatalf("legacy record = %d,%v, want 42", n, ok)
	}
}

// A failed ledger commit is retried on a short timer, not at the (large) sweep interval.
func TestHubAckLoopRetry(t *testing.T) {
	t.Parallel()
	led, err := openLedger(filepath.Join(t.TempDir(), "ledger.log"), time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = led.Close() })
	_ = led.f.Close() // every commit now fails after counting one fsync attempt
	h := &hub{
		agents: map[string]*agent{}, owns: map[string]*ownRec{}, msgs: map[string]jetstream.Msg{},
		msgKind: map[string]byte{}, msgSeq: map[string]uint64{},
		led: led, ackWait: time.Hour, stopCh: make(chan struct{}), ackNotify: make(chan struct{}, 1),
	}
	if d := h.ackSweepInterval(); d != ackSweepMax {
		t.Fatalf("sweep interval = %v, want the %v cap for a 1h ackWait", d, ackSweepMax)
	}
	h.ackPend = []ackItem{{id: "evt_1", seq: 1, owner: "team-a.ws.a0", msg: fakeJSMsg{}}}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); h.ackLoop() }()
	defer func() { close(h.stopCh); wg.Wait() }()
	h.signalAck()
	testutil.WaitUntil(t, 3*time.Second, "failed commit retried", func() bool { return led.fsyncs.Load() >= 3 })
	h.om.Lock()
	left := len(h.ackPend)
	h.om.Unlock()
	if left != 1 {
		t.Fatalf("ackPend = %d after failed commits, want the item kept", left)
	}
}

// A hole resolved without flushing held deliveries wakes the ack loop at once, long before
// its sweep; a ghost hole is pruned by the sweep within ackWait/2 of expiring.
func TestHubAckLoopNotify(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		ackWait time.Duration
		ghost   bool
		within  time.Duration
	}{
		{"event", time.Hour, false, 200 * time.Millisecond},
		{"ghost", 200 * time.Millisecond, true, 200*time.Millisecond + 100*time.Millisecond + 300*time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := &hub{
				agents: map[string]*agent{}, byTeam: map[string][]*agent{}, rr: map[string]*atomic.Uint64{},
				owns: map[string]*ownRec{}, msgs: map[string]jetstream.Msg{}, checkpoints: map[string]uint64{},
				ackWait: tc.ackWait, stopCh: make(chan struct{}), ackNotify: make(chan struct{}, 1),
			}
			a := h.getOrCreate("team-a.ws.a0", "team-a", "a0")
			a.mu.Lock()
			a.connected = true
			a.ch = make(chan []byte, 8)
			h.recordHoleLocked(a, 2, "evt_2")
			h.offer(a, &item{id: "evt_3", seq: 3, kind: 'd', line: []byte("three\n")})
			if len(a.held) != 1 {
				a.mu.Unlock()
				t.Fatalf("held=%d, want 1", len(a.held))
			}
			a.mu.Unlock()
			var wg sync.WaitGroup
			wg.Add(1)
			go func() { defer wg.Done(); h.ackLoop() }()
			defer func() { close(h.stopCh); wg.Wait() }()
			t0 := time.Now()
			if !tc.ghost {
				a.mu.Lock()
				h.delHoleLocked(a, 2)
				a.mu.Unlock()
			}
			select {
			case got := <-a.ch:
				if string(got) != "three\n" {
					t.Fatalf("delivery = %q", got)
				}
			case <-time.After(tc.within):
				t.Fatalf("held delivery not flushed within %v", tc.within)
			}
			if tc.ghost && time.Since(t0) < tc.ackWait {
				t.Fatalf("ghost hole pruned after %v, before ackWait %v", time.Since(t0), tc.ackWait)
			}
			if n := h.activeHoles.Load(); n != 0 {
				t.Fatalf("activeHoles = %d after the hole closed", n)
			}
		})
	}
}

// Concurrent commits inside the group window share one fsync, and the reused timer still
// closes later windows promptly.
func TestLedgerGroupTimer(t *testing.T) {
	t.Parallel()
	l, err := openLedger(filepath.Join(t.TempDir(), "ledger.log"), 100*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	for round := 1; round <= 3; round++ {
		var wg sync.WaitGroup
		t0 := time.Now()
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := l.commit([]ledgerRec{{Op: "ack", ID: fmt.Sprintf("evt_%d_%d", round, i)}}); err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Wait()
		if d := time.Since(t0); d > 2*time.Second {
			t.Fatalf("round %d took %v", round, d)
		}
		if n := l.fsyncs.Load(); n > int64(2*round) {
			t.Fatalf("round %d: %d fsyncs for %d commit groups, want grouping", round, n, round)
		}
	}
	if n := l.records.Load(); n != 24 {
		t.Fatalf("records = %d, want 24", n)
	}
}

// The ownerless NAK delay doubles per redelivery up to max(10m, base) and never overflows.
func TestOwnerlessNakBackoff(t *testing.T) {
	t.Parallel()
	const base = 30 * time.Second
	for _, tc := range []struct {
		name      string
		base      time.Duration
		delivered uint64
		want      time.Duration
	}{
		{"first delivery keeps base", base, 1, base},
		{"unknown count keeps base", base, 0, base},
		{"second", base, 2, 60 * time.Second},
		{"third", base, 3, 120 * time.Second},
		{"fourth", base, 4, 240 * time.Second},
		{"fifth", base, 5, 480 * time.Second},
		{"sixth hits the cap", base, 6, ownerlessNakBackoffMax},
		{"far past the cap", base, 1000, ownerlessNakBackoffMax},
		{"short base stays short", 100 * time.Millisecond, 2, 200 * time.Millisecond},
		{"short base stops at 2^6", 100 * time.Millisecond, 50, 6400 * time.Millisecond},
		{"base above the cap never shrinks", time.Hour, 4, time.Hour},
		{"huge base does not overflow", time.Duration(1) << 61, 9, time.Duration(1) << 61},
		{"zero base", 0, 5, 0},
	} {
		if got := ownerlessNakBackoff(tc.base, tc.delivered); got != tc.want {
			t.Errorf("%s: backoff(%v, %d) = %v, want %v", tc.name, tc.base, tc.delivered, got, tc.want)
		}
	}
}

// With no hole and no pending ack the ack loop never wakes, and it starts its sweep timer
// only once a hole opens.
func TestHubAckLoopIdle(t *testing.T) {
	t.Parallel()
	h := &hub{
		agents: map[string]*agent{}, byTeam: map[string][]*agent{}, rr: map[string]*atomic.Uint64{},
		owns: map[string]*ownRec{}, msgs: map[string]jetstream.Msg{}, checkpoints: map[string]uint64{},
		ackWait: 40 * time.Millisecond, stopCh: make(chan struct{}), ackNotify: make(chan struct{}, 1),
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); h.ackLoop() }()
	defer func() { close(h.stopCh); wg.Wait() }()
	time.Sleep(300 * time.Millisecond) // many sweep periods at this ackWait
	if n := h.ackWakes.Load(); n != 0 {
		t.Fatalf("idle ack loop woke %d times, want 0", n)
	}
	a := h.getOrCreate("team-a.ws.a0", "team-a", "a0")
	a.mu.Lock()
	h.recordHoleLocked(a, 4, "evt_4")
	a.mu.Unlock()
	testutil.WaitUntil(t, 3*time.Second, "ghost hole pruned by the sweep timer", func() bool { return h.activeHoles.Load() == 0 })
	// The prune signals the loop once more after the count hit zero; let that wake land first.
	time.Sleep(100 * time.Millisecond)
	woken := h.ackWakes.Load()
	time.Sleep(300 * time.Millisecond)
	if n := h.ackWakes.Load(); n != woken {
		t.Fatalf("ack loop kept waking after the last hole closed: %d -> %d", woken, n)
	}
}

// A single message reaches a connected agent right away: the long pull (30 s heartbeat,
// 90 s expiry) adds no polling delay.
func TestHubPullLatency(t *testing.T) {
	st := startHubTest(t, hubTestOpts{durable: "hub-pull-latency"})
	hs := openHubStream(t, st.ts.URL, st.agents[0].token)
	time.Sleep(200 * time.Millisecond) // let the pull request reach the server
	best := time.Hour
	for i := 0; i < 4; i++ {
		t0 := time.Now()
		expectStatus(t, "POST", st.ts.URL+"/api/events", "tok-op",
			fmt.Sprintf(`{"id":"evt_lat_%d","team":"team-a","to_team":"team-a","ws":"ws","from":"human_op","kind":"request","summary":"latency","delivery":"queue"}`, i), 202)
		f := nextHubFrame(t, hs, 3*time.Second)
		if d := time.Since(t0); d < best {
			best = d
		}
		if f.ID == "" {
			t.Fatalf("frame %d has no id: %+v", i, f)
		}
	}
	if best > 250*time.Millisecond {
		t.Fatalf("best single-message latency %v, want well under the old 50ms poll plus processing", best)
	}
}
