package main

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	sseRingEvents        = 2000
	sseRingBytes         = 8 << 20
	sseClientQueueEvents = 256
	sseClientQueueBytes  = 2 << 20
	sseReconnectBase     = 50 * time.Millisecond
	sseReconnectMax      = 2 * time.Second
	sseBackfillNextWait  = 500 * time.Millisecond
)

// sseIdleNextWait is how long the caught-up Board reader waits for a message before it
// re-checks the stream. Tests shorten it in TestMain.
var sseIdleNextWait = 60 * time.Second

// sseEvent is one decoded, sanitized envelope. The payload is the fully rendered
// SSEEnvelope JSON, so one envelope decode and one marshal serve every Board client.
type sseEvent struct {
	seq        uint64
	env        bus.Envelope
	receivedAt time.Time
	payload    []byte
	frame      []byte // fully rendered "id/event/data" frame for an unscoped viewer
	size       int
}

type sseDelivery struct {
	event *sseEvent
	reset *api.StreamResetEvent
	size  int
}

type sseClient struct {
	ch          chan sseDelivery
	queuedBytes atomic.Int64
	cancel      context.CancelFunc
}

// sseShared is the single Board SSE reader. The hub has its own durable AGENTS_STREAM
// consumer; Board clients never create consumers of their own.
type sseShared struct {
	s *Server

	mu        sync.Mutex
	ring      []*sseEvent // fixed circular buffer
	ringHead  int
	ringCount int
	ringBytes int
	lastSeq   uint64
	clients   map[*sseClient]struct{}

	readyOnce sync.Once
	ready     chan struct{}
	cancel    context.CancelFunc
	idleWait  time.Duration // Next wait once caught up (sseIdleNextWait)
}

func newSSEShared(s *Server) *sseShared {
	return &sseShared{
		s:        s,
		ring:     make([]*sseEvent, sseRingEvents),
		clients:  map[*sseClient]struct{}{},
		ready:    make(chan struct{}),
		idleWait: sseIdleNextWait,
	}
}

// startSSEShared starts the singleton at bridge boot without blocking on the tail
// backfill; handlers wait for ready when they subscribe.
func (s *Server) startSSEShared(ctx context.Context) {
	s.initSSEShared(ctx)
}

// initSSEShared creates and starts the singleton reader exactly once; later calls
// (whichever entry point made them) are no-ops.
func (s *Server) initSSEShared(ctx context.Context) {
	s.sse.sharedOnce.Do(func() {
		h := newSSEShared(s)
		s.sse.shared.Store(h)
		h.start(ctx)
	})
}

func (s *Server) sharedSSE() *sseShared {
	return s.sse.shared.Load()
}

func (h *sseShared) start(ctx context.Context) {
	h.mu.Lock()
	if h.cancel != nil {
		h.mu.Unlock()
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	runCtx, cancel := context.WithCancel(ctx)
	h.cancel = cancel
	h.mu.Unlock()
	go h.run(runCtx)
}

// ensureSSEShared starts the shared reader on first use and waits for its initial
// recent-tail backfill. This keeps tests and non-main entry points lazy while main
// explicitly starts the same singleton at boot.
func (s *Server) ensureSSEShared(ctx context.Context) (*sseShared, error) {
	s.initSSEShared(s.shutdownCtx)
	h := s.sharedSSE()
	select {
	case <-h.ready:
		return h, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (h *sseShared) markReady() {
	h.readyOnce.Do(func() { close(h.ready) })
}

func (h *sseShared) run(ctx context.Context) {
	backoff := sseReconnectBase
	for {
		if ctx.Err() != nil {
			return
		}
		err := h.readLoop(ctx)
		if ctx.Err() != nil {
			return
		}
		bridgeLog().Warn("sse.shared_reader_stopped", errAttr(err))
		h.resetForReconnect()
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff *= 2
		if backoff > sseReconnectMax {
			backoff = sseReconnectMax
		}
	}
}

func (h *sseShared) readLoop(ctx context.Context) error {
	st := h.s.stream
	if st == nil {
		return context.Canceled
	}
	info, err := st.Info(ctx)
	if err != nil {
		return err
	}
	policy, startSeq := computeStartPolicy(info.State, false, 0, maxLastN)
	var target uint64
	if info.State.Msgs > 0 {
		target = info.State.LastSeq
	}
	cons, err := st.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{
		FilterSubjects:    []string{bus.StreamSubject},
		DeliverPolicy:     policy,
		OptStartSeq:       startSeq,
		InactiveThreshold: h.s.sseInactiveTTL(),
	})
	if err != nil {
		return err
	}
	defer deleteOrderedConsumer(st, cons)
	doneOrdered := h.s.metrics.trackOrdered()
	defer doneOrdered()
	iter, err := cons.Messages(jetstream.PullExpiry(orderedPullExpiry), jetstream.PullHeartbeat(orderedPullHeartbeat))
	if err != nil {
		return err
	}
	defer iter.Stop()
	// Next waits up to the idle wait; stop the iterator on cancel so a long idle wait
	// still ends promptly.
	stopOnCancel := context.AfterFunc(ctx, iter.Stop)
	defer stopOnCancel()
	if target == 0 {
		h.markReady()
	}
	for {
		// Backfill polls fast; once caught up, the reader waits longer between stream
		// checks, which cuts idle st.Info() calls.
		wait := h.idleWait
		if target > 0 || wait <= 0 {
			wait = sseBackfillNextWait
		}
		msg, err := iter.Next(jetstream.NextMaxWait(wait))
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !errors.Is(err, nats.ErrTimeout) && !errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			// A purge/eviction can remove the tail we were backfilling. Re-check the
			// stream instead of waiting forever for a target that no longer exists.
			info, ierr := st.Info(ctx)
			if ierr != nil {
				return err
			}
			h.mu.Lock()
			lastSeq, ringCount := h.lastSeq, h.ringCount
			h.mu.Unlock()
			if ringCount > 0 && (info.State.LastSeq < lastSeq || info.State.Msgs == 0) {
				return errors.New("sse: stream window reset")
			}
			if target > 0 && (info.State.Msgs == 0 || info.State.LastSeq < target || (info.State.FirstSeq > 0 && target < info.State.FirstSeq)) {
				h.markReady()
				target = 0
			}
			continue
		}
		md, merr := msg.Metadata()
		if merr != nil {
			continue
		}
		seq := md.Sequence.Stream
		if ev, ok := h.makeEvent(msg); ok {
			h.publish(ev)
		}
		if target > 0 && seq >= target {
			h.markReady()
			target = 0
		}
	}
}

func (h *sseShared) makeEvent(msg jetstream.Msg) (*sseEvent, bool) {
	seq, env, receivedAt, ok := sanitizeEnvelope(msg, nil)
	if !ok {
		return nil, false
	}
	payload, err := json.Marshal(api.SSEEnvelope{Envelope: env, ReceivedAt: receivedAt.Format("2006-01-02T15:04:05.000Z")})
	if err != nil {
		return nil, false
	}
	prefix := "id: " + strconv.FormatUint(seq, 10) + "\nevent: msg\ndata: "
	frame := make([]byte, 0, len(prefix)+len(payload)+2)
	frame = append(frame, prefix...)
	frame = append(frame, payload...)
	frame = append(frame, '\n', '\n')
	return &sseEvent{seq: seq, env: env, receivedAt: receivedAt, payload: payload, frame: frame, size: len(frame)}, true
}

func (h *sseShared) publish(ev *sseEvent) {
	h.mu.Lock()
	if ev.seq <= h.lastSeq {
		h.mu.Unlock()
		return
	}
	h.lastSeq = ev.seq
	h.ringAddLocked(ev)
	dropped := h.fanOutLocked(sseDelivery{event: ev, size: ev.size})
	h.mu.Unlock()
	h.disconnectClients(dropped)
}

// fanOutLocked enqueues d for every client. A client whose queue is full is removed
// from the set and returned; the caller disconnects it after releasing h.mu.
func (h *sseShared) fanOutLocked(d sseDelivery) (dropped []*sseClient) {
	for c := range h.clients {
		if !c.enqueueLocked(d) {
			dropped = append(dropped, c)
			delete(h.clients, c)
		}
	}
	return dropped
}

func (h *sseShared) disconnectClients(cs []*sseClient) {
	for _, c := range cs {
		h.dropClient(c)
	}
}

func (h *sseShared) ringAddLocked(ev *sseEvent) {
	if h.ringCount < sseRingEvents {
		h.ring[(h.ringHead+h.ringCount)%sseRingEvents] = ev
		h.ringCount++
	} else {
		h.ring[h.ringHead] = ev
		h.ringHead = (h.ringHead + 1) % sseRingEvents
	}
	h.ringBytes += ev.size
	for h.ringCount > 0 && h.ringBytes > sseRingBytes {
		old := h.ring[h.ringHead]
		h.ring[h.ringHead] = nil
		h.ringHead = (h.ringHead + 1) % sseRingEvents
		h.ringCount--
		if old != nil {
			h.ringBytes -= old.size
		}
	}
}

func (h *sseShared) ringWindowLocked() (first, last uint64, count int) {
	count = h.ringCount
	if count == 0 {
		return 0, 0, 0
	}
	first = h.ring[h.ringHead].seq
	last = h.ring[(h.ringHead+count-1)%sseRingEvents].seq
	return first, last, count
}

func (c *sseClient) enqueueLocked(d sseDelivery) bool {
	if len(c.ch) >= sseClientQueueEvents || c.queuedBytes.Load()+int64(d.size) > sseClientQueueBytes {
		return false
	}
	select {
	case c.ch <- d:
		c.queuedBytes.Add(int64(d.size))
		return true
	default:
		return false
	}
}

// drainLocked discards every queued delivery and zeroes the byte accounting.
func (c *sseClient) drainLocked() {
	for {
		select {
		case <-c.ch:
			continue
		default:
		}
		break
	}
	c.queuedBytes.Store(0)
}

func (h *sseShared) dropClient(c *sseClient) {
	if c.cancel != nil {
		c.cancel()
	}
}

// subscribe atomically snapshots the replay window and registers for live events.
func (h *sseShared) subscribe(hasSinceSeq bool, sinceSeq, lastN uint64, cancel context.CancelFunc) ([]*sseEvent, *api.StreamResetEvent, *sseClient) {
	c := &sseClient{ch: make(chan sseDelivery, sseClientQueueEvents), cancel: cancel}
	h.mu.Lock()
	defer h.mu.Unlock()
	first, last, count := h.ringWindowLocked()
	var reset *api.StreamResetEvent
	var replay []*sseEvent
	switch {
	case !hasSinceSeq:
		n := intFromU64Saturated(lastN)
		if n <= 0 {
			n = int(defaultLastN)
		}
		replay = h.ringTailLocked(n, 0)
	case count == 0:
		if sinceSeq != 0 {
			reset = &api.StreamResetEvent{Reason: "reset", RequestedSince: sinceSeq}
		}
	default:
		// A cursor outside the ring window is a gap: report it and replay the whole ring.
		window := jetstream.StreamState{Msgs: nonNegU64(count), FirstSeq: first, LastSeq: last}
		if reset = detectStreamGap(window, true, sinceSeq); reset != nil {
			replay = h.ringTailLocked(count, 0)
		} else {
			replay = h.ringTailLocked(count, sinceSeq)
		}
	}
	h.clients[c] = struct{}{}
	return replay, reset, c
}

// ringTailLocked returns up to n of the newest ring events whose seq is greater than
// afterSeq, oldest first. The result is a copy, safe to use after h.mu is released.
func (h *sseShared) ringTailLocked(n int, afterSeq uint64) []*sseEvent {
	if n > h.ringCount {
		n = h.ringCount
	}
	out := make([]*sseEvent, 0, n)
	for i := h.ringCount - n; i < h.ringCount; i++ {
		if ev := h.ring[(h.ringHead+i)%sseRingEvents]; ev != nil && ev.seq > afterSeq {
			out = append(out, ev)
		}
	}
	return out
}

// historySnapshot copies the hot ring window for GET /api/history. It never starts
// the reader and never allocates a second persistent copy; callers must use it only
// when the reader is already ready.
func (h *sseShared) historySnapshot() (events []*sseEvent, first, last uint64, ok bool) {
	if h == nil {
		return nil, 0, 0, false
	}
	select {
	case <-h.ready:
	default:
		return nil, 0, 0, false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	first, last, count := h.ringWindowLocked()
	if count == 0 {
		return nil, 0, 0, true
	}
	return h.ringTailLocked(count, 0), first, last, true
}

func (h *sseShared) removeClient(c *sseClient) {
	h.mu.Lock()
	delete(h.clients, c)
	h.mu.Unlock()
}

func (h *sseShared) releaseBytes(c *sseClient, n int) {
	if n > 0 {
		c.queuedBytes.Add(-int64(n))
	}
}

func (h *sseShared) resetForReconnect() {
	h.mu.Lock()
	h.ringHead, h.ringCount, h.ringBytes, h.lastSeq = 0, 0, 0, 0
	for i := range h.ring {
		h.ring[i] = nil
	}
	for c := range h.clients {
		c.drainLocked()
	}
	dropped := h.fanOutLocked(sseDelivery{reset: &api.StreamResetEvent{Reason: "reset"}})
	h.mu.Unlock()
	h.disconnectClients(dropped)
}
