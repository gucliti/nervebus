// The hub is the single AGENTS_STREAM consumer for agents: sticky queue ownership lives in
// the fsynced ledger, direct/broadcast use lazy per-agent checkpoints, and all delivery
// kinds share one per-agent stream-sequence ordering barrier.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"net"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type item struct {
	msg        jetstream.Msg
	id, sent   string
	team       string
	raw        []byte
	seq        uint64
	kind       byte // d, q, b
	line       []byte
	reassigned bool
	deliveries uint64
}

func renderLine(it *item, replay, reassigned bool) []byte {
	var b bytes.Buffer
	b.WriteString(`{"seq":` + strconv.FormatUint(it.seq, 10) + `,"kind":"` + string(it.kind) + `","id":` + strconv.Quote(it.id) +
		`,"sent":` + strconv.Quote(it.sent) + `,"replay":` + strconv.FormatBool(replay) + `,"reassigned":` + strconv.FormatBool(reassigned) +
		`,"num_delivered":` + strconv.FormatUint(it.deliveries, 10) + `,"env":`)
	b.Write(it.raw)
	b.WriteString("}\n")
	return b.Bytes()
}

type ownRec struct {
	ID    string `json:"id"`
	Seq   uint64 `json:"seq"`
	Owner string `json:"owner"`
	State string `json:"state"` // owned, reassigned, released, acked
	K     string `json:"k,omitempty"`
}

type ackItem struct {
	id    string
	seq   uint64
	owner string
	msg   jetstream.Msg
}

type agent struct {
	key, team, name string
	mu              sync.Mutex
	conn            net.Conn
	stop            chan struct{} // closed to ask the stream goroutine to end the stream cleanly
	kickedGen       int           // generation ended by an auth change (closeStreamGen), not by a leave
	bw              *bufio.Writer
	ch              chan []byte
	connected       bool
	slow            bool
	gen             int
	pending         map[string]*item
	assignedQ       map[uint64]bool
	holes           map[uint64]time.Time
	holeIDs         map[uint64]string
	held            []*item
	lastDelivered   uint64
	// ackedDirect is the direct-mail ack watermark: every direct message addressed to this
	// agent with seq <= ackedDirect has been acked. It is separate from lastDelivered (the
	// delivery cursor), because a message can be delivered yet never acked.
	ackedDirect uint64
	// ackedDirectHigh is the highest direct seq acked this run; the watermark trails it
	// while an older message is still pending.
	ackedDirectHigh uint64
	// unsettled holds direct seqs whose checkpoint-replay copy was lost with a connection
	// before being acked. It is not a delivery hole (it never blocks newer mail, since the
	// durable copy may already be acked and never come back); it only keeps the watermark
	// below the seq until that seq is acked.
	unsettled map[uint64]struct{}
	// markCkpt tells the hub that a checkpointed mark (lastDelivered, ackedDirect) advanced;
	// nil on agents built without a hub (tests).
	markCkpt func()
}

// noteDirectAckedLocked records an acked direct seq and advances the watermark over the
// contiguous acked run: it stops just below the oldest direct message that is still
// pending, held, unresolved (hole) or lost with its replay copy.
func (a *agent) noteDirectAckedLocked(seq uint64) {
	delete(a.unsettled, seq)
	if seq > a.ackedDirectHigh {
		a.ackedDirectHigh = seq
	}
	w := a.ackedDirectHigh
	clamp := func(s uint64) {
		if s <= w {
			w = s - 1
		}
	}
	for _, it := range a.pending {
		if it.kind == 'd' {
			clamp(it.seq)
		}
	}
	for _, it := range a.held {
		if it.kind == 'd' {
			clamp(it.seq)
		}
	}
	for s := range a.holes {
		clamp(s)
	}
	for s := range a.unsettled {
		clamp(s)
	}
	if w > a.ackedDirect {
		a.ackedDirect = w
		if a.markCkpt != nil {
			a.markCkpt()
		}
	}
}

func (a *agent) routable() bool { return a.connected && !a.slow }
func (a *agent) minPendingSeq() uint64 {
	var m uint64
	for _, it := range a.pending {
		if m == 0 || it.seq < m {
			m = it.seq
		}
	}
	return m
}

type hub struct {
	mu     sync.RWMutex
	agents map[string]*agent
	byTeam map[string][]*agent
	rr     map[string]*atomic.Uint64
	qcap   int
	sndBuf int
	srv    *Server

	om   sync.Mutex // owns, cursors, left, gone
	owns map[string]*ownRec
	// ackedIDs/ackedRing are a bounded recent-ack cache; acked ownership itself is
	// deleted from owns so memory does not grow with lifetime queue traffic.
	ackedIDs  map[string]struct{}
	ackedRing []string
	ackedNext int
	delivery  *deliveryIndex // read-only receipt index behind GET /api/delivery
	msgs      map[string]jetstream.Msg
	msgKind   map[string]byte
	msgSeq    map[string]uint64
	cursors   map[string]uint64
	left      map[string]bool
	gone      map[string]time.Time

	// ledger
	nc         *nats.Conn
	js         jetstream.JetStream
	led        *ledger
	ackPend    []ackItem
	rebuiltOwn int
	rebuiltCur int
	ledgerPath string

	// ackNotify (cap 1) wakes the ack loop when ackPend, a hole or the held list changes;
	// activeHoles counts open holes across agents so the idle sweep touches no agent lock.
	ackNotify   chan struct{}
	activeHoles atomic.Int64
	// ckptDirty/ckptNotify wake the checkpoint loop when a mark advanced; an idle hub
	// takes no checkpoint wakeup at all.
	ckptDirty  atomic.Bool
	ckptNotify chan struct{}
	// ackWakes and ckptWakes count loop wakeups (idle hubs keep them at zero; tests read them).
	ackWakes  atomic.Int64
	ckptWakes atomic.Int64

	// direct/broadcast lazy per-agent cursor checkpoint (no fsync on the delivery path)
	checkpointPath     string
	processedPath      string
	checkpointInterval time.Duration
	ckptMu             sync.Mutex
	checkpoints        map[string]uint64
	ackedCkpt          map[string]uint64 // persisted direct ack watermarks by agent key
	hadCheckpoint      bool
	checkpointWrites   atomic.Int64
	checkpointNanos    atomic.Int64
	checkpointBytes    atomic.Int64
	ckptWriteMu        sync.Mutex // serializes checkpoint file writes and guards lastCkpt
	lastCkpt           []byte     // bytes of the last checkpoint written to disk
	processedSeq       atomic.Uint64
	processedMu        sync.Mutex // guards processedF
	processedF         *os.File   // kept open; rewritten in place at offset 0
	oldProcessed       uint64

	// restart replay of direct/broadcast from checkpoints, in stream order
	replayActive   atomic.Bool
	replayDone     atomic.Bool
	replayTarget   uint64
	replayStart    uint64
	replayFrontier atomic.Uint64
	replayDirect   atomic.Int64
	replayBcast    atomic.Int64
	replayLastSeq  atomic.Uint64
	replayProcSeq  atomic.Uint64
	replayOOO      atomic.Int64
	replayQFresh   atomic.Int64
	liveQFresh     atomic.Int64
	replayQNoTgt   atomic.Int64
	qFreshBehind   atomic.Int64
	replayQAncient atomic.Int64

	// single broadcast publish funnel rate cap: 10/s per team
	bcastMu       sync.Mutex
	bcastBuckets  map[string]*rateBucket
	bcastAllowed  atomic.Int64
	bcastRejected atomic.Int64

	slowDisc          atomic.Int64
	rerouted          atomic.Int64
	replays           atomic.Int64
	reassigned        atomic.Int64
	acked             atomic.Int64
	ackedQ            atomic.Int64
	ackedD            atomic.Int64
	naks              atomic.Int64
	pendingDrop       atomic.Int64
	bcastDeliv        atomic.Int64
	started           time.Time
	heldEvents        atomic.Int64
	heldFlushed       atomic.Int64
	goneTimeout       time.Duration
	ackWait           time.Duration
	keepalive         time.Duration
	fetchMaxWait      time.Duration
	ownerlessNakDelay time.Duration
	reconnectWait     time.Duration
	teamCap           int
	broadcastRate     float64

	parkMu       sync.Mutex
	parked       map[string]*parkedTeam
	parkTotal    int
	parkDraining map[string]bool
	parkClosed   bool

	stopCh    chan struct{}
	wg        sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

type parkedMsg struct {
	msg jetstream.Msg
	it  *item
}

type parkedTeam struct {
	items []parkedMsg
	index map[string]int
}

type rateBucket struct {
	tokens float64
	last   time.Time
}

func (h *hub) getOrCreate(key, team, name string) *agent {
	h.mu.Lock()
	defer h.mu.Unlock()
	if a := h.agents[key]; a != nil {
		return a
	}
	a := &agent{key: key, team: team, name: name, pending: map[string]*item{}, holes: map[uint64]time.Time{}, holeIDs: map[uint64]string{}, assignedQ: map[uint64]bool{}, markCkpt: h.markCkptDirty}
	h.ckptMu.Lock()
	if c := h.checkpoints[key]; c > 0 {
		a.lastDelivered = c
	}
	a.ackedDirect = h.ackedCkpt[key]
	h.ckptMu.Unlock()
	h.agents[key] = a
	h.byTeam[team] = append(h.byTeam[team], a)
	if h.rr[team] == nil {
		h.rr[team] = &atomic.Uint64{}
	}
	return a
}

func (h *hub) get(key string) *agent {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.agents[key]
}

// push runs with a.mu held. Full channel = stalled reader: disconnect now.
func (h *hub) push(a *agent, l []byte) {
	select {
	case a.ch <- l:
	default:
		if !a.slow {
			a.slow = true
			h.slowDisc.Add(1)
			if a.conn != nil {
				_ = a.conn.Close()
			}
		}
	}
}

// hasHoleBelow reports whether a lower intended sequence for this agent is still
// unresolved. Holes are cleared only by the redelivery/ack or by ownership release;
// there is no time-based hole expiry (same-owner replay is not exempt).
func (a *agent) hasHoleBelow(seq uint64) bool {
	for h := range a.holes {
		if h < seq {
			return true
		}
	}
	return false
}

// offer delivers or holds an item to keep per-agent stream-seq order: an unresolved at-risk
// hole (unacked message lost with a dead connection / hub restart) blocks newer deliveries
// until the hole is redelivered (or its ownership released); later items queue behind.
func (h *hub) offer(a *agent, it *item) {
	if _, ok := a.pending[it.id]; ok {
		if it.kind != 'b' {
			h.delHoleLocked(a, it.seq)
		}
		if a.routable() {
			h.push(a, renderLine(it, true, false))
			h.replays.Add(1)
		}
		return
	}
	if !it.reassigned {
		if _, ok := a.holes[it.seq]; ok && it.kind != 'b' {
			h.delHoleLocked(a, it.seq)
		}
		if a.hasHoleBelow(it.seq) {
			h.hold(a, it)
			return
		}
		if len(a.held) > 0 && it.seq > a.held[0].seq {
			h.hold(a, it)
			return
		}
		if it.seq < a.lastDelivered {
			if mp := a.minPendingSeq(); mp > 0 && mp < it.seq {
				h.hold(a, it)
				return
			}
		}
	}
	if !a.routable() {
		h.hold(a, it)
		return
	}
	if it.kind != 'b' {
		a.pending[it.id] = it
	}
	h.delHoleLocked(a, it.seq)
	if it.seq > a.lastDelivered {
		a.lastDelivered = it.seq
		h.markCkptDirty()
	}
	h.push(a, it.line)
}

func (h *hub) hold(a *agent, it *item) {
	idx := sort.Search(len(a.held), func(i int) bool { return a.held[i].seq > it.seq })
	a.held = append(a.held, nil)
	copy(a.held[idx+1:], a.held[idx:])
	a.held[idx] = it
	h.heldEvents.Add(1)
	h.signalAck()
}

func (h *hub) flushHeld(a *agent) {
	if !a.routable() {
		return
	}
	for len(a.held) > 0 {
		it := a.held[0]
		if a.hasHoleBelow(it.seq) {
			return
		}
		if it.kind != 'b' {
			h.delHoleLocked(a, it.seq)
		}
		a.held = a.held[1:]
		if _, ok := a.pending[it.id]; ok {
			continue
		}
		if it.kind != 'b' {
			a.pending[it.id] = it
		}
		if it.seq > a.lastDelivered {
			a.lastDelivered = it.seq
			h.markCkptDirty()
		}
		h.push(a, it.line)
		h.heldFlushed.Add(1)
	}
}

func (h *hub) snapshotAgents() []*agent {
	h.mu.RLock()
	defer h.mu.RUnlock()
	agents := make([]*agent, 0, len(h.agents))
	for _, a := range h.agents {
		agents = append(agents, a)
	}
	return agents
}

func isAgentRoutable(a *agent) bool {
	if a == nil {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.routable()
}

func (h *hub) recordHoleLocked(a *agent, seq uint64, id string) {
	if a.holes == nil {
		a.holes = map[uint64]time.Time{}
	}
	// A redelivery keeps the first timestamp so the hole's age (oldest_hole_ms) is real.
	if _, ok := a.holes[seq]; !ok {
		h.addHoleLocked(a, seq, time.Now())
	}
	a.holeIDs[seq] = id
}

// addHoleLocked opens an ordering hole and counts it in activeHoles, which lets the ack
// loop's ghost-hole sweep skip every agent lock while no hole exists.
func (h *hub) addHoleLocked(a *agent, seq uint64, at time.Time) {
	if a.holes == nil {
		a.holes = map[uint64]time.Time{}
	}
	if _, ok := a.holes[seq]; !ok {
		h.activeHoles.Add(1)
	}
	a.holes[seq] = at
	h.signalAck()
}

// delHoleLocked resolves an ordering hole. Held deliveries behind it may now flow, so the
// ack loop is woken to flush them.
func (h *hub) delHoleLocked(a *agent, seq uint64) {
	if _, ok := a.holes[seq]; !ok {
		return
	}
	delete(a.holes, seq)
	h.activeHoles.Add(-1)
	h.signalAck()
}

// signalAck wakes the ack loop without blocking; pending signals coalesce into one.
func (h *hub) signalAck() { poke(h.ackNotify) }

// poke wakes a loop through its cap-1 channel without blocking; pokes that find one pending
// coalesce into it. A nil channel (a hub built without loops, in tests) is ignored.
func poke(ch chan struct{}) {
	if ch == nil {
		return
	}
	select {
	case ch <- struct{}{}:
	default:
	}
}

// idleTimer is a reusable one-shot timer that costs nothing while disarmed: C is nil until
// arm and again after disarm or after it fired and was consumed through fired.
type idleTimer struct {
	t *time.Timer
	C <-chan time.Time
}

// arm starts the timer for d unless it is already armed.
func (i *idleTimer) arm(d time.Duration) {
	if i.C != nil {
		return
	}
	if i.t == nil {
		i.t = time.NewTimer(d)
	} else {
		i.t.Reset(d)
	}
	i.C = i.t.C
}

// fired marks the timer consumed after a receive from C.
func (i *idleTimer) fired() { i.C = nil }

// disarm stops an armed timer and drains its channel.
func (i *idleTimer) disarm() {
	if i.C == nil {
		return
	}
	if !i.t.Stop() {
		select {
		case <-i.t.C:
		default:
		}
	}
	i.C = nil
}

func (h *hub) pickCandidates(team, prefer, exclude string) []*agent {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if prefer != "" && prefer != exclude {
		if pa := h.agents[prefer]; isAgentRoutable(pa) {
			return []*agent{pa}
		}
	}
	list := h.byTeam[team]
	n := len(list)
	start := 0
	if c := h.rr[team]; c != nil {
		start = int(c.Add(1) & math.MaxInt32) // masked: never negative
	}
	var cands []*agent
	for i := 0; i < n; i++ {
		a := list[(start+i)%n]
		if a.key != exclude && isAgentRoutable(a) {
			cands = append(cands, a)
		}
	}
	return cands
}

// lowestDeliveredAgent prefers an agent whose last-delivered position is lowest so fresh
// queue assignments stay below what the agent has already seen.
func lowestDeliveredAgent(cands []*agent) *agent {
	best := cands[0]
	best.mu.Lock()
	bestCur := best.lastDelivered
	best.mu.Unlock()
	for _, a := range cands[1:] {
		a.mu.Lock()
		c := a.lastDelivered
		a.mu.Unlock()
		if c < bestCur {
			best, bestCur = a, c
		}
	}
	return best
}

func (h *hub) pick(team, prefer, exclude string) *agent {
	cands := h.pickCandidates(team, prefer, exclude)
	if len(cands) == 0 {
		return nil
	}
	if len(cands) == 1 {
		return cands[0]
	}
	return lowestDeliveredAgent(cands)
}

func (h *hub) dropAgentPendingLocked(a *agent) int {
	n := len(a.pending) + len(a.held)
	for _, it := range a.pending {
		h.dropAgentItemLocked(a, it)
	}
	for _, it := range a.held {
		h.dropAgentItemLocked(a, it)
	}
	clear(a.pending)
	a.held = nil
	return n
}

// dropAgentItemLocked keeps what a lost connection still owes, for a pending or a held
// item alike: a queue item the agent still owns and a durable direct become holes (the
// durable copy is redriven); a checkpoint-replay direct copy has no NATS handle, so a hole
// could never resolve if the durable copy was already acked. It goes to unsettled instead,
// which only holds the ack watermark back. That entry is cleared when the seq is acked, and
// never by a timer, so a lost message is never traded for a smaller set.
func (h *hub) dropAgentItemLocked(a *agent, it *item) {
	switch {
	case it.kind == 'b':
	case it.kind == 'd' && it.msg == nil:
		if a.unsettled == nil {
			a.unsettled = map[uint64]struct{}{}
		}
		a.unsettled[it.seq] = struct{}{}
	case it.kind == 'q' && !h.ownsQueueItem(a, it):
	default:
		h.recordHoleLocked(a, it.seq, it.id)
	}
}

// ownsQueueItem reports whether a still holds an unfinished ownership of queue item it.
func (h *hub) ownsQueueItem(a *agent, it *item) bool {
	h.om.Lock()
	defer h.om.Unlock()
	rec := h.owns[it.id]
	return rec != nil && rec.Owner == a.key && rec.State != "released" && rec.State != "acked"
}

func (h *hub) disconnect(a *agent, gen int) {
	a.mu.Lock()
	if a.gen != gen {
		a.mu.Unlock()
		return
	}
	a.connected = false
	if a.conn != nil {
		_ = a.conn.Close()
		a.conn = nil
	}
	n := h.dropAgentPendingLocked(a)
	a.mu.Unlock()
	h.om.Lock()
	if !h.left[a.key] {
		h.gone[a.key] = time.Now()
	}
	h.om.Unlock()
	if n > 0 {
		h.pendingDrop.Add(int64(n))
	}
}

func (h *hub) startFetch(cons jetstream.Consumer) {
	select {
	case <-h.stopCh:
		return
	default:
	}
	if h.rebuiltOwn > 0 || h.hadCheckpoint {
		// Hold new deliveries: wait for known agents to reconnect so checkpoint replay
		// can address them, then replay direct/broadcast/queue in stream order before
		// the live consumer starts.
		h.waitAgentsReconnect()
		select {
		case <-h.stopCh:
			return
		default:
		}
		h.initReplay()
		if h.replayActive.Load() {
			h.replayLoop()
		}
	}
	h.fetchLoop(cons)
}

// Close stops the hub loops, flushes the lazy checkpoint, and closes the queue ledger.
// The durable JetStream consumer is intentionally left in place so a restarted bridge
// resumes from the same consumer and the persisted ownership/checkpoint state.
func (h *hub) Close() error {
	h.closeOnce.Do(func() {
		h.parkMu.Lock()
		h.parkClosed = true
		h.parkMu.Unlock()
		close(h.stopCh)
		h.wg.Wait()
		h.writeCheckpoint()
		h.closeProcessed()
		if h.led != nil {
			h.closeErr = h.led.Close()
		}
	})
	return h.closeErr
}

// waitAgentsReconnect waits briefly for every agent that owned unacked queue or had a
// checkpoint to reconnect after a bridge restart. The timeout bounds a genuinely absent
// agent; its queue ownership is then handled by the normal gone-timeout path.
func (h *hub) waitAgentsReconnect() {
	keys := map[string]bool{}
	h.ckptMu.Lock()
	for k := range h.checkpoints {
		keys[k] = true
	}
	h.ckptMu.Unlock()
	h.om.Lock()
	for _, o := range h.owns {
		if o.Owner != "" && (o.State == "owned" || o.State == "reassigned") {
			keys[o.Owner] = true
		}
	}
	h.om.Unlock()
	if len(keys) == 0 {
		return
	}
	deadline := time.Now().Add(h.reconnectWait)
	for time.Now().Before(deadline) {
		select {
		case <-h.stopCh:
			return
		default:
		}
		all := true
		for k := range keys {
			a := h.get(k)
			ok := false
			if a != nil {
				a.mu.Lock()
				ok = a.routable()
				a.mu.Unlock()
			}
			if !ok {
				all = false
				break
			}
		}
		if all {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// hubPullMax bounds the messages the hub prefetches and hands to one processBatch. It stays
// far below the durable's MaxAckPending (100000), and a batch is processed as soon as one
// message is there, so prefetched messages wait well under AckWait.
const hubPullMax = 500

// The long pull is renewed every hubPullExpiry and the server sends an idle heartbeat every
// hubPullHeartbeat; the expiry stays at least twice the heartbeat (a nats.go requirement).
const (
	hubPullExpiry    = 90 * time.Second
	hubPullHeartbeat = 30 * time.Second
)

// fetchLoop streams the durable consumer with a long-lived pull (heartbeated server-side
// expiry) instead of polling Fetch, so an idle hub costs no request round trips. On a pull
// error it backs off for -hub-fetchmax and opens a new iterator.
func (h *hub) fetchLoop(cons jetstream.Consumer) {
	for {
		select {
		case <-h.stopCh:
			return
		default:
		}
		iter, err := cons.Messages(
			jetstream.PullMaxMessages(hubPullMax),
			jetstream.PullExpiry(hubPullExpiry),
			jetstream.PullHeartbeat(hubPullHeartbeat),
			jetstream.WithMessagesErrOnMissingHeartbeat(false),
		)
		if err == nil && h.consumeIter(iter, func(msgs []jetstream.Msg) { h.processBatch(msgs, false) }) {
			return
		}
		if err != nil {
			bridgeLog().Warn("hub.pull_failed", errAttr(err))
		}
		select {
		case <-h.stopCh:
			return
		case <-time.After(h.fetchMaxWait):
		}
	}
}

// consumeIter feeds iter into process in batches: it blocks for the first message, then
// takes whatever else is already buffered (up to hubPullMax) without waiting for more.
// It returns true when the hub stopped; buffered messages are then left unacked for
// redelivery. It returns false when the iterator failed and must be reopened.
func (h *hub) consumeIter(iter jetstream.MessagesContext, process func([]jetstream.Msg)) bool {
	ch := make(chan jetstream.Msg, hubPullMax)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer close(ch)
		for {
			m, err := iter.Next()
			if err != nil {
				if !errors.Is(err, jetstream.ErrMsgIteratorClosed) {
					bridgeLog().Warn("hub.pull_next_failed", errAttr(err))
				}
				return
			}
			select {
			case ch <- m:
			case <-h.stopCh:
				return
			}
		}
	}()
	stop := func() bool {
		iter.Stop()
		<-done
		return true
	}
	for {
		var first jetstream.Msg
		select {
		case <-h.stopCh:
			return stop()
		case m, ok := <-ch:
			if !ok {
				iter.Stop()
				<-done
				return false
			}
			first = m
		}
		msgs := []jetstream.Msg{first}
	drain:
		for len(msgs) < hubPullMax {
			select {
			case m, ok := <-ch:
				if !ok {
					break drain
				}
				msgs = append(msgs, m)
			default:
				break drain
			}
		}
		select {
		case <-h.stopCh:
			return stop()
		default:
		}
		process(msgs)
	}
}

type batchPlan struct {
	h       *hub
	recs    []ledgerRec
	cursors map[string]uint64
	offers  []func()
	acks    []func()
	naks    []func()
	maxSeq  uint64
}

// ackMsg settles m on the JetStream server. nats.go marks a message it has already naked as
// settled, so m.Ack() on it returns ErrMsgAlreadyAckd and sends nothing; that left a
// redriven direct message pending on the server until its NAK delay ran out. For that case
// the +ACK goes straight to the message's reply subject, which the server accepts for a
// pending message whatever its NAK state.
func (h *hub) ackMsg(m jetstream.Msg) {
	err := m.Ack()
	if err == nil {
		return
	}
	if errors.Is(err, jetstream.ErrMsgAlreadyAckd) {
		if reply := m.Reply(); reply != "" && h.nc != nil {
			if err = h.nc.Publish(reply, []byte("+ACK")); err == nil {
				return
			}
		}
	}
	bridgeLog().Warn("hub.ack_failed", errAttr(err))
}

func (p *batchPlan) ack(m jetstream.Msg) {
	p.acks = append(p.acks, func() {
		if p.h == nil {
			_ = m.Ack() // a plan built without a hub (tests) has no fallback path
			return
		}
		p.h.ackMsg(m)
	})
}

// retryNakDelay is the quick redelivery for transient backpressure (a connected but slow agent).
const retryNakDelay = 200 * time.Millisecond

func (p *batchPlan) nak(h *hub, m jetstream.Msg, delay time.Duration) {
	h.naks.Add(1)
	p.naks = append(p.naks, func() { _ = m.NakWithDelay(delay) })
}

func (p *batchPlan) cursor(key string, seq uint64) {
	if seq > p.cursors[key] {
		p.cursors[key] = seq
	}
}

func (h *hub) scheduleOffer(plan *batchPlan, a *agent, it *item, counter *atomic.Int64, replayOnly bool) {
	plan.offers = append(plan.offers, func() {
		a.mu.Lock()
		if !replayOnly || (a.routable() && a.needsReplay(it)) {
			if counter != nil {
				counter.Add(1)
			}
			h.offer(a, it)
		}
		a.mu.Unlock()
	})
}

// needsReplay reports whether a checkpoint-replayed item still has to reach the agent.
// Direct mail is owed until it is acked, so it is judged by the ack watermark; broadcast
// has no ack and is judged by the delivery cursor, so a restart never re-fans it out.
func (a *agent) needsReplay(it *item) bool {
	if it.kind == 'd' {
		return it.seq > a.ackedDirect
	}
	return a.lastDelivered < it.seq
}

func (h *hub) recordMsgLocked(id string, m jetstream.Msg, kind byte, seq uint64) {
	h.msgs[id] = m
	h.msgKind[id] = kind
	h.msgSeq[id] = seq
}

func (h *hub) processBatch(msgs []jetstream.Msg, replay bool) {
	plan := batchPlan{h: h, cursors: map[string]uint64{}}
	for _, m := range msgs {
		h.processMessage(m, replay, &plan)
	}
	h.commitBatchPlan(&plan)
}

func (h *hub) processMessage(m jetstream.Msg, replay bool, plan *batchPlan) {
	md, err := m.Metadata()
	if err != nil {
		return
	}
	if md.Sequence.Stream > plan.maxSeq {
		plan.maxSeq = md.Sequence.Stream
	}
	p := strings.Split(m.Subject(), ".")
	if len(p) < 3 {
		plan.ack(m)
		return
	}
	if !replay && h.replayDone.Load() && h.hadCheckpoint && md.Sequence.Stream <= h.replayTarget && p[1] == "bcast" {
		plan.ack(m)
		return
	}
	if replay {
		if prev := h.replayProcSeq.Swap(md.Sequence.Stream); prev != 0 && md.Sequence.Stream <= prev {
			h.replayOOO.Add(1)
		}
	}
	h.indexRouted(m, p, md.Sequence.Stream)
	switch p[1] {
	case "bcast":
		h.handleBcastMsg(m, md, p[2], replay, plan)
	case "direct":
		h.handleDirectMsg(m, md, p, replay, plan)
	case "inbox":
		h.handleQueueMsg(m, md, p[2], replay, plan)
	default:
		plan.ack(m)
	}
}

func (h *hub) handleBcastMsg(m jetstream.Msg, md *jetstream.MsgMetadata, team string, replay bool, plan *batchPlan) {
	it := parseItem(m, md, 'b', team)
	it.line = renderLine(it, replay, false)
	h.mu.RLock()
	agents := append([]*agent(nil), h.byTeam[team]...)
	h.mu.RUnlock()
	if replay {
		for _, a := range agents {
			h.scheduleOffer(plan, a, it, &h.replayBcast, true)
		}
		return
	}
	for _, a := range agents {
		if isAgentRoutable(a) {
			h.scheduleOffer(plan, a, it, &h.bcastDeliv, false)
		}
	}
	plan.ack(m)
}

func (h *hub) handleDirectMsg(m jetstream.Msg, md *jetstream.MsgMetadata, p []string, replay bool, plan *batchPlan) {
	if len(p) < 5 {
		plan.ack(m)
		return
	}
	key := p[2] + "." + p[3] + "." + p[4]
	it := parseItem(m, md, 'd', p[2])
	if replay {
		it.msg = nil
		it.line = renderLine(it, true, false)
		if a := h.get(key); a != nil {
			h.scheduleOffer(plan, a, it, &h.replayDirect, true)
		}
		return
	}
	a := h.getOrCreate(key, p[2], p[4])
	if h.settleDirectRedelivery(a, it, m, plan) {
		return
	}
	h.om.Lock()
	h.recordMsgLocked(it.id, m, 'd', it.seq)
	h.om.Unlock()
	redel := md.NumDelivered > 1
	it.line = renderLine(it, redel, false)
	if isAgentRoutable(a) {
		if redel {
			h.replays.Add(1)
		}
		h.scheduleOffer(plan, a, it, nil, false)
		return
	}
	// remember the pending direct seq so newer deliveries to this agent are
	// held until the redelivery is delivered in order
	a.mu.Lock()
	h.recordHoleLocked(a, it.seq, it.id)
	retrySoon := a.connected // connected yet unroutable means slow
	a.mu.Unlock()
	if retrySoon {
		plan.nak(h, m, retryNakDelay)
		return
	}
	// Nobody is connected (offline or SSE-only): redriveHoles delivers this the moment the
	// agent joins, so redelivery only needs to be a slow safety net, backing off per redelivery.
	plan.nak(h, m, ownerlessNakBackoff(h.ownerlessNakDelay, it.deliveries))
}

// settleDirectRedelivery resolves a durable delivery that needs no routing: one the agent
// already acked (its JetStream ack was lost), or one whose checkpoint-replay copy is
// already pending on the agent and only lacks the JetStream handle to ack with.
func (h *hub) settleDirectRedelivery(a *agent, it *item, m jetstream.Msg, plan *batchPlan) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if it.seq <= a.ackedDirect {
		plan.ack(m)
		return true
	}
	if p := replayCopyLocked(a, it.id); p != nil {
		p.msg = m
		h.om.Lock()
		h.recordMsgLocked(it.id, m, 'd', it.seq)
		h.om.Unlock()
		return true
	}
	return false
}

// replayCopyLocked finds a checkpoint-replay direct copy (no JetStream handle) of id that
// is pending on the agent or still held behind an older item.
func replayCopyLocked(a *agent, id string) *item {
	if p := a.pending[id]; p != nil && p.msg == nil {
		return p
	}
	for _, p := range a.held {
		if p.id == id && p.kind == 'd' && p.msg == nil {
			return p
		}
	}
	return nil
}

func (h *hub) handleQueueMsg(m jetstream.Msg, md *jetstream.MsgMetadata, team string, replay bool, plan *batchPlan) {
	h.routeQueueItem(parseItem(m, md, 'q', team), m, team, replay, plan)
}

func (h *hub) routeQueueItem(it *item, m jetstream.Msg, team string, replay bool, plan *batchPlan) {
	h.om.Lock()
	var rec ownRec
	hasRec := false
	if r := h.owns[it.id]; r != nil {
		rec = *r
		hasRec = true
	}
	// A redelivered copy of a message that is already acked (its ownership is pruned, or still
	// marked acked) is only acknowledged again: retaining it would strand its msgs entries.
	alreadyAcked := (hasRec && rec.State == "acked") || (!hasRec && h.wasAckedLocked(it.id))
	if !alreadyAcked {
		h.recordMsgLocked(it.id, m, 'q', it.seq)
	}
	h.om.Unlock()
	if alreadyAcked {
		plan.ack(m)
		return
	}
	if !replay && hasRec && rec.State != "acked" && h.resendPendingQueue(it, m, rec, plan.cursors) {
		return
	}
	if !hasRec {
		h.assignFreshQueue(it, m, team, replay, plan)
		return
	}
	h.handleOwnedQueue(it, m, team, rec, replay, plan)
}

// ownerlessNakBackoffMax caps the redelivery delay of mail nobody can receive yet.
const ownerlessNakBackoffMax = 10 * time.Minute

// ownerlessNakBackoff is the NAK delay for the delivered-th delivery of mail with no
// reachable recipient: base for the first, then doubling per redelivery (at most 2^6) up to
// max(ownerlessNakBackoffMax, base). Delivery on join does not wait for it (redriveHoles).
func ownerlessNakBackoff(base time.Duration, delivered uint64) time.Duration {
	if delivered <= 1 || base <= 0 {
		return base
	}
	limit := max(ownerlessNakBackoffMax, base)
	shift := min(delivered-1, 6)
	if limit>>shift < base {
		return limit
	}
	return base << shift
}

func (h *hub) parkOwnerless(it *item, m jetstream.Msg, team string, plan *batchPlan) {
	delay := ownerlessNakBackoff(h.ownerlessNakDelay, it.deliveries)
	h.naks.Add(1)
	plan.naks = append(plan.naks, func() { _ = m.NakWithDelay(delay) })
	if it.id == "" {
		return
	}
	h.parkMu.Lock()
	defer h.parkMu.Unlock()
	if h.parked == nil {
		h.parked = map[string]*parkedTeam{}
	}
	pt := h.parked[team]
	if pt == nil {
		pt = &parkedTeam{index: map[string]int{}}
		h.parked[team] = pt
	}
	if idx, ok := pt.index[it.id]; ok {
		pt.items[idx] = parkedMsg{msg: m, it: it}
		return
	}
	if len(pt.items) >= ownerlessParkCap || h.parkTotal >= ownerlessParkGlobalCap {
		return
	}
	pt.index[it.id] = len(pt.items)
	pt.items = append(pt.items, parkedMsg{msg: m, it: it})
	h.parkTotal++
}

func (h *hub) popParkedBatch(team string, limit int) []parkedMsg {
	h.parkMu.Lock()
	defer h.parkMu.Unlock()
	pt := h.parked[team]
	if pt == nil || len(pt.items) == 0 {
		delete(h.parked, team)
		delete(h.parkDraining, team)
		return nil
	}
	n := min(limit, len(pt.items))
	batch := append([]parkedMsg(nil), pt.items[:n]...)
	h.parkTotal -= n
	rem := pt.items[n:]
	if len(rem) == 0 {
		delete(h.parked, team)
		return batch
	}
	pt.items = append([]parkedMsg(nil), rem...)
	clear(pt.index)
	for i, pm := range pt.items {
		pt.index[pm.it.id] = i
	}
	return batch
}

func (h *hub) startDrainParked(team string) {
	h.parkMu.Lock()
	if h.parkClosed || h.parkDraining[team] || len(h.parked[team].itemsOrNil()) == 0 {
		h.parkMu.Unlock()
		return
	}
	h.parkDraining[team] = true
	h.wg.Add(1)
	h.parkMu.Unlock()
	go func() {
		defer h.wg.Done()
		h.drainParkedTeam(team)
	}()
}

func (pt *parkedTeam) itemsOrNil() []parkedMsg {
	if pt == nil {
		return nil
	}
	return pt.items
}

func (h *hub) drainParkedTeam(team string) {
	for {
		select {
		case <-h.stopCh:
			h.parkMu.Lock()
			delete(h.parkDraining, team)
			h.parkMu.Unlock()
			return
		default:
		}
		if h.pick(team, "", "") == nil {
			h.parkMu.Lock()
			delete(h.parkDraining, team)
			h.parkMu.Unlock()
			return
		}
		batch := h.popParkedBatch(team, ownerlessDrainBatch)
		if len(batch) == 0 {
			return
		}
		plan := batchPlan{h: h, cursors: map[string]uint64{}}
		for _, pm := range batch {
			h.routeQueueItem(pm.it, pm.msg, team, false, &plan)
		}
		h.commitBatchPlan(&plan)
	}
}

func (h *hub) assignFreshQueue(it *item, m jetstream.Msg, team string, replay bool, plan *batchPlan) {
	target := h.pick(team, "", "")
	if target == nil {
		if replay {
			h.replayQNoTgt.Add(1)
			return
		}
		h.parkOwnerless(it, m, team, plan)
		return
	}
	rec := &ownRec{ID: it.id, Seq: it.seq, Owner: target.key, State: "owned", K: "q"}
	op := "own"
	if h.hadCheckpoint && it.seq <= h.oldProcessed {
		// Out-of-order redelivery older than the processed watermark cannot preserve order.
		it.reassigned = true
		rec.State = "reassigned"
		op = "re"
		h.replayQAncient.Add(1)
	}
	if replay {
		h.replayQFresh.Add(1)
	} else {
		h.liveQFresh.Add(1)
	}
	target.mu.Lock()
	if target.lastDelivered >= it.seq {
		h.qFreshBehind.Add(1)
	}
	target.mu.Unlock()
	h.om.Lock()
	h.owns[it.id] = rec
	h.om.Unlock()
	h.delivery.setOwner(it.id, target.key)
	plan.recs = append(plan.recs, ledgerRec{Op: op, ID: it.id, Seq: it.seq, Owner: target.key, K: "q"})
	it.line = renderLine(it, false, it.reassigned)
	h.scheduleOffer(plan, target, it, nil, false)
	plan.cursor(target.key, it.seq)
}

func (h *hub) canReassignOwner(a *agent, rec ownRec, lft bool, gt time.Time) bool {
	if rec.State == "released" || lft {
		return true
	}
	if a == nil {
		return time.Since(h.started) > h.goneTimeout
	}
	return !gt.IsZero() && time.Since(gt) > h.goneTimeout
}

func (h *hub) handleOwnedQueue(it *item, m jetstream.Msg, team string, rec ownRec, replay bool, plan *batchPlan) {
	if rec.State == "acked" {
		plan.ack(m)
		return
	}
	owner := rec.Owner
	a := h.get(owner)
	h.om.Lock()
	lft, gt := h.left[owner], h.gone[owner]
	h.om.Unlock()
	routable := !lft && isAgentRoutable(a)
	if a != nil && !routable && rec.State == "owned" && !lft {
		a.mu.Lock()
		h.recordHoleLocked(a, it.seq, it.id)
		a.mu.Unlock()
	}
	if routable {
		// sticky: redelivery goes to the same agent
		it.line = renderLine(it, true, rec.State == "reassigned")
		h.scheduleOffer(plan, a, it, nil, false)
		h.replays.Add(1)
		plan.cursor(a.key, it.seq)
		return
	}
	if !h.canReassignOwner(a, rec, lft, gt) {
		if !replay {
			plan.nak(h, m, retryNakDelay)
		}
		return
	}
	h.reassignQueue(it, m, team, owner, rec, replay, plan)
}

func (h *hub) reassignQueue(it *item, m jetstream.Msg, team, owner string, rec ownRec, replay bool, plan *batchPlan) {
	target := h.pick(team, "", owner)
	if target == nil {
		if !replay {
			h.parkOwnerless(it, m, team, plan)
		}
		return
	}
	if oa := h.get(owner); oa != nil {
		oa.mu.Lock()
		h.delHoleLocked(oa, rec.Seq)
		delete(oa.assignedQ, rec.Seq)
		h.flushHeld(oa)
		oa.mu.Unlock()
	}
	h.om.Lock()
	if cur := h.owns[it.id]; cur != nil {
		if cur.State == "acked" {
			h.om.Unlock()
			plan.ack(m)
			return
		}
		cur.Owner, cur.State = target.key, "reassigned"
		rec = *cur
	} else {
		rec.Owner, rec.State = target.key, "reassigned"
		r := rec
		h.owns[it.id] = &r
	}
	h.om.Unlock()
	h.delivery.setOwner(it.id, target.key)
	plan.recs = append(plan.recs, ledgerRec{Op: "re", ID: it.id, Seq: rec.Seq, Owner: target.key, K: "q"})
	h.reassigned.Add(1)
	h.rerouted.Add(1)
	it.reassigned = true
	it.line = renderLine(it, false, true)
	h.scheduleOffer(plan, target, it, nil, false)
	plan.cursor(target.key, it.seq)
}

func (h *hub) commitBatchPlan(plan *batchPlan) {
	if len(plan.recs) > 0 {
		if err := h.led.commit(plan.recs); err != nil { // commit-before-delivery
			bridgeLog().Error("hub.ledger_commit_failed", errAttr(err))
		}
	}
	h.om.Lock()
	for k, v := range plan.cursors {
		if v > h.cursors[k] {
			h.cursors[k] = v
		}
	}
	h.om.Unlock()
	for _, f := range plan.offers {
		f()
	}
	for _, f := range plan.acks {
		f()
	}
	for _, f := range plan.naks {
		f()
	}
	h.noteProcessed(plan.maxSeq)
}

// resendPendingQueue handles AckWait redelivery of a queue item already pending on a
// connected owner. Both JetStream messages stay unacked until the agent acks.
func (h *hub) resendPendingQueue(it *item, m jetstream.Msg, rec ownRec, cursors map[string]uint64) bool {
	oa := h.get(rec.Owner)
	if oa == nil {
		return false
	}
	oa.mu.Lock()
	defer oa.mu.Unlock()
	pit := oa.pending[it.id]
	if pit == nil || !oa.routable() {
		return false
	}
	pit.msg = m
	pit.deliveries = it.deliveries
	h.om.Lock()
	h.msgs[it.id] = m
	h.msgKind[it.id] = 'q'
	h.msgSeq[it.id] = it.seq
	h.om.Unlock()
	h.push(oa, renderLine(it, true, rec.State == "reassigned"))
	h.replays.Add(1)
	if it.seq > cursors[oa.key] {
		cursors[oa.key] = it.seq
	}
	return true
}

func parseItem(m jetstream.Msg, md *jetstream.MsgMetadata, kind byte, team string) *item {
	var e struct {
		ID      string `json:"id"`
		TS      string `json:"ts"`
		Summary string `json:"summary"`
	}
	_ = json.Unmarshal(m.Data(), &e)
	sent := e.TS
	if sent == "" {
		sent = e.Summary
	}
	if sent == "" {
		sent = strconv.FormatInt(time.Now().UnixNano(), 10)
	}
	return &item{msg: m, id: e.ID, sent: sent, team: team, raw: m.Data(), seq: md.Sequence.Stream, kind: kind, deliveries: md.NumDelivered}
}

// closeAgentStream forcibly closes a connected agent's stream so a /hub/leave
// call causes the stream goroutine to exit with reason=left.
func (h *hub) closeAgentStream(agentKey string) {
	a := h.get(agentKey)
	if a == nil {
		return
	}
	a.mu.Lock()
	a.endStreamLocked()
	a.mu.Unlock()
}

// endStreamLocked asks the current stream's goroutine to finish the HTTP body and close the
// connection. The goroutine is the only writer of the connection, so nothing is written here.
func (a *agent) endStreamLocked() {
	if a.stop != nil {
		close(a.stop)
		a.stop = nil
	}
}

// closeStreamGen closes the agent's stream only while generation gen is still its current
// one, running whileHeld under the agent lock so nothing can attach in between. It reports
// whether it closed anything; a stream already replaced by a newer one is left alone.
func (h *hub) closeStreamGen(agentKey string, gen int, whileHeld func()) bool {
	a := h.get(agentKey)
	if a == nil {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.gen != gen || a.conn == nil {
		return false
	}
	a.kickedGen = gen
	a.endStreamLocked()
	whileHeld()
	return true
}

func (h *hub) attachAgentConn(a *agent, conn net.Conn, bw *bufio.Writer) (int, chan []byte, <-chan struct{}) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.endStreamLocked()
	a.gen++
	a.conn, a.bw = conn, bw
	a.stop = make(chan struct{})
	a.ch = make(chan []byte, h.qcap)
	ch := a.ch
	a.connected, a.slow = true, false
	re := make([]*item, 0, len(a.pending))
	for _, it := range a.pending {
		re = append(re, it)
	}
	sort.Slice(re, func(i, j int) bool { return re[i].seq < re[j].seq })
	for _, it := range re {
		h.push(a, it.line)
	}
	h.flushHeld(a)
	return a.gen, ch, a.stop
}

// chunkTerminator ends a chunked HTTP body: a zero-length chunk and the empty trailer.
const chunkTerminator = "0\r\n\r\n"

func (h *hub) drainAgentWrites(conn net.Conn, bw *bufio.Writer, ch <-chan []byte, done, stop <-chan struct{}) string {
	writeChunk := func(payload []byte) error {
		_ = conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
		if _, err := fmt.Fprintf(bw, "%x\r\n", len(payload)); err != nil {
			return err
		}
		if _, err := bw.Write(payload); err != nil {
			return err
		}
		if _, err := bw.WriteString("\r\n"); err != nil {
			return err
		}
		return bw.Flush()
	}
	timer := time.NewTimer(h.keepalive)
	defer timer.Stop()
	resetTimer := func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(h.keepalive)
	}
	for {
		select {
		case <-done:
			return "client_closed"
		case <-h.stopCh:
			return "shutdown"
		case <-stop:
			// Replaced, left or revoked: end the body cleanly so the client sees a normal EOF.
			_ = conn.SetWriteDeadline(time.Now().Add(time.Second))
			if _, err := bw.WriteString(chunkTerminator); err == nil {
				_ = bw.Flush()
			}
			return "kicked"
		case l := <-ch:
			buf := append([]byte(nil), l...)
			for i := 0; i < 63; i++ {
				select {
				case l2 := <-ch:
					buf = append(buf, l2...)
				default:
					i = 64
				}
			}
			if writeChunk(buf) != nil {
				return "write_error"
			}
			resetTimer()
		case <-timer.C:
			if writeChunk([]byte{'\n'}) != nil {
				return "write_error"
			}
			timer.Reset(h.keepalive)
		}
	}
}

// logStreamClose logs one stream close and counts it by reason for /metrics.
func (h *hub) logStreamClose(team, ws, name string, gen int, reason string) {
	bridgeLog().Info("hub.stream_close", "team", team, "ws", ws, "agent", name, "gen", gen, "reason", reason)
	if h.srv != nil {
		h.srv.metrics.countHubClose(reason)
	}
}

// serveAgent runs one agent stream. onAttach, when set, receives the stream's generation
// right after it becomes the agent's current stream.
func (h *hub) serveAgent(w http.ResponseWriter, r *http.Request, team, ws, name string, onAttach func(gen int)) {
	key := team + "." + ws + "." + name
	a := h.getOrCreate(key, team, name)
	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "no hijack", 500)
		return
	}
	conn, bw, err := hj.Hijack()
	if err != nil {
		return
	}
	if tc, ok := conn.(*net.TCPConn); ok && h.sndBuf > 0 {
		_ = tc.SetWriteBuffer(h.sndBuf)
	}
	gen, ch, stop := h.attachAgentConn(a, conn, bw.Writer)
	if onAttach != nil {
		onAttach(gen)
	}
	bridgeLog().Info("hub.stream_open", "team", team, "ws", ws, "agent", name, "gen", gen)
	h.redriveHoles(a)
	h.startDrainParked(team)
	h.om.Lock()
	delete(h.left, key)
	delete(h.gone, key)
	h.om.Unlock()
	_, _ = bw.WriteString("HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\n\r\n")
	if bw.Flush() != nil {
		_ = conn.Close()
		h.disconnect(a, gen)
		h.logStreamClose(team, ws, name, gen, "write_error")
		return
	}
	done := make(chan struct{})
	go func() {
		_, _ = bufio.NewReader(conn).ReadByte()
		close(done)
		_ = conn.Close()
	}()
	var drainReason string
	defer func() {
		reason := h.streamCloseReason(a, key, gen, drainReason, done) // before disconnect, which takes a.mu
		h.disconnect(a, gen)
		_ = conn.Close() // disconnect only closes the current generation's connection
		h.logStreamClose(team, ws, name, gen, reason)
	}()
	drainReason = h.drainAgentWrites(conn, bw.Writer, ch, done, stop)
}

// streamCloseReason names why a stream ended. Precedence: shutdown, replaced, slow_client,
// kicked (an auth change ended it), left (an explicit leave), then what the writer reported.
// An auth kick also marks the agent as left, so kicked must be checked before left.
func (h *hub) streamCloseReason(a *agent, key string, gen int, drain string, done <-chan struct{}) string {
	select {
	case <-h.stopCh:
		return "shutdown"
	default:
	}
	a.mu.Lock()
	replaced, slow, kicked := a.gen != gen, a.slow, a.kickedGen == gen
	a.mu.Unlock()
	switch {
	case replaced:
		return "replaced"
	case slow:
		return "slow_client"
	case kicked:
		return "kicked"
	}
	h.om.Lock()
	left := h.left[key]
	h.om.Unlock()
	if left {
		return "left"
	}
	if drain == "write_error" {
		select {
		case <-done:
			return "client_closed"
		default:
		}
	}
	return drain
}

func (h *hub) buildRedriveItem(a *agent, msg jetstream.Msg, rec *ownRec) *item {
	md, err := msg.Metadata()
	if err != nil {
		return nil
	}
	p := strings.Split(msg.Subject(), ".")
	if len(p) < 3 {
		return nil
	}
	switch p[1] {
	case "direct":
		if len(p) < 5 || p[2]+"."+p[3]+"."+p[4] != a.key {
			return nil
		}
		it := parseItem(msg, md, 'd', p[2])
		it.line = renderLine(it, true, false)
		return it
	case "inbox":
		if rec == nil || rec.Owner != a.key || (rec.State != "owned" && rec.State != "reassigned") {
			return nil
		}
		it := parseItem(msg, md, 'q', p[2])
		it.line = renderLine(it, true, rec.State == "reassigned")
		return it
	default:
		return nil
	}
}

func (h *hub) snapshotMsgAndOwn(id string) (jetstream.Msg, *ownRec) {
	h.om.Lock()
	defer h.om.Unlock()
	msg := h.msgs[id]
	if r := h.owns[id]; r != nil {
		cp := *r
		return msg, &cp
	}
	return msg, nil
}

// redriveHoles re-offers messages whose still-unacked JetStream handle is retained in
// h.msgs when a connection returns. This resolves ordering holes even if NATS has not
// redelivered the message yet; duplicates are harmless (same-agent dedup by id).
func (h *hub) redriveHoles(a *agent) {
	a.mu.Lock()
	if len(a.holes) == 0 {
		a.mu.Unlock()
		return
	}
	seqs := make([]uint64, 0, len(a.holes))
	ids := make(map[uint64]string, len(a.holes))
	for seq := range a.holes {
		seqs = append(seqs, seq)
		ids[seq] = a.holeIDs[seq]
	}
	a.mu.Unlock()
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
	for _, seq := range seqs {
		id := ids[seq]
		if id == "" {
			continue
		}
		msg, rec := h.snapshotMsgAndOwn(id)
		if msg == nil {
			continue
		}
		it := h.buildRedriveItem(a, msg, rec)
		if it == nil {
			continue
		}
		a.mu.Lock()
		if _, ok := a.holes[seq]; ok && it.kind != 'b' {
			if _, pended := a.pending[it.id]; !pended {
				h.offer(a, it)
			}
		}
		a.mu.Unlock()
	}
}

func (h *hub) ackPendingItem(a *agent, it *item) {
	if it.kind == 'q' {
		delete(a.assignedQ, it.seq)
		h.om.Lock()
		if rec := h.owns[it.id]; rec != nil && rec.State != "acked" && rec.State != "acking" {
			rec.State = "acking"
			h.ackPend = append(h.ackPend, ackItem{id: it.id, seq: it.seq, owner: a.key, msg: it.msg})
		} else if h.msgs[it.id] != nil {
			h.ackPend = append(h.ackPend, ackItem{id: it.id, seq: it.seq, owner: a.key, msg: h.msgs[it.id]})
		}
		h.om.Unlock()
		h.signalAck()
		return
	}
	// direct: no ledger fsync on the ack/delivery path; ack JetStream now
	a.noteDirectAckedLocked(it.seq)
	h.om.Lock()
	sm := it.msg
	if sm == nil {
		sm = h.msgs[it.id]
	}
	delete(h.msgs, it.id)
	delete(h.msgKind, it.id)
	delete(h.msgSeq, it.id)
	h.om.Unlock()
	if sm != nil {
		h.ackMsg(sm)
	}
	h.acked.Add(1)
	h.ackedD.Add(1)
}

func (h *hub) ackRetainedMsg(key, id string) bool {
	h.om.Lock()
	sm, kind, seq, rec := h.msgs[id], h.msgKind[id], h.msgSeq[id], h.owns[id]
	if sm == nil {
		h.om.Unlock()
		return false
	}
	if kind == 'd' {
		delete(h.msgs, id)
		delete(h.msgKind, id)
		delete(h.msgSeq, id)
		h.om.Unlock()
		h.ackMsg(sm)
		h.acked.Add(1)
		h.ackedD.Add(1)
		if oa := h.get(key); oa != nil {
			oa.mu.Lock()
			h.delHoleLocked(oa, seq)
			oa.noteDirectAckedLocked(seq)
			h.flushHeld(oa)
			oa.mu.Unlock()
		}
		return true
	}
	if kind == 'q' && rec != nil && rec.State != "acked" && rec.State != "acking" {
		rec.State = "acking"
		h.ackPend = append(h.ackPend, ackItem{id: id, seq: rec.Seq, owner: rec.Owner, msg: sm})
		h.om.Unlock()
		h.signalAck()
		return true
	}
	h.om.Unlock()
	return false
}

// serveAck applies only queue/direct IDs from this agent's pending ledger. Broadcast
// (kind b) is fanout with no pending or ownership entry, so it is omitted from Applied.
func (h *hub) serveAck(w http.ResponseWriter, r *http.Request, key string) {
	a := h.get(key)
	var ids []string
	_ = json.NewDecoder(r.Body).Decode(&ids)
	applied := []string{}
	if a != nil {
		a.mu.Lock()
		for _, id := range ids {
			if it := a.pending[id]; it != nil {
				delete(a.pending, id)
				h.delHoleLocked(a, it.seq)
				h.ackPendingItem(a, it)
				applied = append(applied, id)
			}
		}
		h.flushHeld(a)
		a.mu.Unlock()
		for _, id := range ids {
			if h.ackRetainedMsg(key, id) {
				applied = append(applied, id)
			}
		}
	}
	_ = json.NewEncoder(w).Encode(applied)
}

// rememberAckedLocked records a recently acked queue ID in a bounded FIFO cache.
func (h *hub) rememberAckedLocked(id string) {
	if id == "" {
		return
	}
	if h.ackedIDs == nil {
		h.ackedIDs = make(map[string]struct{})
	}
	if _, ok := h.ackedIDs[id]; ok {
		return
	}
	h.ackedIDs[id] = struct{}{}
	h.delivery.markAcked(id)
	if len(h.ackedRing) < hubAckedCacheCap {
		h.ackedRing = append(h.ackedRing, id)
		return
	}
	old := h.ackedRing[h.ackedNext]
	delete(h.ackedIDs, old)
	h.ackedRing[h.ackedNext] = id
	h.ackedNext = (h.ackedNext + 1) % hubAckedCacheCap
}

func (h *hub) wasAckedLocked(id string) bool {
	_, ok := h.ackedIDs[id]
	return ok
}

// releaseAcks commits ack records, and only after the commit succeeds releases ownership
// (acks JetStream), updates state and lets held deliveries through.
func (h *hub) releaseAcks() bool {
	h.om.Lock()
	pend := h.ackPend
	h.ackPend = nil
	h.om.Unlock()
	if len(pend) == 0 {
		return true
	}
	recs := make([]ledgerRec, 0, len(pend))
	for _, it := range pend {
		recs = append(recs, ledgerRec{Op: "ack", ID: it.id})
	}
	if err := h.led.commit(recs); err != nil {
		bridgeLog().Error("hub.ack_commit_failed", errAttr(err))
		h.om.Lock()
		h.ackPend = append(pend, h.ackPend...)
		h.om.Unlock()
		return false
	}
	touched := map[*agent]bool{}
	for _, it := range pend {
		h.ackMsg(it.msg)
		h.acked.Add(1)
		h.om.Lock()
		if rec := h.owns[it.id]; rec != nil {
			rec.State = "acked"
			h.delivery.setOwner(it.id, rec.Owner)
			if rec.K == "q" {
				h.ackedQ.Add(1)
			} else {
				h.ackedD.Add(1)
			}
			// Acked ownership is terminal. Keep only the bounded recent-ack cache
			// so the in-memory owns/msg maps stay bounded by inflight work, not lifetime traffic.
			h.rememberAckedLocked(it.id)
			delete(h.owns, it.id)
		}
		delete(h.msgs, it.id)
		delete(h.msgKind, it.id)
		delete(h.msgSeq, it.id)
		h.om.Unlock()
		if oa := h.get(it.owner); oa != nil {
			oa.mu.Lock()
			h.delHoleLocked(oa, it.seq)
			delete(oa.assignedQ, it.seq)
			oa.mu.Unlock()
			touched[oa] = true
		}
	}
	for a := range touched {
		a.mu.Lock()
		h.flushHeld(a)
		a.mu.Unlock()
	}
	return true
}

// ackRetryDelay spaces the retries of a failed ledger commit.
const ackRetryDelay = 50 * time.Millisecond

// ackSweepMax caps the sweep period so a large -hub-ackwait cannot stall ghost-hole pruning.
const ackSweepMax = 5 * time.Second

// ackLoop commits acked ownership to the ledger and flushes held deliveries as soon as
// ackNotify fires. A failed commit is retried after ackRetryDelay. While at least one hole
// is open a sweep timer (ackWait/2, at most ackSweepMax) prunes ghost holes; with no hole
// there is no timer and the loop sleeps until the next signal.
func (h *hub) ackLoop() {
	var sweep idleTimer
	defer sweep.disarm()
	var retry <-chan time.Time
	for {
		select {
		case <-h.stopCh:
			return
		case <-h.ackNotify:
			h.ackWakes.Add(1)
			h.flushAllHeld(false)
		case <-sweep.C:
			h.ackWakes.Add(1)
			sweep.fired()
			if h.activeHoles.Load() > 0 {
				h.flushAllHeld(true)
			}
		case <-retry:
			h.ackWakes.Add(1)
		}
		retry = nil
		if !h.releaseAcks() {
			retry = time.After(ackRetryDelay)
		}
		if h.activeHoles.Load() > 0 {
			sweep.arm(h.ackSweepInterval())
		} else {
			sweep.disarm()
		}
	}
}

// ackSweepInterval is the ghost-hole sweep period: ackWait/2 within [10ms, ackSweepMax].
func (h *hub) ackSweepInterval() time.Duration {
	return min(max(h.ackWait/2, 10*time.Millisecond), ackSweepMax)
}

// flushAllHeld lets held deliveries through for every agent with holes or held items;
// prune also drops ghost holes older than ackWait.
func (h *hub) flushAllHeld(prune bool) {
	for _, a := range h.snapshotAgents() {
		a.mu.Lock()
		if len(a.holes) > 0 || len(a.held) > 0 {
			if prune {
				h.pruneGhostHolesLocked(a, time.Now())
			}
			h.flushHeld(a)
		}
		a.mu.Unlock()
	}
}

// pruneGhostHolesLocked drops an ordering hole that has neither a retained unacked
// JetStream handle nor a live queue ownership. Such a hole can no longer be resolved by
// redelivery; keeping it would strand every newer held delivery for that agent.
func (h *hub) pruneGhostHolesLocked(a *agent, now time.Time) {
	changed := false
	for seq := range a.holes {
		if now.Sub(a.holes[seq]) < h.ackWait {
			continue
		}
		id := a.holeIDs[seq]
		h.om.Lock()
		rec := h.owns[id]
		msg := h.msgs[id]
		ghost := msg == nil && (rec == nil || rec.State == "acked" || rec.State == "released")
		h.om.Unlock()
		if ghost {
			h.delHoleLocked(a, seq)
			delete(a.holeIDs, seq)
			changed = true
		}
	}
	if changed {
		h.flushHeld(a)
	}
}

func (h *hub) clearAgentQueueHoles(agentKey string, release []ownRec, dropAssigned bool) {
	a := h.get(agentKey)
	if a == nil {
		return
	}
	a.mu.Lock()
	for _, rec := range release {
		h.delHoleLocked(a, rec.Seq)
		if dropAssigned {
			delete(a.assignedQ, rec.Seq)
		}
	}
	h.flushHeld(a)
	a.mu.Unlock()
}

func (h *hub) onAgentLeave(agentKey string) {
	h.om.Lock()
	h.left[agentKey] = true
	var release []ownRec
	for _, rec := range h.owns {
		if rec.Owner == agentKey && rec.K == "q" && (rec.State == "owned" || rec.State == "reassigned") {
			release = append(release, *rec)
		}
	}
	h.om.Unlock()
	h.clearAgentQueueHoles(agentKey, release, false)
	relRecs := make([]ledgerRec, 0, len(release))
	for _, rec := range release {
		relRecs = append(relRecs, ledgerRec{Op: "rel", ID: rec.ID})
	}
	if len(relRecs) > 0 {
		if err := h.led.commit(relRecs); err != nil {
			bridgeLog().Error("hub.leave_commit_failed", errAttr(err))
		}
	}
	h.om.Lock()
	for _, rec := range release {
		if r2 := h.owns[rec.ID]; r2 != nil {
			r2.State = "released"
		}
	}
	h.om.Unlock()
	h.clearAgentQueueHoles(agentKey, release, true)
}

type hubAgentStats struct {
	conn, pend, held, assignedQ      int
	holesTotal, agentsHoles, agentsH int
	oldestHole                       time.Duration
}

func (h *hub) collectAgentStats() hubAgentStats {
	var st hubAgentStats
	for _, a := range h.snapshotAgents() {
		a.mu.Lock()
		if a.connected {
			st.conn++
		}
		st.pend += len(a.pending)
		st.held += len(a.held)
		st.assignedQ += len(a.assignedQ)
		st.holesTotal += len(a.holes)
		if len(a.holes) > 0 {
			st.agentsHoles++
			for _, t := range a.holes {
				if age := time.Since(t); age > st.oldestHole {
					st.oldestHole = age
				}
			}
		}
		if len(a.held) > 0 {
			st.agentsH++
		}
		a.mu.Unlock()
	}
	return st
}

func (h *hub) serveStats(w http.ResponseWriter, _ *http.Request) {
	joined, maxTotal, maxJ := 0, 0, 0
	if h.srv != nil {
		joined, maxTotal, maxJ = h.srv.presenceLeases().activeCounts()
	}
	ast := h.collectAgentStats()
	h.om.Lock()
	inflight, ownTotal := 0, len(h.owns)
	for _, r := range h.owns {
		if r.State == "owned" || r.State == "reassigned" || r.State == "released" {
			inflight++
		}
	}
	h.om.Unlock()
	hopEntries, hopCap := 0, 0
	if h.srv != nil {
		hopEntries, hopCap = h.srv.hops.stats()
	}
	_, _ = fmt.Fprintf(w, `{"joined":%d,"max_joined_seen":%d,"max_total_seen":%d,"team_cap":%d,"join_ttl_ms":%d,"connected":%d,"pending":%d,"held":%d,"inflight_owned":%d,"owns_total":%d,`+
		`"slow_disconnects":%d,"rerouted":%d,"reassigned":%d,"replays":%d,"acked":%d,"acked_direct":%d,"acked_queue":%d,"naks":%d,`+
		`"pending_dropped_to_ackwait":%d,"bcast_deliveries":%d,"held_events":%d,"held_flushed":%d,`+
		`"ledger_fsyncs":%d,"ledger_commits":%d,"ledger_records":%d,"ledger_bytes":%d,"ledger_ms":%d,"ledger_max_ms":%d,"ledger_max_batch":%d,`+
		`"assigned_q_inflight":%d,"rebuilt_owns":%d,"rebuilt_cursors":%d,`+
		`"checkpoint_writes":%d,"checkpoint_ms":%d,"checkpoint_bytes":%d,"replay_active":%d,"replay_done":%d,"replay_target":%d,"replay_start":%d,"replay_frontier":%d,"replay_last_seq":%d,"replay_ooo":%d,"replay_direct":%d,"replay_bcast":%d,"replay_q_fresh":%d,"live_q_fresh":%d,"replay_q_notarget":%d,"q_fresh_behind":%d,"replay_q_ancient":%d,"old_processed_seq":%d,"processed_seq":%d,`+
		`"bcast_allowed":%d,"bcast_rejected":%d,"uptime_ms":%d,"holes_total":%d,"agents_with_holes":%d,"agents_with_held":%d,"oldest_hole_ms":%d,"hop_entries":%d,"hop_cap":%d}`,
		joined, maxJ, maxTotal, h.teamCap, bus.PresenceMaxAge.Milliseconds(), ast.conn, ast.pend, ast.held, inflight, ownTotal,
		h.slowDisc.Load(), h.rerouted.Load(), h.reassigned.Load(), h.replays.Load(), h.acked.Load(), h.ackedD.Load(), h.ackedQ.Load(), h.naks.Load(),
		h.pendingDrop.Load(), h.bcastDeliv.Load(), h.heldEvents.Load(), h.heldFlushed.Load(),
		h.led.fsyncs.Load(), h.led.batches.Load(), h.led.records.Load(), h.led.bytes.Load(), h.led.nanos.Load()/1e6, h.led.maxNs.Load()/1e6, h.led.maxRecs.Load(),
		ast.assignedQ, h.rebuiltOwn, h.rebuiltCur,
		h.checkpointWrites.Load(), h.checkpointNanos.Load()/1e6, h.checkpointBytes.Load(),
		boolInt(h.replayActive.Load()), boolInt(h.replayDone.Load()), h.replayTarget, h.replayStart, h.replayFrontier.Load(), h.replayLastSeq.Load(), h.replayOOO.Load(), h.replayDirect.Load(), h.replayBcast.Load(), h.replayQFresh.Load(), h.liveQFresh.Load(), h.replayQNoTgt.Load(), h.qFreshBehind.Load(), h.replayQAncient.Load(), h.oldProcessed, h.processedSeq.Load(),
		h.bcastAllowed.Load(), h.bcastRejected.Load(), time.Since(h.started).Milliseconds(),
		ast.holesTotal, ast.agentsHoles, ast.agentsH, ast.oldestHole.Milliseconds(), hopEntries, hopCap)
}

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

// rebuildLedger replays the committed log; a trailing partial line (uncommitted, killed
// mid-write) is truncated.
func (h *hub) rebuildLedger(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	good := h.replayLedgerLines(data)
	if good < len(data) {
		if err := os.Truncate(path, int64(good)); err != nil {
			return err
		}
	}
	h.rebuildAgentHoles(time.Now())
	return nil
}

func (h *hub) replayLedgerLines(data []byte) int {
	good := 0
	for {
		nl := bytes.IndexByte(data[good:], '\n')
		if nl < 0 {
			break
		}
		var r ledgerRec
		if json.Unmarshal(data[good:good+nl], &r) != nil {
			break
		}
		good += nl + 1
		h.applyLedgerRecord(r)
	}
	return good
}

func (h *hub) applyLedgerRecord(r ledgerRec) {
	switch r.Op {
	case "own":
		h.owns[r.ID] = &ownRec{ID: r.ID, Seq: r.Seq, Owner: r.Owner, State: "owned", K: r.K}
	case "re":
		h.applyReassignRecord(r)
	case "rel":
		if o := h.owns[r.ID]; o != nil {
			o.State = "released"
		}
	case "ack":
		if o := h.owns[r.ID]; o != nil {
			o.State = "acked"
		}
		h.om.Lock()
		h.rememberAckedLocked(r.ID)
		h.om.Unlock()
	}
}

func (h *hub) applyReassignRecord(r ledgerRec) {
	o := h.owns[r.ID]
	if o == nil {
		h.owns[r.ID] = &ownRec{ID: r.ID, Seq: r.Seq, Owner: r.Owner, State: "reassigned", K: r.K}
		return
	}
	o.Owner, o.State = r.Owner, "reassigned"
	if r.Seq > o.Seq {
		o.Seq = r.Seq
	}
}

func (h *hub) rebuildAgentHoles(now time.Time) {
	cursors := map[string]uint64{}
	for id, rec := range h.owns {
		if rec.Owner != "" && rec.Seq > cursors[rec.Owner] {
			cursors[rec.Owner] = rec.Seq
		}
		if rec.State == "acked" {
			delete(h.owns, id)
		}
	}
	h.cursors = cursors
	h.rebuiltOwn = len(h.owns)
	h.rebuiltCur = len(cursors)
	for _, o := range h.owns {
		if (o.State != "owned" && o.State != "reassigned") || o.Owner == "" {
			continue
		}
		a := h.getOrCreate(o.Owner, strings.SplitN(o.Owner, ".", 2)[0], o.Owner[strings.LastIndex(o.Owner, ".")+1:])
		a.mu.Lock()
		if o.K == "q" {
			a.assignedQ[o.Seq] = true
		}
		// at-risk holes are rebuilt for every unacked message; after restart the recorded
		// owner is waited for (no reroute at restart).
		h.addHoleLocked(a, o.Seq, now)
		a.holeIDs[o.Seq] = o.ID
		a.mu.Unlock()
	}
}

const (
	defaultHubTeamCap        = 50
	defaultHubBroadcastRate  = 10.0
	defaultHubKeepalive      = 30 * time.Second
	defaultOwnerlessNakDelay = 30 * time.Second
	defaultReconnectWait     = 8 * time.Second
	ownerlessParkCap         = 4096
	ownerlessParkGlobalCap   = 16384
	ownerlessDrainBatch      = 256
	// hubAckedCacheCap bounds the recent-ack window that lets a restart suppress a
	// redelivery whose ledger ack was fsynced just before the NATS ack was processed.
	hubAckedCacheCap = 16384
)

type hubConfig struct {
	ledgerPath        string
	checkpointPath    string
	qcap              int
	sndBuf            int
	ackWait           time.Duration
	goneTimeout       time.Duration
	keepalive         time.Duration
	durable           string
	groupWindow       time.Duration
	fetchMaxWait      time.Duration
	ownerlessNakDelay time.Duration
	reconnectWait     time.Duration
	teamCap           int
	broadcastRate     float64
}

func (cfg *hubConfig) applyDefaults() {
	if cfg.qcap <= 0 {
		cfg.qcap = 4096
	}
	if cfg.ackWait <= 0 {
		cfg.ackWait = 5 * time.Second
	}
	if cfg.goneTimeout <= 0 {
		cfg.goneTimeout = 30 * time.Second
	}
	if cfg.keepalive <= 0 {
		cfg.keepalive = defaultHubKeepalive
	}
	if cfg.durable == "" {
		cfg.durable = "hub"
	}
	if cfg.fetchMaxWait <= 0 {
		cfg.fetchMaxWait = 50 * time.Millisecond
	}
	if cfg.ownerlessNakDelay <= 0 {
		cfg.ownerlessNakDelay = defaultOwnerlessNakDelay
	}
	if cfg.reconnectWait <= 0 {
		cfg.reconnectWait = defaultReconnectWait
	}
	if cfg.teamCap <= 0 {
		cfg.teamCap = defaultHubTeamCap
	}
	if cfg.broadcastRate <= 0 {
		cfg.broadcastRate = defaultHubBroadcastRate
	}
	if cfg.checkpointPath == "" {
		cfg.checkpointPath = cfg.ledgerPath + ".ckpt"
	}
}

func newHub(s *Server, cfg hubConfig) (*hub, error) {
	cfg.applyDefaults()
	h := &hub{
		delivery: newDeliveryIndex(deliveryIndexCap, deliveryIndexTTL),
		agents:   map[string]*agent{}, byTeam: map[string][]*agent{}, rr: map[string]*atomic.Uint64{},
		qcap: cfg.qcap, sndBuf: cfg.sndBuf, srv: s,
		owns: map[string]*ownRec{}, msgs: map[string]jetstream.Msg{}, msgKind: map[string]byte{}, msgSeq: map[string]uint64{},
		cursors: map[string]uint64{}, left: map[string]bool{}, gone: map[string]time.Time{},
		checkpoints: map[string]uint64{}, checkpointPath: cfg.checkpointPath,
		processedPath:      cfg.checkpointPath + ".seq",
		checkpointInterval: 500 * time.Millisecond,
		bcastBuckets:       map[string]*rateBucket{},
		goneTimeout:        cfg.goneTimeout, ackWait: cfg.ackWait, keepalive: cfg.keepalive, started: time.Now(),
		fetchMaxWait:      cfg.fetchMaxWait,
		ownerlessNakDelay: cfg.ownerlessNakDelay,
		reconnectWait:     cfg.reconnectWait,
		ledgerPath:        cfg.ledgerPath,
		teamCap:           cfg.teamCap, broadcastRate: cfg.broadcastRate,
		parked:       map[string]*parkedTeam{},
		parkDraining: map[string]bool{},
		stopCh:       make(chan struct{}),
		ackNotify:    make(chan struct{}, 1),
		ckptNotify:   make(chan struct{}, 1),
	}
	if err := h.loadCheckpoints(); err != nil {
		return nil, err
	}
	h.loadProcessed()
	if err := h.rebuildLedger(cfg.ledgerPath); err != nil {
		return nil, err
	}
	l, err := openLedger(cfg.ledgerPath, cfg.groupWindow)
	if err != nil {
		return nil, err
	}
	h.led = l
	h.nc, h.js = s.nc, s.js
	cons, err := s.js.CreateOrUpdateConsumer(context.Background(), bus.StreamName, jetstream.ConsumerConfig{
		Durable: cfg.durable, FilterSubjects: hubFilterSubjects, AckPolicy: jetstream.AckExplicitPolicy,
		AckWait: cfg.ackWait, MaxAckPending: 100000, DeliverPolicy: jetstream.DeliverAllPolicy,
	})
	if err != nil {
		_ = l.Close()
		return nil, err
	}
	h.wg.Add(3)
	go func() { defer h.wg.Done(); h.ackLoop() }()
	go func() { defer h.wg.Done(); h.checkpointLoop() }()
	go func() { defer h.wg.Done(); h.startFetch(cons) }()
	return h, nil
}

// hubFilterSubjects are the mail subjects the durable hub consumer reads. State events and
// review drafts (agents.<ws>.<evt|review>.<...>) are never mail, so they are not delivered to
// the hub at all. A durable consumer created with the former single filter "agents.>" is
// updated in place by CreateOrUpdateConsumer without losing its position or unacked messages
// (TestHubFilterUpgrade); the replay and SSE readers keep their own "agents.>" ordered consumers.
var hubFilterSubjects = []string{"agents.inbox.>", "agents.bcast.>", "agents.direct.>"}

func (h *hub) loadCheckpoints() error {
	data, err := os.ReadFile(h.checkpointPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var m map[string]uint64
	if err := json.Unmarshal(data, &m); err != nil {
		return nil // stale/partial checkpoint: no replay; next tick overwrites
	}
	h.checkpoints, h.ackedCkpt = splitCheckpoints(m)
	h.hadCheckpoint = len(h.checkpoints) > 0
	return nil
}

// ackedDirectPrefix marks direct ack watermarks inside the single checkpoint file, apart
// from the per-agent delivery cursors.
const ackedDirectPrefix = "d:"

func splitCheckpoints(m map[string]uint64) (cursors, acked map[string]uint64) {
	cursors, acked = map[string]uint64{}, map[string]uint64{}
	for k, v := range m {
		if key, ok := strings.CutPrefix(k, ackedDirectPrefix); ok {
			acked[key] = v
		} else {
			cursors[k] = v
		}
	}
	return cursors, acked
}

func (h *hub) snapshotCheckpoints() map[string]uint64 {
	return h.snapshotMarks(&h.checkpoints, func(a *agent) uint64 { return a.lastDelivered })
}

// snapshotMarks folds each live agent's mark into the persisted per-agent map *store
// (marks only grow), drops zero entries and returns the merged map.
func (h *hub) snapshotMarks(store *map[string]uint64, mark func(*agent) uint64) map[string]uint64 {
	h.ckptMu.Lock()
	m := make(map[string]uint64, len(*store))
	for k, v := range *store {
		m[k] = v
	}
	h.ckptMu.Unlock()
	for _, a := range h.snapshotAgents() {
		a.mu.Lock()
		if v := mark(a); v > m[a.key] {
			m[a.key] = v
		}
		a.mu.Unlock()
	}
	for k, v := range m {
		if v == 0 {
			delete(m, k)
		}
	}
	h.ckptMu.Lock()
	*store = m
	h.ckptMu.Unlock()
	return m
}

func (h *hub) writeCheckpoint() {
	h.writeCheckpointMaybe(true)
}

// writeCheckpointMaybe writes the merged checkpoint; unless force is set it skips the disk
// write when the bytes equal the last write, so an idle hub does no checkpoint I/O.
func (h *hub) writeCheckpointMaybe(force bool) {
	cursors := h.snapshotCheckpoints()
	acked := h.snapshotMarks(&h.ackedCkpt, func(a *agent) uint64 { return a.ackedDirect })
	m := make(map[string]uint64, len(cursors)+len(acked))
	for k, v := range cursors {
		m[k] = v
	}
	for k, v := range acked {
		if v > 0 {
			m[ackedDirectPrefix+k] = v
		}
	}
	b, err := json.Marshal(m)
	if err != nil {
		return
	}
	h.ckptWriteMu.Lock()
	defer h.ckptWriteMu.Unlock()
	if !force && h.lastCkpt != nil && bytes.Equal(b, h.lastCkpt) {
		return
	}
	t0 := time.Now()
	tmp := h.checkpointPath + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err == nil {
		if os.Rename(tmp, h.checkpointPath) == nil {
			h.lastCkpt = b
		}
	}
	h.checkpointWrites.Add(1)
	h.checkpointNanos.Add(time.Since(t0).Nanoseconds())
	h.checkpointBytes.Store(int64(len(b)))
}

// markCkptDirty records that a checkpointed mark advanced and wakes the checkpoint loop; a
// mark that is already pending costs only the atomic swap.
func (h *hub) markCkptDirty() {
	if !h.ckptDirty.Swap(true) {
		poke(h.ckptNotify)
	}
}

// checkpointLoop writes the checkpoint at most once per checkpointInterval, and only after a
// mark advanced: a wakeup arms one coalescing timer, the dirty flag is cleared before the
// snapshot so an advance during the write marks it again. An idle hub does nothing.
func (h *hub) checkpointLoop() {
	var window idleTimer
	defer window.disarm()
	for {
		select {
		case <-h.stopCh:
			return
		case <-h.ckptNotify:
			h.ckptWakes.Add(1)
			window.arm(h.checkpointInterval)
		case <-window.C:
			h.ckptWakes.Add(1)
			window.fired()
			h.ckptDirty.Store(false)
			h.writeCheckpointMaybe(false)
		}
	}
}

func (h *hub) loadProcessed() {
	b, err := os.ReadFile(h.processedPath)
	if err != nil {
		return
	}
	if n, ok := parseProcessed(b); ok {
		h.processedSeq.Store(n)
		h.oldProcessed = n
	}
}

// parseProcessed reads the processed watermark file. A current record is
// "%020d %08x\n" (digits, CRC-32 of the digits) and is accepted only when the CRC matches,
// so a write torn by a crash reads as invalid (the watermark restarts at 0, as if the file
// were missing) instead of a number above what was written. A legacy record (plain digits,
// no CRC) is still accepted.
func parseProcessed(b []byte) (uint64, bool) {
	s := strings.TrimSpace(string(b))
	digits, sum, hasSum := strings.Cut(s, " ")
	if hasSum {
		want, err := strconv.ParseUint(sum, 16, 32)
		if err != nil || len(digits) != 20 || len(sum) != 8 || want != uint64(crc32.ChecksumIEEE([]byte(digits))) {
			return 0, false
		}
	}
	n, err := strconv.ParseUint(digits, 10, 64)
	return n, err == nil
}

// noteProcessed persists a cheap global processed-stream watermark (no fsync). It lets
// restart replay tell whether a queue message was never processed pre-crash (seq above
// the old watermark) or is an out-of-order redelivery of an older processed message.
// It stays synchronous (written before the batch returns) and rewrites one kept-open
// file in place with a fixed-width "%020d %08x\n" record: a uint64 has at most 20 digits, so
// each write covers the whole previous content (also a legacy unpadded value) and no
// temp file or rename is needed per batch. The CRC lets load reject a torn write.
func (h *hub) noteProcessed(seq uint64) {
	if seq == 0 || seq <= h.processedSeq.Load() {
		return
	}
	h.processedMu.Lock()
	defer h.processedMu.Unlock()
	if seq <= h.processedSeq.Load() {
		return
	}
	h.processedSeq.Store(seq)
	if h.processedF == nil {
		f, err := os.OpenFile(h.processedPath, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			bridgeLog().Warn("hub.processed_open_failed", errAttr(err))
			return
		}
		h.processedF = f
	}
	digits := fmt.Sprintf("%020d", seq)
	rec := fmt.Sprintf("%s %08x\n", digits, crc32.ChecksumIEEE([]byte(digits)))
	if _, err := h.processedF.WriteAt([]byte(rec), 0); err != nil {
		bridgeLog().Warn("hub.processed_write_failed", errAttr(err))
	}
}

// closeProcessed releases the processed watermark file.
func (h *hub) closeProcessed() {
	h.processedMu.Lock()
	f := h.processedF
	h.processedF = nil
	h.processedMu.Unlock()
	if f != nil {
		_ = f.Close()
	}
}

func (h *hub) minCheckpoint() uint64 {
	h.ckptMu.Lock()
	defer h.ckptMu.Unlock()
	min := uint64(0)
	for _, c := range h.checkpoints {
		if c > 0 && (min == 0 || c < min) {
			min = c
		}
	}
	return min
}

func (h *hub) initReplay() {
	h.replayDone.Store(false)
	min := h.minCheckpoint()
	if min == 0 {
		h.replayDone.Store(true)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := h.js.Stream(ctx, bus.StreamName)
	if err != nil {
		h.replayDone.Store(true)
		return
	}
	info, err := st.Info(ctx)
	if err != nil || info.State.LastSeq < min {
		h.replayDone.Store(true)
		return
	}
	if min < info.State.FirstSeq {
		min = info.State.FirstSeq
	}
	h.replayStart = min
	h.replayTarget = info.State.LastSeq
	if min > 0 {
		h.replayFrontier.Store(min - 1)
	}
	h.replayActive.Store(true)
}

func (h *hub) openReplayConsumer(ctx context.Context) (jetstream.Consumer, func(), error) {
	st, err := h.js.Stream(ctx, bus.StreamName)
	if err != nil {
		return nil, nil, err
	}
	cons, err := st.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{
		FilterSubjects:    []string{"agents.>"},
		DeliverPolicy:     jetstream.DeliverByStartSequencePolicy,
		OptStartSeq:       h.replayStart,
		InactiveThreshold: h.srv.sseInactiveTTL(),
	})
	if err != nil {
		return nil, nil, err
	}
	doneOrdered := func() {}
	if h.srv != nil {
		doneOrdered = h.srv.metrics.trackOrdered()
	}
	return cons, func() {
		deleteOrderedConsumer(st, cons)
		doneOrdered()
	}, nil
}

func (h *hub) flushReplayBatch(batch []jetstream.Msg) {
	if len(batch) == 0 {
		return
	}
	// The replay consumer is ordered (no acks): whether a message is settled is decided
	// per message in processBatch, and anything unsettled is redelivered by the durable
	// consumer and handled there.
	h.processBatch(batch, true)
	if md, _ := batch[len(batch)-1].Metadata(); md != nil {
		h.replayFrontier.Store(md.Sequence.Stream)
		h.replayLastSeq.Store(md.Sequence.Stream)
	}
}

func (h *hub) drainReplay(iter jetstream.MessagesContext, target uint64) {
	batch := make([]jetstream.Msg, 0, 200)
	flush := func() {
		h.flushReplayBatch(batch)
		batch = batch[:0]
	}
	for {
		select {
		case <-h.stopCh:
			return
		default:
		}
		msg, err := iter.Next(jetstream.NextMaxWait(2 * time.Second))
		if err != nil {
			break
		}
		md, err := msg.Metadata()
		if err != nil {
			h.ackMsg(msg)
			continue
		}
		batch = append(batch, msg)
		if md.Sequence.Stream >= target {
			flush()
			return
		}
		if len(batch) >= 200 {
			flush()
		}
	}
	flush()
}

// replayLoop re-delivers direct and broadcast messages from the lazy checkpoints in
// stream sequence order. Queue ownership/acks stay on the fsynced ledger and are
// redelivered by the normal consumer; this loop advances replayFrontier as it scans so
// queue redeliveries are gated behind any lower-seq replay item for that range.
func (h *hub) replayLoop() {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	defer func() {
		h.replayDone.Store(true)
		h.replayActive.Store(false)
	}()
	cons, cleanup, err := h.openReplayConsumer(ctx)
	if err != nil {
		return
	}
	defer cleanup()
	iter, err := cons.Messages()
	if err != nil {
		return
	}
	defer iter.Stop()
	h.drainReplay(iter, h.replayTarget)
}

// teamCap is the single team admission limit for hub joins and gen0 heartbeat bootstraps.
func (s *Server) teamCap() int {
	if s.hub != nil {
		return s.hub.teamCap
	}
	return defaultHubTeamCap
}

// allowBroadcast is the single per-team broadcast publish rate limiter (10/s, burst 10).
func (h *hub) allowBroadcast(team string) bool {
	h.bcastMu.Lock()
	defer h.bcastMu.Unlock()
	now := time.Now()
	rate := h.broadcastRate
	if rate <= 0 {
		rate = defaultHubBroadcastRate
	}
	b := h.bcastBuckets[team]
	if b == nil {
		b = &rateBucket{tokens: rate, last: now}
		h.bcastBuckets[team] = b
	}
	b.tokens += now.Sub(b.last).Seconds() * rate
	if b.tokens > rate {
		b.tokens = rate
	}
	b.last = now
	if b.tokens < 1 {
		h.bcastRejected.Add(1)
		return false
	}
	b.tokens--
	h.bcastAllowed.Add(1)
	return true
}

type broadcastRateError struct {
	team string
	rate float64
}

func (e *broadcastRateError) Error() string {
	return fmt.Sprintf("broadcast rate limit: max %g/s per team", e.rate)
}

type broadcastPreauthKey struct{}

func broadcastPreauthorized(ctx context.Context) bool {
	v, _ := ctx.Value(broadcastPreauthKey{}).(bool)
	return v
}
