package main

import (
	"context"
	"encoding/json"
	"strconv"
	"sync"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	maxHopIndexEntries = bus.MaxMsgs
	hopWarmTimeout     = 30 * time.Second
)

type hopMeta struct {
	hop     int
	maxHops int
	team    string
	toTeam  string
	ws      string
}

// hopIndex tracks recent envelope (hop, max_hops) metadata by event ID so the
// bridge can authoritatively derive relay hops when parent_id is present.
type hopIndex struct {
	mu           sync.RWMutex
	byID         map[string]uint32
	slots        []hopSlot
	next         int
	cap          int
	intern       map[string]uint32
	internStrs   []string
	internCounts []uint32
	internFree   []uint32
}

// hopSlot is deliberately compact: with the 1M-entry retention window, a
// map[string]hopMeta value would dominate bridge RSS. Metadata strings are interned
// and referenced by uint32 ids while the ID itself remains the lookup key.
type hopSlot struct {
	id      string
	hop     int32
	maxHops int32
	team    uint32
	toTeam  uint32
	ws      uint32
}

func (h *hopIndex) ensureInitLocked() {
	if h.cap <= 0 {
		h.cap = maxHopIndexEntries
	}
	if h.byID == nil {
		h.byID = make(map[string]uint32)
	}
	if h.intern == nil {
		h.intern = make(map[string]uint32)
	}
}

func (h *hopIndex) reserve(n int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ensureInitLocked()
	if n > h.cap {
		n = h.cap
	}
	if n <= 0 {
		return
	}
	if cap(h.slots) < n {
		slots := make([]hopSlot, len(h.slots), n)
		copy(slots, h.slots)
		h.slots = slots
	}
	if len(h.byID) == 0 && len(h.slots) == 0 {
		h.byID = make(map[string]uint32, n)
	}
}

func (h *hopIndex) stats() (entries, capacity int) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	capacity = h.cap
	if capacity <= 0 {
		capacity = maxHopIndexEntries
	}
	return len(h.byID), capacity
}

func (h *hopIndex) internLocked(s string) uint32 {
	if idx, ok := h.intern[s]; ok {
		h.internCounts[idx]++
		return idx
	}
	var idx uint32
	if n := len(h.internFree); n > 0 {
		idx = h.internFree[n-1]
		h.internFree = h.internFree[:n-1]
		h.internStrs[idx] = s
		h.internCounts[idx] = 1
	} else {
		idx = slotIndex(len(h.internStrs))
		h.internStrs = append(h.internStrs, s)
		h.internCounts = append(h.internCounts, 1)
	}
	h.intern[s] = idx
	return idx
}

func (h *hopIndex) releaseInternLocked(idx uint32) {
	if int(idx) >= len(h.internCounts) || h.internCounts[idx] == 0 {
		return
	}
	h.internCounts[idx]--
	if h.internCounts[idx] == 0 {
		delete(h.intern, h.internStrs[idx])
		h.internStrs[idx] = ""
		h.internFree = append(h.internFree, idx)
	}
}

func (h *hopIndex) evictSlotLocked(idx int) {
	old := h.slots[idx]
	if old.id == "" {
		return
	}
	delete(h.byID, old.id)
	h.releaseInternLocked(old.team)
	h.releaseInternLocked(old.toTeam)
	h.releaseInternLocked(old.ws)
}

func (h *hopIndex) record(id string, meta hopMeta) {
	if id == "" {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ensureInitLocked()
	if _, exists := h.byID[id]; exists {
		return
	}
	var idx int
	if len(h.slots) < h.cap {
		idx = len(h.slots)
		h.slots = append(h.slots, hopSlot{})
	} else {
		// Evict before interning so freed indices are immediately reusable by the incoming slot.
		idx = h.next
		h.evictSlotLocked(idx)
		h.next = (idx + 1) % h.cap
	}
	h.slots[idx] = hopSlot{
		id: id, hop: hopField(meta.hop), maxHops: hopField(meta.maxHops),
		team: h.internLocked(meta.team), toTeam: h.internLocked(meta.toTeam), ws: h.internLocked(meta.ws),
	}
	h.byID[id] = slotIndex(idx)
}

func isRelayableEnvelope(env *bus.Envelope) bool {
	return env != nil && env.Kind != bus.KindEvent
}

// hopLimitError rejects a relayable envelope that has exhausted its hop budget.
// It is a permanent client error, never a transient one: retrying the same
// envelope can never succeed, so callers must map it to a 4xx and must not
// queue an outbox retry for it. The message is built once at construction
// because the envelope is rejected on a hot publish path.
type hopLimitError struct {
	envID   string
	hop     int
	maxHops int
	msg     string
}

func newHopLimitError(envID string, hop, maxHops int) *hopLimitError {
	return &hopLimitError{
		envID: envID, hop: hop, maxHops: maxHops,
		msg: "hop limit exceeded for " + envID + " (hop " + strconv.Itoa(hop) + " >= max_hops " + strconv.Itoa(maxHops) + ")",
	}
}

func (e *hopLimitError) Error() string { return e.msg }

// enforceHopBudget rejects a relayable envelope whose hop count has already
// reached its effective budget. It MUST run after applyParentHop (which may
// raise hop or clamp max_hops) and before persistence, so a forged or
// inherited over-budget envelope is never stored or published. kind=event is
// exempt: hop_limit_exceeded audit events must still publish.
func enforceHopBudget(env *bus.Envelope) error {
	if !isRelayableEnvelope(env) {
		return nil
	}
	maxHops := bus.EffectiveMaxHops(env)
	if env.Hop < maxHops {
		return nil
	}
	return newHopLimitError(env.ID, env.Hop, maxHops)
}

func (h *hopIndex) recordEnvelope(env *bus.Envelope) {
	if !isRelayableEnvelope(env) || env.ID == "" {
		return
	}
	h.record(env.ID, hopMeta{hop: env.Hop, maxHops: env.MaxHops, team: env.Team, toTeam: env.ToTeam, ws: env.WS})
}

func (h *hopIndex) lookup(id string) (hopMeta, bool) {
	if id == "" {
		return hopMeta{}, false
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	idx, ok := h.byID[id]
	if !ok || int(idx) >= len(h.slots) {
		return hopMeta{}, false
	}
	slot := h.slots[idx]
	return hopMeta{
		hop:     int(slot.hop),
		maxHops: int(slot.maxHops),
		team:    h.internStrs[slot.team],
		toTeam:  h.internStrs[slot.toTeam],
		ws:      h.internStrs[slot.ws],
	}, true
}

// applyParentHop enforces monotonic hop propagation and clamps max_hops when
// env.ParentID resolves to a known relayable parent envelope.
func (h *hopIndex) applyParentHop(env *bus.Envelope) {
	if !isRelayableEnvelope(env) || env.ParentID == "" {
		return
	}
	parent, ok := h.lookup(env.ParentID)
	if !ok {
		return
	}
	if !parentVisibleTo(parent, env) {
		return
	}
	bus.ApplyParentHopBudget(env, parent.hop, parent.maxHops)
}

// parentVisibleTo reports whether env may inherit hop state from parent: the
// parent must involve env's team, or be a legacy team-less envelope in the same
// workspace. This stops a caller from probing foreign parent IDs via hop changes.
func parentVisibleTo(parent hopMeta, env *bus.Envelope) bool {
	if env.Team != "" && (parent.team == env.Team || parent.toTeam == env.Team) {
		return true
	}
	return parent.team == "" && parent.toTeam == "" && parent.ws != "" && parent.ws == env.WS
}

// publishPreparedEnvelope publishes an envelope whose defaults and parent hop budget
// have already been applied, recording relayable parents on non-duplicate ack.
func (s *Server) publishPreparedEnvelope(
	ctx context.Context,
	env *bus.Envelope,
	pubFn func(context.Context, jetstream.JetStream, *bus.Envelope) (string, *jetstream.PubAck, error),
) (string, *jetstream.PubAck, error) {
	if pubFn == nil {
		pubFn = bus.PublishEnvelope
	}
	// Single broadcast publish funnel: /api/events, review decisions, outbox retries and
	// every other AGENTS_STREAM publisher pass through here. Reject before publishing.
	if env.Delivery == bus.DeliveryBroadcast && (env.Kind != bus.KindArtifact || env.State != bus.StatePendingReview) && s.hub != nil && !broadcastPreauthorized(ctx) {
		if !s.hub.allowBroadcast(env.ToTeam) {
			return "", nil, &broadcastRateError{team: env.ToTeam, rate: s.hub.broadcastRate}
		}
	}
	subj, ack, err := pubFn(ctx, s.js, env)
	if err != nil {
		return "", nil, err
	}
	if ack != nil && ack.Duplicate {
		if err := s.checkDuplicateOwner(ctx, env, ack.Sequence); err != nil {
			return "", nil, err
		}
	} else {
		s.hops.recordEnvelope(env)
	}
	s.seedDelivery(env, ack)
	return subj, ack, nil
}

// publishStreamEnvelope is the single authoritative AGENTS_STREAM publish path
// ensuring every message (regular, review decision, or outbox heal) passes
// through hop enforcement and records relayable parents immediately.
func (s *Server) publishStreamEnvelope(
	ctx context.Context,
	env *bus.Envelope,
	pubFn func(context.Context, jetstream.JetStream, *bus.Envelope) (string, *jetstream.PubAck, error),
) (string, *jetstream.PubAck, error) {
	s.hops.applyParentHop(env)
	if err := enforceHopBudget(env); err != nil {
		return "", nil, err
	}
	return s.publishPreparedEnvelope(ctx, env, pubFn)
}

func hopWarmWindow(st jetstream.StreamState) (startSeq, count uint64) {
	if st.Msgs == 0 || st.LastSeq == 0 {
		return 0, 0
	}
	if st.LastSeq >= maxHopIndexEntries {
		startSeq = st.LastSeq - maxHopIndexEntries + 1
	} else {
		startSeq = st.FirstSeq
	}
	startSeq = max(startSeq, st.FirstSeq)
	return startSeq, st.LastSeq - startSeq + 1
}

func (s *Server) warmHopIndex(ctx context.Context) {
	if s.stream == nil {
		return
	}
	warmCtx, cancel := context.WithTimeout(ctx, hopWarmTimeout)
	defer cancel()
	info, err := s.stream.Info(warmCtx)
	if err != nil {
		bridgeLog().Warn("hop_index.warm_skipped", "stage", "stream_info", errAttr(err))
		return
	}
	startSeq, expected := hopWarmWindow(info.State)
	if expected == 0 {
		return
	}
	s.hops.reserve(intFromU64Saturated(expected))
	defer s.metrics.trackOrdered()()
	cons, err := s.stream.OrderedConsumer(warmCtx, jetstream.OrderedConsumerConfig{
		FilterSubjects: []string{bus.StreamSubject},
		DeliverPolicy:  jetstream.DeliverByStartSequencePolicy,
		OptStartSeq:    startSeq,

		InactiveThreshold: s.sseInactiveTTL(),
	})
	if err != nil {
		bridgeLog().Warn("hop_index.warm_skipped", "stage", "consumer", errAttr(err))
		return
	}
	defer deleteOrderedConsumer(s.stream, cons)
	msgs, err := cons.Messages()
	if err != nil {
		bridgeLog().Warn("hop_index.warm_skipped", "stage", "messages", errAttr(err))
		return
	}
	stopOnDone := context.AfterFunc(warmCtx, msgs.Stop)
	defer func() {
		stopOnDone()
		msgs.Stop()
	}()
	var loaded uint64
	targetSeq := info.State.LastSeq
	for loaded < expected {
		msg, err := msgs.Next()
		if err != nil {
			break
		}
		s.recordWarmMsg(msg.Data())
		loaded++
		if md, err := msg.Metadata(); err == nil && md.Sequence.Stream >= targetSeq {
			break
		}
	}
}

// recordWarmMsg indexes one stored envelope for the hop index; events and malformed data are skipped.
func (s *Server) recordWarmMsg(data []byte) {
	var meta struct {
		ID      string `json:"id"`
		Kind    string `json:"kind"`
		Hop     int    `json:"hop"`
		MaxHops int    `json:"max_hops"`
		Team    string `json:"team"`
		ToTeam  string `json:"to_team"`
		WS      string `json:"ws"`
	}
	if json.Unmarshal(data, &meta) == nil && meta.ID != "" && meta.Kind != bus.KindEvent {
		s.hops.record(meta.ID, hopMeta{hop: meta.Hop, maxHops: meta.MaxHops, team: meta.Team, toTeam: meta.ToTeam, ws: meta.WS})
	}
}
