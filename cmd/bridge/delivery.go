package main

import (
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	deliveryIndexCap = 16384
	deliveryIndexTTL = 24 * time.Hour
)

// deliveryRec is what the bridge remembers about one delivery: ids and addressing only, never
// the payload or summary. The publish path seeds it (so a receipt exists the moment the
// publish is acknowledged, whether or not an agent is online) and the hub refreshes it as it
// routes the message.
type deliveryRec struct {
	id, key                string // key: direct target "team.ws.agent"
	seq                    uint64
	kind                   byte // d, q, b
	team, ws, toTeam, toWS string
	acked                  bool   // a queue ack was seen after indexing
	owner                  string // last queue owner (agent key), kept after release and ack
	at                     time.Time
}

// deliveryIndex is a bounded in-memory FIFO of recent deliveries, keyed by event id. It is
// filled at publish and as the hub routes mail, never at startup, and never read from NATS
// or the ledger.
type deliveryIndex struct {
	mu   sync.Mutex
	m    map[string]*deliveryRec
	ring []*deliveryRec
	next int
	cap  int
	ttl  time.Duration
	now  func() time.Time

	evicted [2]atomic.Uint64 // by evictCapacity, evictTTL
}

const (
	evictCapacity = iota
	evictTTL
)

// size is the number of records held, expired ones included until a lookup drops them.
func (x *deliveryIndex) size() int {
	if x == nil {
		return 0
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	return len(x.m)
}

func (x *deliveryIndex) evictions(reason int) uint64 {
	if x == nil {
		return 0
	}
	return x.evicted[reason].Load()
}

func newDeliveryIndex(capacity int, ttl time.Duration) *deliveryIndex {
	return &deliveryIndex{m: map[string]*deliveryRec{}, cap: capacity, ttl: ttl, now: time.Now}
}

func (x *deliveryIndex) add(r *deliveryRec) {
	if x == nil {
		return // a hub built without an index (tests) records nothing
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if old := x.m[r.id]; old != nil {
		r.acked, r.at = old.acked, old.at
		if r.owner == "" {
			r.owner = old.owner
		}
		*old = *r // a redelivery refreshes the record in place; its ring slot is kept
		return
	}
	r.at = x.now()
	if len(x.ring) < x.cap {
		x.ring = append(x.ring, r)
	} else {
		if ev := x.ring[x.next]; x.m[ev.id] == ev {
			delete(x.m, ev.id)
			x.evicted[evictCapacity].Add(1)
		}
		x.ring[x.next] = r
		x.next = (x.next + 1) % x.cap
	}
	x.m[r.id] = r
}

// seed records a delivery only when none is known yet, so a publish that completes after the
// hub already routed (and possibly acked) the message never resets what the hub learned.
func (x *deliveryIndex) seed(r *deliveryRec) {
	if x == nil {
		return
	}
	x.mu.Lock()
	_, known := x.m[r.id]
	x.mu.Unlock()
	if !known {
		x.add(r)
	}
}

// setOwner remembers the latest queue owner of id.
func (x *deliveryIndex) setOwner(id, owner string) {
	if x == nil {
		return
	}
	x.mu.Lock()
	if r := x.m[id]; r != nil {
		r.owner = owner
	}
	x.mu.Unlock()
}

func (x *deliveryIndex) lookup(id string) (deliveryRec, bool) {
	if x == nil {
		return deliveryRec{}, false
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	r := x.m[id]
	if r == nil {
		return deliveryRec{}, false
	}
	if x.now().Sub(r.at) > x.ttl {
		delete(x.m, id)
		x.evicted[evictTTL].Add(1)
		return deliveryRec{}, false
	}
	return *r, true
}

func (x *deliveryIndex) markAcked(id string) {
	if x == nil {
		return
	}
	x.mu.Lock()
	if r := x.m[id]; r != nil {
		r.acked = true
	}
	x.mu.Unlock()
}

// deliveryRecOf builds the index record for a published envelope. Heartbeats and review
// drafts are not deliveries.
func deliveryRecOf(e *bus.Envelope, seq uint64) (*deliveryRec, bool) {
	if e.ID == "" || e.Kind == bus.KindEvent || e.State == bus.StatePendingReview {
		return nil, false
	}
	r := &deliveryRec{id: e.ID, seq: seq, team: e.Team, ws: e.WS, toTeam: e.ToTeam, toWS: e.ToWS}
	switch e.Delivery {
	case bus.DeliveryQueue:
		r.kind = 'q'
	case bus.DeliveryDirect:
		r.kind, r.key = 'd', e.ToTeam+"."+e.ToWS+"."+e.To
	case bus.DeliveryBroadcast:
		r.kind = 'b'
	default:
		return nil, false
	}
	return r, true
}

// seedDelivery records a just-published message before the publish call returns, so a
// receipt can be read at once even with no agent online and before the hub has seen it.
func (s *Server) seedDelivery(env *bus.Envelope, ack *jetstream.PubAck) {
	if s.hub == nil || ack == nil {
		return
	}
	if r, ok := deliveryRecOf(env, ack.Sequence); ok {
		s.hub.delivery.seed(r)
	}
}

// indexRouted refreshes the record of a message the hub is routing from its subject: bcast,
// direct and inbox carry deliveries.
func (h *hub) indexRouted(m deliveryMsg, p []string, seq uint64) {
	var env bus.Envelope
	if json.Unmarshal(m.Data(), &env) != nil {
		return
	}
	r, ok := deliveryRecOf(&env, seq)
	if !ok {
		return
	}
	switch p[1] {
	case "bcast":
		r.kind = 'b'
	case "inbox":
		r.kind = 'q'
	case "direct":
		if len(p) < 5 {
			return
		}
		r.kind, r.key = 'd', p[2]+"."+p[3]+"."+p[4]
	default:
		return
	}
	h.delivery.add(r)
}

// deliveryMsg is the part of a JetStream message the index reads.
type deliveryMsg interface{ Data() []byte }

// deliverySnapshot answers one lookup from live hub state. teamOK and wsOK say whether the
// caller's scope covers an agent's team and workspace (used to redact a queue owner).
func (h *hub) deliverySnapshot(r deliveryRec, covers func(team, ws string) bool) api.DeliveryResponse {
	out := api.DeliveryResponse{ID: r.id, Seq: r.seq, ObservedAt: time.Now().UTC().Format(time.RFC3339), AckModel: "hub_ack", Basis: "published"}
	switch r.kind {
	case 'q':
		out.Delivery = "queue"
		h.queueDelivery(&out, r, covers)
	case 'd':
		out.Delivery = "direct"
		h.directDelivery(&out, r)
	default:
		out.Delivery, out.AckModel, out.Status = "broadcast", "none", "no_ack"
	}
	return out
}

func splitAgentKey(key string) (api.DeliveryOwner, bool) {
	p := strings.Split(key, ".")
	if len(p) != 3 {
		return api.DeliveryOwner{}, false
	}
	return api.DeliveryOwner{Team: p[0], WS: p[1], Agent: p[2]}, true
}

func (h *hub) queueDelivery(out *api.DeliveryResponse, r deliveryRec, covers func(team, ws string) bool) {
	h.om.Lock()
	rec := h.owns[r.id]
	var cp ownRec
	if rec != nil {
		cp = *rec
	}
	acked := r.acked || h.wasAckedLocked(r.id)
	h.om.Unlock()
	ownerKey := r.owner // the last owner, still known after release and ack
	if rec != nil {
		ownerKey = cp.Owner
	}
	switch {
	case rec == nil && acked, rec != nil && cp.State == "acked":
		out.Status, out.Basis = "acked", "ledger"
	case rec == nil:
		out.Status = "unowned"
	case cp.State == "owned" || cp.State == "reassigned":
		out.Status, out.Basis = "owned", "ledger"
	case cp.State == "released":
		out.Status, out.Basis = "released", "ledger"
	default:
		out.Status = "unknown"
	}
	if ownerKey == "" || out.Status == "unowned" {
		return
	}
	owner, ok := splitAgentKey(ownerKey)
	if !ok {
		out.Status = "unknown"
		return
	}
	if !covers(owner.Team, owner.WS) {
		out.Redacted = true
		return
	}
	out.Owner = &owner
	if out.Status == "owned" {
		out.Live = h.pendingLive(ownerKey, r.id)
	}
}

// pendingLive reports the attempt count while id is in the agent's pending set.
func (h *hub) pendingLive(key, id string) *api.DeliveryLive {
	a := h.get(key)
	if a == nil {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if it := a.pending[id]; it != nil && a.connected {
		return &api.DeliveryLive{InFlight: true, Attempts: it.deliveries}
	}
	return nil
}

func (h *hub) directDelivery(out *api.DeliveryResponse, r deliveryRec) {
	target, ok := splitAgentKey(r.key)
	if !ok {
		out.Status = "unknown"
		return
	}
	out.Target = &target
	out.Status = "unacked"
	if a := h.get(r.key); a != nil {
		a.mu.Lock()
		if a.ackedDirect >= r.seq {
			out.Status, out.Basis = "acked", "live"
		}
		a.mu.Unlock()
	}
	if out.Status != "acked" {
		h.ckptMu.Lock()
		if h.ackedCkpt[r.key] >= r.seq {
			out.Status, out.Basis = "acked", "checkpoint"
		}
		h.ckptMu.Unlock()
	}
	if out.Status == "unacked" {
		out.Live = h.pendingLive(r.key, r.id)
		if out.Live != nil {
			out.Basis = "live"
		}
	}
}
