package main

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
)

// Presence is a lease, not a stream of independent liveness facts: a join opens a
// generation, leave invalidates it, and heartbeats only renew the generation they were
// issued under. Without this, a heartbeat delayed past a leave resurrects a departed
// agent, and a heartbeat from an old generation cannot be told apart from one belonging
// to a legitimate re-join (a plain TTL tombstone cannot make that distinction).
type leaseStatus int

const (
	// leaseAbsent means no join was ever observed, e.g. right after a bridge restart.
	// A heartbeat cannot bootstrap a lease from this state: liveness must be re-asserted
	// with an explicit join, otherwise a heartbeat delayed across a bridge restart would
	// resurrect an agent that had already left.
	leaseAbsent leaseStatus = iota
	leaseActive
	leaseLeft
)

type presenceLeaseEntry struct {
	status leaseStatus
	// team/ws/agent identify the lease; team is also what the team cap counts from
	// this one registry (no second membership map).
	team  string
	ws    string
	agent string
	// hubAgent marks leases opened by an authenticated agent hub connection. Board and
	// review clients (operators) never count toward the team cap.
	hubAgent bool
	// gen is the join sequence that opened the current lease.
	gen uint64
	// appliedSeq is the highest lifecycle (join/leave) sequence applied so far. It makes
	// lifecycle application monotonic: a replayed or out-of-order older event is inert,
	// so a retried old leave cannot kill a newer join and a retried join cannot regress
	// the generation.
	appliedSeq uint64
	state      string
	summary    string
	seen       time.Time
}

// hubGenBase marks the generation space of hub-held leases. Event joins take their
// generation from a stream sequence, which never reaches 1<<63, so the two spaces cannot
// collide and a stream-valued generation can never renew a hub lease.
const hubGenBase uint64 = 1 << 63

// tombstoneTTL bounds how long a left lease (and, after it, the applied-sequence floor of
// a dropped lease) is remembered. Two lease lifetimes outlast any heartbeat or lifecycle
// retry in flight, and keep the registry from growing with every agent that ever left.
const tombstoneTTL = 2 * bus.PresenceMaxAge

// seqFloor remembers the highest lifecycle sequence applied to a dropped lease so a
// replayed older join cannot revive it once its tombstone is gone.
type seqFloor struct {
	seq uint64
	at  time.Time
}

// renewResult says why a heartbeat was or was not applied.
type renewResult int

const (
	renewOK renewResult = iota
	// renewStale: no active lease matches the heartbeat's generation.
	renewStale
	// renewReleased: the agent explicitly left; only a join revives it.
	renewReleased
	// renewTeamFull: a generation-less heartbeat would open a lease past the team cap.
	renewTeamFull
)

// presenceLeaseRegistry tracks the current generation per (ws, agent).
// It is intentionally in-memory: a bridge restart forgets every lease, and agents
// re-assert liveness with a join (which every integration sends on connect).
type presenceLeaseRegistry struct {
	mu         sync.Mutex
	entries    map[string]presenceLeaseEntry
	floors     map[string]seqFloor
	genCounter uint64
	now        func() time.Time
	maxTeam    map[string]int
	maxTotal   int
}

func newPresenceLeaseRegistry(now func() time.Time) *presenceLeaseRegistry {
	if now == nil {
		now = time.Now
	}
	return &presenceLeaseRegistry{
		entries: make(map[string]presenceLeaseEntry),
		floors:  make(map[string]seqFloor),
		now:     now,
		maxTeam: make(map[string]int),
	}
}

// nextGenLocked issues a hub lease generation inside the hub space, so gen 0 (no
// generation) and every stream-sequence generation never match a hub-held lease.
func (l *presenceLeaseRegistry) nextGenLocked() uint64 {
	l.genCounter++
	return hubGenBase | l.genCounter
}

// dropLocked removes an entry but keeps its applied-sequence floor for tombstoneTTL.
func (l *presenceLeaseRegistry) dropLocked(k string, e presenceLeaseEntry, now time.Time) {
	delete(l.entries, k)
	if e.appliedSeq != 0 {
		l.floors[k] = seqFloor{seq: e.appliedSeq, at: now}
	}
}

// purgeLocked drops tombstones and floors older than tombstoneTTL. Stale active leases
// are dropped by snapshot, which owns their expiry.
func (l *presenceLeaseRegistry) purgeLocked(now time.Time) {
	for k, e := range l.entries {
		if e.status == leaseLeft && now.Sub(e.seen) > tombstoneTTL {
			l.dropLocked(k, e, now)
		}
	}
	for k, f := range l.floors {
		if now.Sub(f.at) > tombstoneTTL {
			delete(l.floors, k)
		}
	}
}

// loadLocked returns the entry for k. When there is none, the zero entry carries the
// remembered sequence floor so lifecycle ordering survives a dropped tombstone.
func (l *presenceLeaseRegistry) loadLocked(k string) (presenceLeaseEntry, bool) {
	if e, ok := l.entries[k]; ok {
		return e, true
	}
	return presenceLeaseEntry{appliedSeq: l.floors[k].seq}, false
}

// hubLeaseKey is team-scoped: the same ws+agent name in two teams is two hub agents.
func hubLeaseKey(team, ws, agent string) string { return team + "\x00" + ws + "\x00" + agent }

// teamFullMessage is the client-visible text for a refused team admission.
func teamFullMessage(cap int) string { return fmt.Sprintf("team full: max %d agents", cap) }

// supersedes records seq as applied and reports whether it is newer than the last
// applied sequence. seq 0 (an unsequenced event) is always accepted and records nothing.
func (e *presenceLeaseEntry) supersedes(seq uint64) bool {
	if seq == 0 {
		return true
	}
	if e.appliedSeq != 0 && seq <= e.appliedSeq {
		return false // stale or replayed lifecycle/state event
	}
	e.appliedSeq = seq
	return true
}

// present stores non-empty presentation fields; empty values keep the previous ones.
func (e *presenceLeaseEntry) present(state, summary string) {
	if state != "" {
		e.state = state
	}
	if summary != "" {
		e.summary = summary
	}
}

// ApplyLifecycleTeamState records a join or leave at stream sequence seq, stores the
// latest presentation state/summary used by GET /api/presence, and reports whether it
// was applied. Applying is monotonic: an event whose sequence is not newer than the last
// applied one is ignored, which makes retries and out-of-order replays harmless while a
// genuine new event still wins.
//
// The caller MUST gate side effects (such as purging the presence stream) on the returned
// bool, otherwise a replayed old leave would still wipe the current presence even though
// the lease itself correctly ignored it.
func (l *presenceLeaseRegistry) ApplyLifecycleTeamState(team, ws, agent string, seq uint64, join bool, state, summary string) bool {
	applied, _ := l.ApplyLifecycleTeamStateCapped(team, ws, agent, seq, join, state, summary, 0)
	return applied
}

// ApplyLifecycleTeamStateCapped is ApplyLifecycleTeamState with the team cap applied to
// a join that would open a new lease (a join by an already active identity is always
// allowed). maxTeam <= 0 disables the cap. teamFull reports a refusal.
func (l *presenceLeaseRegistry) ApplyLifecycleTeamStateCapped(team, ws, agent string, seq uint64, join bool, state, summary string, maxTeam int) (applied, teamFull bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.purgeLocked(now)
	k := hubLeaseKey(team, ws, agent)
	e, found := l.loadLocked(k)
	if !e.supersedes(seq) {
		return false, false
	}
	wasActive := found && activeLocked(e, now)
	if join && !wasActive && l.bootstrapTeamFullLocked(team, now, maxTeam) {
		return false, true
	}
	e.team, e.ws, e.agent = team, ws, agent
	if join {
		// An active hub lease keeps its generation and owner; the join only refreshes state.
		if !wasActive || !e.hubAgent {
			e.gen = seq
			e.hubAgent = false // not hub-held until the agent hub-joins
		}
		e.status = leaseActive
	} else {
		e.status = leaseLeft
	}
	e.present(state, summary)
	e.seen = l.now()
	l.entries[k] = e
	if join {
		l.noteMaxLocked(team, e.seen)
	}
	return true, false
}

// UpdateState updates an existing live lease from a state event. It refreshes the
// server-seen timestamp, but never creates or revives a lease.
func (l *presenceLeaseRegistry) UpdateState(team, ws, agent string, seq uint64, state, summary string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	k := hubLeaseKey(team, ws, agent)
	e, ok := l.entries[k]
	now := l.now()
	if !ok || !activeLocked(e, now) || !e.supersedes(seq) {
		return false
	}
	e.present(state, summary)
	e.seen = now
	l.entries[k] = e
	return true
}

// RenewTeamState renews a live lease and stores the heartbeat's state/summary.
func (l *presenceLeaseRegistry) RenewTeamState(team, ws, agent string, gen uint64, state, summary string) bool {
	return l.RenewLease(team, ws, agent, gen, state, summary, 0) == renewOK
}

// RenewTeamStateCapped is RenewTeamState with the team cap applied atomically to a
// generation-less (legacy/CLI) bootstrap of a new or expired lease. Existing matching
// gen0 renewals are allowed. teamFull is true only when the bootstrap was refused for
// exceeding maxTeam; maxTeam <= 0 disables the cap.
func (l *presenceLeaseRegistry) RenewTeamStateCapped(team, ws, agent string, gen uint64, state, summary string, maxTeam int) (ok, teamFull bool) {
	res := l.RenewLease(team, ws, agent, gen, state, summary, maxTeam)
	return res == renewOK, res == renewTeamFull
}

// RenewLease is RenewTeamStateCapped reporting why a heartbeat was refused.
func (l *presenceLeaseRegistry) RenewLease(team, ws, agent string, gen uint64, state, summary string, maxTeam int) renewResult {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.renewLocked(team, ws, agent, gen, state, summary, maxTeam)
}

// renewLocked decides whether a heartbeat carrying gen may refresh presence.
//
// Bootstrap is deliberately narrow. A heartbeat may open a lease ONLY for a legacy client
// that carries no generation (gen==0, e.g. the standalone `nervebus heartbeat` CLI) on an
// agent the bridge has never seen (or whose lease stopped renewing long ago). A heartbeat
// carrying a NON-ZERO generation must have been issued under a join the bridge knows
// about, so after a restart an agent that had already left cannot resurrect itself by
// replaying an old generated heartbeat: it must rejoin. It may never revive a lease that
// was explicitly left, and it may never renew a lease opened by a different generation.
func (l *presenceLeaseRegistry) renewLocked(team, ws, agent string, gen uint64, state, summary string, maxTeam int) renewResult {
	now := l.now()
	l.purgeLocked(now)
	k := hubLeaseKey(team, ws, agent)
	e, found := l.loadLocked(k)
	// A left agent is only revived by an explicit join, never by a heartbeat.
	if found && e.status == leaseLeft {
		return renewReleased
	}
	if !found || now.Sub(e.seen) > bus.PresenceMaxAge {
		if gen != 0 {
			return renewStale
		}
		if l.bootstrapTeamFullLocked(team, now, maxTeam) {
			return renewTeamFull
		}
		if state == "" {
			state = bus.StateIdle // a keepalive that opens a lease still exposes a valid state
		}
		l.entries[k] = presenceLeaseEntry{status: leaseActive, team: team, ws: ws, agent: agent, state: state, summary: summary, seen: now, appliedSeq: e.appliedSeq}
		l.noteMaxLocked(team, now)
		return renewOK
	}
	// Active lease: the generation must match exactly. A gen=0 heartbeat is only
	// accepted when the lease itself has no generation (a purely legacy client), so a
	// pre-leave heartbeat can never satisfy a lease opened by a real join.
	if gen != e.gen {
		return renewStale
	}
	if team != "" {
		e.team = team
	}
	if ws != "" {
		e.ws = ws
	}
	if agent != "" {
		e.agent = agent
	}
	e.present(state, summary)
	e.seen = now
	l.entries[k] = e
	return renewOK
}

// JoinBlockedByCap reports whether a join by this identity would be refused for a full
// team. An identity that already holds an active lease may always rejoin.
func (l *presenceLeaseRegistry) JoinBlockedByCap(team, ws, agent string, maxTeam int) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.purgeLocked(now)
	if e, found := l.loadLocked(hubLeaseKey(team, ws, agent)); found && activeLocked(e, now) {
		return false
	}
	return l.bootstrapTeamFullLocked(team, now, maxTeam)
}

func (l *presenceLeaseRegistry) bootstrapTeamFullLocked(team string, now time.Time, maxTeam int) bool {
	return team != "" && maxTeam > 0 && l.activeTeamLocked(team, now) >= maxTeam
}

// snapshot returns active leases in deterministic (team, ws, agent) order. Expired
// active entries are pruned; explicit leaves are kept as tombstones so a heartbeat
// cannot resurrect them. The server-seen timestamp is the presence TS.
func (l *presenceLeaseRegistry) snapshot() []api.PresenceEntry {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.purgeLocked(now)
	out := make([]api.PresenceEntry, 0, len(l.entries))
	for k, e := range l.entries {
		if !activeLocked(e, now) {
			if e.status == leaseActive {
				l.dropLocked(k, e, now)
			}
			continue
		}
		team := e.team
		if team == "" {
			team = e.ws
		}
		state := e.state
		if state == "" {
			state = bus.StateIdle
		}
		out = append(out, api.PresenceEntry{
			Team: team, WS: e.ws, Agent: e.agent, State: state, Summary: e.summary,
			TS: e.seen.UTC().Format("2006-01-02T15:04:05.000Z"),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Team != out[j].Team {
			return out[i].Team < out[j].Team
		}
		if out[i].WS != out[j].WS {
			return out[i].WS < out[j].WS
		}
		return out[i].Agent < out[j].Agent
	})
	return out
}

// activeLocked reports whether e is a live lease at now. A lease that has not been
// renewed within bus.PresenceMaxAge is stale even though the entry still exists.
func activeLocked(e presenceLeaseEntry, now time.Time) bool {
	return e.status == leaseActive && now.Sub(e.seen) <= bus.PresenceMaxAge
}

func (l *presenceLeaseRegistry) activeTeamLocked(team string, now time.Time) int {
	n := 0
	for _, e := range l.entries {
		if e.team == team && activeLocked(e, now) {
			n++
		}
	}
	return n
}

func (l *presenceLeaseRegistry) activeTotalLocked(now time.Time) int {
	n := 0
	for _, e := range l.entries {
		if e.team != "" && activeLocked(e, now) {
			n++
		}
	}
	return n
}

func (l *presenceLeaseRegistry) noteMaxLocked(team string, now time.Time) {
	if team == "" {
		return
	}
	if n := l.activeTeamLocked(team, now); n > l.maxTeam[team] {
		l.maxTeam[team] = n
	}
	if total := l.activeTotalLocked(now); total > l.maxTotal {
		l.maxTotal = total
	}
}

// HubJoin admits one hub connection into a team lease. It uses the same registry and
// bus.PresenceMaxAge as bridge presence; an active lease is idempotent and refreshed.
func (l *presenceLeaseRegistry) HubJoin(team, ws, agent string, cap int) (int, string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.purgeLocked(now)
	k := hubLeaseKey(team, ws, agent)
	if e, ok := l.entries[k]; ok && e.team == team && activeLocked(e, now) {
		if l.activeTeamLocked(team, now) > cap {
			return 400, teamFullMessage(cap)
		}
		e.hubAgent = true
		if e.gen < hubGenBase {
			e.gen = l.nextGenLocked() // a hub-held lease never keeps a generation-less or stream-space gen
		}
		e.seen = now
		l.entries[k] = e
		l.noteMaxLocked(team, now)
		return 202, ""
	}
	n := l.activeTeamLocked(team, now)
	if n >= cap {
		return 400, teamFullMessage(cap)
	}
	e := presenceLeaseEntry{status: leaseActive, team: team, ws: ws, agent: agent, hubAgent: true, gen: l.nextGenLocked(), state: bus.StateIdle, summary: "hub connected", seen: now}
	old, found := l.loadLocked(k)
	e.appliedSeq = old.appliedSeq
	if found {
		e.state = old.state
		e.summary = old.summary
		if e.state == "" {
			e.state = bus.StateIdle
		}
	}
	l.entries[k] = e
	l.noteMaxLocked(team, now)
	return 202, ""
}

func (l *presenceLeaseRegistry) HubLeave(team, ws, agent string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	k := hubLeaseKey(team, ws, agent)
	e := l.entries[k]
	e.status = leaseLeft
	e.seen = l.now()
	l.entries[k] = e
}

// HubTouch refreshes an admitted connection's lease without changing team membership.
func (l *presenceLeaseRegistry) HubTouch(team, ws, agent string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	k := hubLeaseKey(team, ws, agent)
	e, ok := l.entries[k]
	if !ok || e.team != team || !e.hubAgent || e.status == leaseLeft {
		return false
	}
	e.status = leaseActive
	e.seen = now
	l.entries[k] = e
	return true
}

func (l *presenceLeaseRegistry) HubActive(team, ws, agent string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	e, ok := l.entries[hubLeaseKey(team, ws, agent)]
	return ok && e.team == team && e.hubAgent && activeLocked(e, l.now())
}

func (l *presenceLeaseRegistry) activeCounts() (total, maxTotal int, maxTeam int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	total = l.activeTotalLocked(now)
	maxTotal = l.maxTotal
	for _, v := range l.maxTeam {
		if v > maxTeam {
			maxTeam = v
		}
	}
	return
}
