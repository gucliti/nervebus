import {
  AgentRecord,
  AgentState,
  BusState,
  Envelope,
  PresenceEntry,
  PresenceSnapshot,
  ReviewRecord,
} from './types';

export const PRESENCE_TTL_MS = 180_000;
export const EDGE_ACTIVE_MS = 3_000;

export interface BusBounds {
  agents: number;
  workspaces: number;
  reviews: number;
  edges: number;
  crossWs: number;
  crossTeam: number;
}

export const DEFAULT_BOUNDS: BusBounds = {
  agents: 1000,
  workspaces: 500,
  reviews: 1000,
  edges: 2000,
  crossWs: 500,
  crossTeam: 500,
};

// Mutates map down to cap, evicting entries matching isEvictableFirst in insertion
// order, then the oldest remaining. Returns the evicted keys. Callers pass a copy.
export function trimBoundedMap<K, V>(
  map: Map<K, V>,
  cap: number,
  isEvictableFirst: (value: V, key: K) => boolean = () => false,
): K[] {
  const evicted: K[] = [];
  let excess = map.size - Math.max(0, cap);
  if (excess <= 0) return evicted;
  for (const [k, v] of map) {
    if (excess <= 0) break;
    if (!isEvictableFirst(v, k)) continue;
    map.delete(k);
    evicted.push(k);
    excess--;
  }
  for (const k of map.keys()) {
    if (excess <= 0) break;
    map.delete(k);
    evicted.push(k);
    excess--;
  }
  return evicted;
}

function trimmedCopy<K, V>(
  map: Map<K, V>,
  cap: number,
  isEvictableFirst?: (value: V, key: K) => boolean,
): { map: Map<K, V>; evicted: K[] } {
  if (map.size <= cap) return { map, evicted: [] };
  const copy = new Map(map);
  return { map: copy, evicted: trimBoundedMap(copy, cap, isEvictableFirst) };
}

function referencedWorkspaces(agents: Map<string, AgentRecord>, events: Map<string, Envelope>): Set<string> {
  const refs = new Set<string>();
  for (const a of agents.values()) refs.add(a.ws);
  for (const e of events.values()) {
    if (e.ws) refs.add(e.ws);
    if (e.to_ws) refs.add(e.to_ws);
  }
  return refs;
}

// Enforces every derived-map cap and drops edges/cross links left dangling by evictions.
// Returns the same object when nothing exceeds a cap.
export function enforceBounds(state: BusState, bounds: BusBounds = DEFAULT_BOUNDS): BusState {
  const reviews = trimmedCopy(state.reviews, bounds.reviews, (r) => r.status !== 'pending');
  const agents = trimmedCopy(state.agents, bounds.agents, (a) => a.state === 'offline');
  let wsMap = state.workspaces;
  let wsEvicted: string[] = [];
  if (wsMap.size > bounds.workspaces) {
    const refs = referencedWorkspaces(agents.map, state.events);
    ({ map: wsMap, evicted: wsEvicted } = trimmedCopy(wsMap, bounds.workspaces, (_w, k) => !refs.has(k)));
  }
  let edgeSrc = state.edges;
  if (agents.evicted.length > 0) {
    const gone = new Set(agents.evicted);
    edgeSrc = new Map([...edgeSrc].filter(([, e]) => !gone.has(e.srcKey) && !gone.has(e.dstKey)));
  }
  let crossSrc = state.crossWs;
  if (wsEvicted.length > 0) {
    const gone = new Set(wsEvicted);
    crossSrc = new Map([...crossSrc].filter(([, c]) => !gone.has(c.fromWs) && !gone.has(c.toWs)));
  }
  const edges = trimmedCopy(edgeSrc, bounds.edges);
  const crossWs = trimmedCopy(crossSrc, bounds.crossWs);
  const crossTeam = trimmedCopy(state.crossTeam, bounds.crossTeam);
  const next = {
    reviews: reviews.map,
    agents: agents.map,
    workspaces: wsMap,
    edges: edges.map,
    crossWs: crossWs.map,
    crossTeam: crossTeam.map,
  };
  const unchanged = (Object.keys(next) as (keyof typeof next)[]).every((k) => next[k] === state[k]);
  return unchanged ? state : { ...state, ...next };
}

export function createInitialBusState(): BusState {
  return {
    events: new Map(),
    eventOrder: [],
    agents: new Map(),
    workspaces: new Map(),
    edges: new Map(),
    crossWs: new Map(),
    crossTeam: new Map(),
    reviews: new Map(),
    traces: new Map(),
    pendingCorrs: new Map(),
    lastSeq: 0,
  };
}

export function isAgentOnline(agent: AgentRecord, nowMs: number): boolean {
  if (agent.state === 'offline' || !agent.lastSeenAt) return false;
  const t = Date.parse(agent.lastSeenAt);
  return !Number.isNaN(t) && nowMs - t <= PRESENCE_TTL_MS;
}

function isValidAgentState(s?: string): s is AgentState {
  return (
    s === 'idle' ||
    s === 'working' ||
    s === 'blocked' ||
    s === 'done' ||
    s === 'error' ||
    s === 'offline'
  );
}

export function isHeartbeatEvent(env: Envelope): boolean {
  if (env.kind !== 'event') return false;
  if (env.event_type) return env.event_type === 'heartbeat';
  return (
    (env.state === 'idle' && env.summary === 'runner idle heartbeat') ||
    (env.state === 'working' && env.summary === 'runner working heartbeat')
  );
}

function upsertSenderAgent(
  agents: Map<string, AgentRecord>,
  env: Envelope,
  senderTeam: string,
  authorityTs: string,
): string {
  const srcKey = `${env.ws}/${env.from}`;
  const prevSrc = agents.get(srcKey);
  // Don't let older backfill events overwrite newer agent timestamps.
  const authorityMs = authorityTs ? Date.parse(authorityTs) : NaN;
  const prevSeenMs = prevSrc?.lastSeenAt ? Date.parse(prevSrc.lastSeenAt) : NaN;
  const useAuthority = !prevSrc || Number.isNaN(prevSeenMs) || Number.isNaN(authorityMs) || authorityMs >= prevSeenMs;
  const nextSrc: AgentRecord = {
    key: srcKey,
    ws: env.ws,
    team: senderTeam,
    id: env.from,
    state: prevSrc?.state ?? 'unknown',
    summary: prevSrc?.summary ?? '',
    stateUpdatedAt: prevSrc?.stateUpdatedAt ?? null,
    lastSeenAt: useAuthority ? (authorityTs || prevSrc?.lastSeenAt || null) : (prevSrc?.lastSeenAt || null),
    lastSeenServerAt: useAuthority ? (authorityTs || prevSrc?.lastSeenServerAt || null) : (prevSrc?.lastSeenServerAt || null),
  };
  if (env.kind === 'event' && isValidAgentState(env.state) && useAuthority) {
    // Heartbeats refresh liveness without clobbering blocked/error/done/offline state.
    const preserveState =
      isHeartbeatEvent(env) &&
      (nextSrc.state === 'blocked' ||
        nextSrc.state === 'error' ||
        nextSrc.state === 'done' ||
        nextSrc.state === 'offline');
    if (!preserveState) {
      nextSrc.state = env.state;
      nextSrc.summary = env.summary || nextSrc.summary;
      nextSrc.stateUpdatedAt = authorityTs;
    }
  }
  agents.set(srcKey, nextSrc);
  return srcKey;
}

function isConsistentToWs(
  workspaces: Map<string, { ws: string; team: string }>,
  env: Envelope,
): boolean {
  if (!env.to_ws) return false;
  const known = workspaces.get(env.to_ws);
  if (!known || !env.to_team) return true;
  return known.team === env.to_team;
}

function auditEventReason(env: Envelope): unknown {
  if (env.kind !== 'event' || typeof env.payload !== 'object' || env.payload === null) {
    return undefined;
  }
  return (env.payload as { reason?: unknown }).reason;
}

export function isHopLimitEvent(env: Envelope): boolean {
  return auditEventReason(env) === 'hop_limit_exceeded';
}

export function isTerminalAuditEvent(env: Envelope): boolean {
  const reason = auditEventReason(env);
  return reason === 'hop_limit_exceeded' || reason === 'auto_reply_failed';
}

export function pendingCorrKey(env: Envelope): string | undefined {
  return env.reply_to?.corr_id || env.corr_id || (env.kind === 'request' ? env.id : undefined);
}

function resolveAuthorityTs(env: Envelope): { authorityTs: string; msgMs: number } {
  const recvMs = env.received_at ? Date.parse(env.received_at) : NaN;
  if (!Number.isNaN(recvMs) && env.received_at) {
    return { authorityTs: env.received_at, msgMs: recvMs };
  }
  return { authorityTs: env.ts, msgMs: Date.parse(env.ts) };
}

export interface MutableApplyOptions {
  retainEvent?: boolean;
  maxEvents?: number;
  onReviewChange?: (draftId: string, record: ReviewRecord | null) => void;
}

// applyEnvelopeMutable is the BoardStore hot path. It updates the existing maps/arrays
// in place and returns whether the event was new. History backfill uses retainEvent=false
// so the event ring stays at 2k while graph-relevant derived maps still advance.
function appendMutableEvent(state: BusState, env: Envelope, cap: number): Envelope[] {
  const evicted: Envelope[] = [];
  state.events.set(env.id, env);
  state.eventOrder.push(env.id);
  while (state.events.size > cap) {
    const oldest = state.events.keys().next().value as string | undefined;
    if (!oldest) break;
    const oldEnv = state.events.get(oldest);
    if (oldEnv) evicted.push(oldEnv);
    state.events.delete(oldest);
    if (state.eventOrder[0] === oldest) state.eventOrder.shift();
  }
  return evicted;
}

interface MutableDerived {
  senderTeam: string;
  isCrossTeam: boolean;
  isPendingReview: boolean;
}

function applyMutableDerived(state: BusState, env: Envelope, nowMs: number): MutableDerived {
  const senderTeam = env.team || env.ws;
  const isCrossTeam = Boolean(env.to_team && env.to_team !== senderTeam);
  const isPendingReview = env.kind === 'artifact' && env.state === 'pending_review';
  const { authorityTs, msgMs } = resolveAuthorityTs(env);
  const activeUntil = !Number.isNaN(msgMs) && nowMs - msgMs < EDGE_ACTIVE_MS ? nowMs + EDGE_ACTIVE_MS : 0;

  const srcKey = upsertSenderAgent(state.agents, env, senderTeam, authorityTs);
  if (env.ws) state.workspaces.set(env.ws, { ws: env.ws, team: senderTeam });
  if (env.to_ws && !isPendingReview && !state.workspaces.has(env.to_ws)) {
    state.workspaces.set(env.to_ws, { ws: env.to_ws, team: env.to_team || env.to_ws });
  }

  const isBroadcast = !env.to || env.to === '*' || env.to === 'broadcast';
  if (!isBroadcast && env.kind !== 'event' && !isPendingReview) {
    const destWs = env.to_ws || env.ws;
    const dstKey = `${destWs}/${env.to}`;
    if (!state.agents.has(dstKey)) {
      state.agents.set(dstKey, {
        key: dstKey,
        ws: destWs,
        team: env.to_team || senderTeam,
        id: env.to!,
        state: 'unknown',
        summary: '',
        stateUpdatedAt: null,
        lastSeenAt: null,
      });
    }
    const edgeKey = `${srcKey}->${dstKey}`;
    const prevEdge = state.edges.get(edgeKey);
    state.edges.set(edgeKey, {
      key: edgeKey,
      srcKey,
      dstKey,
      srcWs: env.ws,
      dstWs: destWs,
      lastKind: env.kind,
      lastSummary: env.summary || '',
      lastTs: env.ts,
      activeUntil: Math.max(prevEdge?.activeUntil ?? 0, activeUntil),
      count: (prevEdge?.count ?? 0) + 1,
    });
  }

  if (!isPendingReview) {
    if (env.to_ws && env.to_ws !== env.ws && isConsistentToWs(state.workspaces, env)) {
      const key = `${env.ws}->${env.to_ws}`;
      const rec = state.crossWs.get(key);
      state.crossWs.set(key, {
        key,
        fromWs: env.ws,
        toWs: env.to_ws,
        count: (rec?.count ?? 0) + 1,
        lastTs: env.ts,
        lastSummary: env.summary || '',
        activeUntil: Math.max(rec?.activeUntil ?? 0, activeUntil),
      });
    }
    if (env.to_team && env.to_team !== senderTeam) {
      const key = `${senderTeam}->${env.to_team}`;
      const rec = state.crossTeam.get(key);
      state.crossTeam.set(key, {
        key,
        fromTeam: senderTeam,
        toTeam: env.to_team,
        count: (rec?.count ?? 0) + 1,
        lastTs: env.ts,
        lastSummary: env.summary || '',
        activeUntil: Math.max(rec?.activeUntil ?? 0, activeUntil),
      });
    }
  }
  return { senderTeam, isCrossTeam, isPendingReview };
}

function updateMutableReview(
  state: BusState,
  env: Envelope,
  isPendingReview: boolean,
  opts: MutableApplyOptions,
): void {
  if (isPendingReview) {
    const existing = state.reviews.get(env.id);
    if (existing && existing.status !== 'pending') return;
    const rec: ReviewRecord = { draftId: env.id, draft: env, status: 'pending' };
    state.reviews.set(env.id, rec);
    opts.onReviewChange?.(env.id, rec);
    return;
  }
  const draftKey = env.draft_id || env.corr_id;
  const existing = draftKey ? state.reviews.get(draftKey) : undefined;
  if (!existing || existing.status !== 'pending') return;
  if (env.kind === 'artifact' && env.approved_by) {
    const rec: ReviewRecord = { ...existing, status: 'approved', decisionEvent: env };
    state.reviews.set(draftKey!, rec);
    opts.onReviewChange?.(draftKey!, rec);
  } else if (env.kind === 'response' && env.state === 'rejected' && env.rejected_by) {
    const rec: ReviewRecord = { ...existing, status: 'rejected', decisionEvent: env };
    state.reviews.set(draftKey!, rec);
    opts.onReviewChange?.(draftKey!, rec);
  }
}

function applyMutableRetained(
  state: BusState,
  env: Envelope,
  evicted: Envelope[],
  derived: MutableDerived,
  opts: MutableApplyOptions,
): void {
  for (const old of evicted) {
    if (!old.trace_id) continue;
    const list = state.traces.get(old.trace_id);
    if (!list) continue;
    const filtered = list.filter((id) => id !== old.id);
    if (filtered.length > 0) state.traces.set(old.trace_id, filtered);
    else state.traces.delete(old.trace_id);
  }
  if (env.trace_id) {
    const list = state.traces.get(env.trace_id);
    if (list) list.push(env.id);
    else state.traces.set(env.trace_id, [env.id]);
  }
  for (const old of evicted) {
    const k = pendingCorrKey(old);
    if (k && state.pendingCorrs.get(k)?.id === old.id) state.pendingCorrs.delete(k);
  }
  const key = pendingCorrKey(env);
  if (key) {
    if (env.kind === 'response' || isTerminalAuditEvent(env)) {
      state.pendingCorrs.delete(key);
      if (env.corr_id && env.corr_id !== key) state.pendingCorrs.delete(env.corr_id);
    } else if (!env.no_reply && (env.kind === 'request' || (env.kind === 'artifact' && derived.isCrossTeam && !derived.isPendingReview))) {
      if (!state.pendingCorrs.has(key)) state.pendingCorrs.set(key, env);
    }
  }
  updateMutableReview(state, env, derived.isPendingReview, opts);
}

// applyEnvelopeMutable is the BoardStore hot path. It updates the existing maps/arrays
// in place and returns whether the event was new. History backfill uses retainEvent=false
// so the event ring stays at 2k while graph-relevant derived maps still advance.
export function applyEnvelopeMutable(
  state: BusState,
  env: Envelope,
  seq: number,
  nowMs: number,
  opts: MutableApplyOptions = {},
): boolean {
  if (!env.id) return false;
  const retain = opts.retainEvent !== false;
  if (retain && state.events.has(env.id)) return false;
  const evicted = retain ? appendMutableEvent(state, env, Math.max(1, opts.maxEvents ?? 2000)) : [];
  const derived = applyMutableDerived(state, env, nowMs);
  if (retain) applyMutableRetained(state, env, evicted, derived, opts);
  state.lastSeq = Math.max(state.lastSeq, seq);
  return true;
}

export interface ReviewOverlayEntry {
  draftId: string;
  record: ReviewRecord | null;
}

// replaceReviews makes the server list authoritative: drafts absent from items are pruned,
// except for SSE review updates recorded after the fetch started (overlay, in order).
export function replaceReviews(
  prev: BusState,
  items: ReviewRecord[],
  overlay: ReviewOverlayEntry[] = [],
  bounds: BusBounds = DEFAULT_BOUNDS,
): BusState {
  const reviews = new Map<string, ReviewRecord>();
  for (const item of items) reviews.set(item.draftId, item);
  for (const entry of overlay) {
    if (entry.record === null) reviews.delete(entry.draftId);
    else reviews.set(entry.draftId, entry.record);
  }
  return enforceBounds({ ...prev, reviews }, bounds);
}

export interface PresenceEvaluation {
  key: string;
  team: string;
  effectiveLastSeen: string;
  existing?: AgentRecord;
}

function shouldSkipExistingPresence(
  existing: AgentRecord,
  entryMs: number,
  effectiveLastSeenMs: number,
): boolean {
  if (existing.state === 'offline' && existing.lastSeenServerAt && entryMs <= Date.parse(existing.lastSeenServerAt)) return true;
  if (existing.state === 'offline' && !existing.lastSeenServerAt && existing.stateUpdatedAt && entryMs <= Date.parse(existing.stateUpdatedAt)) return true;
  if (existing.stateUpdatedAt && entryMs < Date.parse(existing.stateUpdatedAt)) return true;
  if (existing.lastSeenServerAt) return entryMs <= Date.parse(existing.lastSeenServerAt);
  return Boolean(existing.lastSeenAt && effectiveLastSeenMs <= Date.parse(existing.lastSeenAt));
}

export function evaluatePresenceEntry(
  entry: PresenceEntry,
  existing: AgentRecord | undefined,
  serverMs: number,
  ttlMs: number,
  nowMs: number,
): PresenceEvaluation | null {
  if (!entry.ws || !entry.agent || !entry.ts) return null;
  const entryMs = Date.parse(entry.ts);
  if (Number.isNaN(entryMs) || serverMs - entryMs > ttlMs) return null;

  const effectiveLastSeenMs = nowMs - Math.max(0, serverMs - entryMs);
  if (existing && shouldSkipExistingPresence(existing, entryMs, effectiveLastSeenMs)) {
    return null;
  }

  return {
    key: `${entry.ws}/${entry.agent}`,
    team: entry.team || existing?.team || entry.ws,
    effectiveLastSeen: new Date(effectiveLastSeenMs).toISOString(),
    existing,
  };
}

export function applyPresenceEntry(
  agents: Map<string, AgentRecord>,
  workspaces: Map<string, { ws: string; team: string }>,
  entry: PresenceEntry,
  evald: PresenceEvaluation,
): void {
  const { key, team, effectiveLastSeen, existing } = evald;
  if (!workspaces.has(entry.ws)) {
    workspaces.set(entry.ws, { ws: entry.ws, team });
  }
  if (!existing) {
    agents.set(key, {
      key,
      ws: entry.ws,
      team,
      id: entry.agent,
      state: isValidAgentState(entry.state) ? entry.state : 'idle',
      summary: entry.summary || '',
      stateUpdatedAt: entry.ts,
      lastSeenAt: effectiveLastSeen,
      lastSeenServerAt: entry.ts,
    });
    return;
  }

  const preserveState =
    existing.state === 'blocked' ||
    existing.state === 'error' ||
    existing.state === 'done';

  agents.set(key, {
    ...existing,
    team,
    lastSeenAt: effectiveLastSeen,
    lastSeenServerAt: entry.ts,
    state: preserveState
      ? existing.state
      : isValidAgentState(entry.state)
        ? entry.state
        : existing.state,
    summary: preserveState ? existing.summary : entry.summary || existing.summary,
  });
}

// Overlay ephemeral liveness from GET /api/presence.
// Never wipes absent agents (empty-after-NATS-restart holds last-known until TTL),
// never clobbers blocked/error/done/offline, and guards against stale pre-leave snapshots.
export function mergePresence(
  prev: BusState,
  snapshot: PresenceSnapshot,
  nowMs: number = Date.now(),
): BusState {
  if (!snapshot.agents || snapshot.agents.length === 0) return prev;

  const parsedServer = Date.parse(snapshot.server_ts);
  const serverMs = Number.isNaN(parsedServer) ? nowMs : parsedServer;
  const ttlMs = (snapshot.ttl_seconds > 0 ? snapshot.ttl_seconds : PRESENCE_TTL_MS / 1000) * 1000;

  let agents = prev.agents;
  let workspaces = prev.workspaces;
  let changed = false;

  for (const entry of snapshot.agents) {
    const key = `${entry.ws}/${entry.agent}`;
    const evald = evaluatePresenceEntry(entry, agents.get(key), serverMs, ttlMs, nowMs);
    if (!evald) continue;

    if (!changed) {
      agents = new Map(prev.agents);
      workspaces = new Map(prev.workspaces);
      changed = true;
    }
    applyPresenceEntry(agents, workspaces, entry, evald);
  }

  return changed ? enforceBounds({ ...prev, agents, workspaces }) : prev;
}
