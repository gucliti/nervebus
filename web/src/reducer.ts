import {
  AgentRecord,
  AgentState,
  BusState,
  CrossTeamRecord,
  CrossWsRecord,
  EdgeRecord,
  Envelope,
  PresenceEntry,
  PresenceSnapshot,
  ReviewRecord,
} from './types';

export const PRESENCE_TTL_MS = 180_000;
export const EDGE_ACTIVE_MS = 3_000;
const MAX_EVENTS = 10_000;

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

function appendBoundedEvent(
  prevEvents: Map<string, Envelope>,
  prevOrder: string[],
  env: Envelope,
): { events: Map<string, Envelope>; eventOrder: string[] } {
  const events = new Map(prevEvents);
  const eventOrder = [...prevOrder, env.id];
  events.set(env.id, env);
  while (events.size > MAX_EVENTS) {
    const oldest = events.keys().next().value;
    if (!oldest) break;
    events.delete(oldest);
    if (eventOrder[0] === oldest) eventOrder.shift();
  }
  return { events, eventOrder };
}

function upsertWorkspaces(
  prev: Map<string, { ws: string; team: string }>,
  env: Envelope,
  senderTeam: string,
  isPendingReview: boolean,
): Map<string, { ws: string; team: string }> {
  const workspaces = new Map(prev);
  if (env.ws) {
    workspaces.set(env.ws, { ws: env.ws, team: senderTeam });
  }
  if (env.to_ws && !isPendingReview) {
    const existing = workspaces.get(env.to_ws);
    workspaces.set(env.to_ws, {
      ws: env.to_ws,
      team: env.to_team || existing?.team || env.to_ws,
    });
  }
  return workspaces;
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
  const nextSrc: AgentRecord = {
    key: srcKey,
    ws: env.ws,
    team: senderTeam,
    id: env.from,
    state: prevSrc?.state ?? 'unknown',
    summary: prevSrc?.summary ?? '',
    stateUpdatedAt: prevSrc?.stateUpdatedAt ?? null,
    lastSeenAt: authorityTs || prevSrc?.lastSeenAt || null,
    lastSeenServerAt: authorityTs || prevSrc?.lastSeenServerAt || null,
  };
  if (env.kind === 'event' && isValidAgentState(env.state)) {
    // Heartbeats refresh liveness without clobbering blocked/error/done/offline state (ADR-0014 S1.3a).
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

function recordP2PEdge(opts: {
  agents: Map<string, AgentRecord>;
  prevEdges: Map<string, EdgeRecord>;
  env: Envelope;
  srcKey: string;
  senderTeam: string;
  activeUntil: number;
}): Map<string, EdgeRecord> {
  const { agents, prevEdges, env, srcKey, senderTeam, activeUntil } = opts;
  const isBroadcast = !env.to || env.to === '*' || env.to === 'broadcast';
  if (isBroadcast || env.kind === 'event' || (env.kind === 'artifact' && env.state === 'pending_review')) {
    return prevEdges;
  }

  const destWs = env.to_ws || env.ws;
  const dstKey = `${destWs}/${env.to}`;
  if (!agents.has(dstKey)) {
    agents.set(dstKey, {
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

  const edges = new Map(prevEdges);
  const edgeKey = `${srcKey}->${dstKey}`;
  const prevEdge = edges.get(edgeKey);
  edges.set(edgeKey, {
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
  return edges;
}

function upsertFlowLink<T extends { count: number; activeUntil: number }>(
  prev: Map<string, T>,
  key: string,
  build: (prevRec: T | undefined) => T,
): Map<string, T> {
  const next = new Map(prev);
  next.set(key, build(next.get(key)));
  return next;
}

function updateCrossLinks(
  prev: BusState,
  env: Envelope,
  senderTeam: string,
  isPendingReview: boolean,
  activeUntil: number,
): { crossWs: Map<string, CrossWsRecord>; crossTeam: Map<string, CrossTeamRecord> } {
  if (isPendingReview) {
    return { crossWs: prev.crossWs, crossTeam: prev.crossTeam };
  }
  const crossWs =
    env.to_ws && env.to_ws !== env.ws
      ? upsertFlowLink(prev.crossWs, `${env.ws}->${env.to_ws}`, (rec) => ({
          key: `${env.ws}->${env.to_ws}`,
          fromWs: env.ws,
          toWs: env.to_ws!,
          count: (rec?.count ?? 0) + 1,
          lastTs: env.ts,
          lastSummary: env.summary || '',
          activeUntil: Math.max(rec?.activeUntil ?? 0, activeUntil),
        }))
      : prev.crossWs;

  const crossTeam =
    env.to_team && env.to_team !== senderTeam
      ? upsertFlowLink(prev.crossTeam, `${senderTeam}->${env.to_team}`, (rec) => ({
          key: `${senderTeam}->${env.to_team}`,
          fromTeam: senderTeam,
          toTeam: env.to_team!,
          count: (rec?.count ?? 0) + 1,
          lastTs: env.ts,
          lastSummary: env.summary || '',
          activeUntil: Math.max(rec?.activeUntil ?? 0, activeUntil),
        }))
      : prev.crossTeam;

  return { crossWs, crossTeam };
}

function updateReviews(
  prev: Map<string, ReviewRecord>,
  env: Envelope,
  isPendingReview: boolean,
): Map<string, ReviewRecord> {
  if (isPendingReview) {
    const next = new Map(prev);
    next.set(env.id, { draftId: env.id, draft: env, status: 'pending' });
    return next;
  }
  const draftKey = env.draft_id || env.corr_id;
  if (!draftKey || !prev.has(draftKey)) return prev;

  const existing = prev.get(draftKey)!;
  if (existing.status !== 'pending') return prev;
  if (env.kind === 'artifact' && env.approved_by) {
    const next = new Map(prev);
    next.set(draftKey, { ...existing, status: 'approved', decisionEvent: env });
    return next;
  }
  if (env.kind === 'response' && env.state === 'rejected' && env.rejected_by) {
    const next = new Map(prev);
    next.set(draftKey, { ...existing, status: 'rejected', decisionEvent: env });
    return next;
  }
  return prev;
}

export function isHopLimitEvent(env: Envelope): boolean {
  if (env.kind !== 'event' || typeof env.payload !== 'object' || env.payload === null) {
    return false;
  }
  return (env.payload as { reason?: unknown }).reason === 'hop_limit_exceeded';
}

function updatePendingCorrs(
  prev: Map<string, Envelope>,
  env: Envelope,
  isCrossTeam: boolean,
  isPendingReview: boolean,
): Map<string, Envelope> {
  const key = env.reply_to?.corr_id || env.corr_id;
  if (!key) return prev;
  const next = new Map(prev);
  if (env.kind === 'response' || isHopLimitEvent(env)) {
    next.delete(key);
    if (env.corr_id && env.corr_id !== key) next.delete(env.corr_id);
  } else if (env.kind === 'request' || (env.kind === 'artifact' && isCrossTeam && !isPendingReview)) {
    // Keep the origin request pending: a forwarded hop must not overwrite it.
    if (!next.has(key)) next.set(key, env);
  }
  return next;
}

function resolveAuthorityTs(env: Envelope): { authorityTs: string; msgMs: number } {
  const recvMs = env.received_at ? Date.parse(env.received_at) : NaN;
  if (!Number.isNaN(recvMs) && env.received_at) {
    return { authorityTs: env.received_at, msgMs: recvMs };
  }
  return { authorityTs: env.ts, msgMs: Date.parse(env.ts) };
}

export function applyEnvelope(
  prev: BusState,
  env: Envelope,
  seq: number,
  nowMs: number = Date.now(),
): BusState {
  if (!env.id || prev.events.has(env.id)) return prev;

  const { events, eventOrder } = appendBoundedEvent(prev.events, prev.eventOrder, env);
  const senderTeam = env.team || env.ws;
  const isCrossTeam = Boolean(env.to_team && env.to_team !== senderTeam);
  const isPendingReview = env.kind === 'artifact' && env.state === 'pending_review';

  const { authorityTs, msgMs } = resolveAuthorityTs(env);
  const activeUntil = !Number.isNaN(msgMs) && nowMs - msgMs < EDGE_ACTIVE_MS ? nowMs + EDGE_ACTIVE_MS : 0;

  const agents = new Map(prev.agents);
  const srcKey = upsertSenderAgent(agents, env, senderTeam, authorityTs);
  const workspaces = upsertWorkspaces(prev.workspaces, env, senderTeam, isPendingReview);
  const edges = recordP2PEdge({ agents, prevEdges: prev.edges, env, srcKey, senderTeam, activeUntil });
  const { crossWs, crossTeam } = updateCrossLinks(prev, env, senderTeam, isPendingReview, activeUntil);
  const reviews = updateReviews(prev.reviews, env, isPendingReview);

  const traces = env.trace_id
    ? new Map(prev.traces).set(env.trace_id, [...(prev.traces.get(env.trace_id) ?? []), env.id])
    : prev.traces;
  const pendingCorrs = updatePendingCorrs(prev.pendingCorrs, env, isCrossTeam, isPendingReview);

  return {
    events,
    eventOrder,
    agents,
    workspaces,
    edges,
    crossWs,
    crossTeam,
    reviews,
    traces,
    pendingCorrs,
    lastSeq: Math.max(prev.lastSeq, seq),
  };
}

// Hydrate review queue from GET /api/reviews so pending drafts older than
// the SSE last_n window remain visible across page reloads.
export function mergeReviews(prev: BusState, items: ReviewRecord[]): BusState {
  if (items.length === 0) return prev;
  const reviews = new Map(prev.reviews);
  for (const item of items) {
    const existing = reviews.get(item.draftId);
    if (!existing || (existing.status === 'pending' && item.status !== 'pending')) {
      reviews.set(item.draftId, item);
    }
  }
  return { ...prev, reviews };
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
  if (existing.state === 'offline') return true;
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

// Overlay ephemeral liveness from GET /api/presence (ADR-0014 S1.3b).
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

  return changed ? { ...prev, agents, workspaces } : prev;
}
