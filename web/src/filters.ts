import { isHeartbeatEvent, isHopLimitEvent, pendingCorrKey } from './reducer';
export { pendingCorrKey };
import { BusState, EdgeFilter, Envelope, EnvelopeKind } from './types';

export interface EventFilterState {
  traceFilter: string;
  searchQuery: string;
  kindFilter: 'all' | EnvelopeKind;
  onlyPending: boolean;
  onlyAlerts: boolean;
  hideHeartbeats: boolean;
  agentFilter: string | null;
  edgeFilter: EdgeFilter | null;
}

export interface TraceHighlight {
  globalNodes: Set<string>;
  globalEdges: Set<string>;
  agentNodes: Set<string>;
  agentEdges: Set<string>;
}

export function isExpiredAt(expiresAt: string | undefined, nowMs: number): boolean {
  if (!expiresAt) return false;
  const t = new Date(expiresAt).getTime();
  return !Number.isNaN(t) && t < nowMs;
}

export function isAlertEvent(env: Envelope): boolean {
  return env.kind === 'event' && (env.state === 'blocked' || env.state === 'error');
}

export function matchesEdgeFilter(env: Envelope, filter: EdgeFilter): boolean {
  switch (filter.kind) {
    case 'crossWs':
      return env.ws === filter.fromWs && env.to_ws === filter.toWs && env.state !== 'pending_review';
    case 'crossTeam': {
      const senderTeam = env.team || env.ws;
      return senderTeam === filter.fromTeam && env.to_team === filter.toTeam && env.state !== 'pending_review';
    }
    case 'p2p': {
      if (!env.to || env.kind === 'event' || env.state === 'pending_review') return false;
      const srcKey = `${env.ws}/${env.from}`;
      const dstKey = `${env.to_ws || env.ws}/${env.to}`;
      return srcKey === filter.srcKey && dstKey === filter.dstKey;
    }
    case 'toTeam': {
      const senderTeam = env.team || env.ws;
      return (
        env.ws === filter.fromWs &&
        env.to_team === filter.toTeam &&
        env.to_team !== senderTeam &&
        env.state !== 'pending_review'
      );
    }
  }
}

export function edgeFilterKey(filter: EdgeFilter | null): string {
  if (!filter) return '';
  switch (filter.kind) {
    case 'crossWs':
      return `xws-${filter.fromWs}->${filter.toWs}`;
    case 'crossTeam':
      return `xtm-${filter.fromTeam}->${filter.toTeam}`;
    case 'p2p':
      return `${filter.srcKey}->${filter.dstKey}`;
    case 'toTeam':
      return `ct-${filter.fromWs}->${filter.toTeam}`;
  }
}

function matchesSearch(env: Envelope, query: string): boolean {
  const q = query.trim().toLowerCase();
  if (!q) return true;
  const fields = [
    env.summary,
    env.from,
    env.to,
    env.team,
    env.to_team,
    env.ws,
    env.to_ws,
    env.corr_id,
    env.reply_to?.corr_id,
    env.trace_id,
    env.artifact_type,
    env.state,
  ];
  return fields.some((v) => v && v.toLowerCase().includes(q));
}

function matchesAgent(env: Envelope, agentFilter: string): boolean {
  if (agentFilter.startsWith('inbox/')) {
    return env.state !== 'pending_review' && env.to_team === agentFilter.slice('inbox/'.length);
  }
  const srcKey = `${env.ws}/${env.from}`;
  const dstKey = env.to ? `${env.to_ws || env.ws}/${env.to}` : '';
  return srcKey === agentFilter || dstKey === agentFilter;
}

export function matchesEventFilter(
  env: Envelope,
  filter: EventFilterState,
  pendingCorrs: Map<string, Envelope>,
): boolean {
  if (filter.hideHeartbeats && isHeartbeatEvent(env)) return false;
  if (filter.kindFilter !== 'all' && env.kind !== filter.kindFilter) return false;
  if (filter.traceFilter && env.trace_id !== filter.traceFilter) return false;
  if (filter.onlyAlerts && !isAlertEvent(env)) return false;
  if (filter.onlyPending) {
    const key = pendingCorrKey(env);
    if (!key || !pendingCorrs.has(key)) return false;
  }
  if (filter.agentFilter && !matchesAgent(env, filter.agentFilter)) return false;
  if (filter.edgeFilter && !matchesEdgeFilter(env, filter.edgeFilter)) return false;
  return matchesSearch(env, filter.searchQuery);
}

function addTraceCrossLinks(busState: BusState, env: Envelope, h: TraceHighlight): void {
  const srcKey = `${env.ws}/${env.from}`;
  const isReview = env.state === 'pending_review';
  if (env.to_ws && env.to_ws !== env.ws && !isReview) {
    h.globalNodes.add(env.to_ws);
    h.globalEdges.add(`xws-${env.ws}->${env.to_ws}`);
  }
  if (env.to && env.to !== '*' && env.to !== 'broadcast' && env.kind !== 'event' && !isReview) {
    const dstKey = `${env.to_ws || env.ws}/${env.to}`;
    h.agentNodes.add(dstKey);
    h.agentEdges.add(`${srcKey}->${dstKey}`);
  }
  const senderTeam = env.team || env.ws;
  if (!env.to_team || env.to_team === senderTeam || isReview) return;
  h.agentNodes.add(`inbox/${env.to_team}`);
  h.agentEdges.add(`ct-${senderTeam}->${env.to_team}`);
  if (env.to_ws) return;
  h.globalEdges.add(`xtm-${senderTeam}->${env.to_team}`);
  for (const wsEntry of busState.workspaces.values()) {
    if (wsEntry.team === env.to_team) h.globalNodes.add(wsEntry.ws);
  }
}

export function buildTraceHighlight(busState: BusState, traceId: string): TraceHighlight | null {
  if (!traceId) return null;
  const ids = busState.traces.get(traceId);
  if (!ids || ids.length === 0) return null;

  const h: TraceHighlight = {
    globalNodes: new Set(),
    globalEdges: new Set(),
    agentNodes: new Set(),
    agentEdges: new Set(),
  };

  for (const id of ids) {
    const env = busState.events.get(id);
    if (!env) continue;
    h.globalNodes.add(env.ws);
    h.agentNodes.add(`${env.ws}/${env.from}`);
    addTraceCrossLinks(busState, env, h);
  }
  return h;
}

export { isHeartbeatEvent, isHopLimitEvent };
