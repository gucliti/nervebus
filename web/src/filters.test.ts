import { describe, expect, it } from 'vitest';
import {
  buildTraceHighlight,
  EventFilterState,
  isExpiredAt,
  isHeartbeatEvent,
  matchesEdgeFilter,
  matchesEventFilter,
} from './filters';
import { applyEnvelopeMutable, createInitialBusState } from './reducer';
import { Envelope } from './types';

const NOW = Date.parse('2026-12-22T12:00:00.000Z');

function baseFilter(overrides: Partial<EventFilterState> = {}): EventFilterState {
  return {
    traceFilter: '',
    searchQuery: '',
    kindFilter: 'all',
    onlyPending: false,
    onlyAlerts: false,
    hideHeartbeats: false,
    agentFilter: null,
    edgeFilter: null,
    ...overrides,
  };
}

function makeEnv(partial: Partial<Envelope>): Envelope {
  return {
    id: 'evt_1',
    ts: '2026-12-22T11:59:59.000Z',
    team: 'team-a',
    ws: 'ws_a',
    from: 'agent_a',
    kind: 'request',
    ...partial,
  };
}

describe('filters', () => {
  it('filters crossWs, p2p, and toTeam edges accurately', () => {
    const crossWsEnv = makeEnv({ to_team: 'team-b', to_ws: 'ws_b', summary: 'handoff' });
    expect(matchesEdgeFilter(crossWsEnv, { kind: 'crossWs', fromWs: 'ws_a', toWs: 'ws_b', label: 'a->b' })).toBe(true);
    expect(matchesEdgeFilter(crossWsEnv, { kind: 'crossWs', fromWs: 'ws_b', toWs: 'ws_a', label: 'b->a' })).toBe(false);
    expect(matchesEdgeFilter(crossWsEnv, { kind: 'toTeam', fromWs: 'ws_a', toTeam: 'team-b', label: 'to team-b' })).toBe(true);

    const p2pEnv = makeEnv({ to: 'agent_b', to_ws: 'ws_a', kind: 'response' });
    expect(matchesEdgeFilter(p2pEnv, { kind: 'p2p', srcKey: 'ws_a/agent_a', dstKey: 'ws_a/agent_b', label: 'p2p' })).toBe(true);
    expect(matchesEdgeFilter(p2pEnv, { kind: 'p2p', srcKey: 'ws_a/agent_b', dstKey: 'ws_a/agent_a', label: 'rev' })).toBe(false);

    const teamOnlyEnv = makeEnv({ team: 'team-a', ws: 'team-a', to_team: 'team-b', to_ws: undefined, summary: 'relay' });
    expect(matchesEdgeFilter(teamOnlyEnv, { kind: 'crossTeam', fromTeam: 'team-a', toTeam: 'team-b', label: 'a->b' })).toBe(true);
    expect(matchesEdgeFilter(teamOnlyEnv, { kind: 'crossTeam', fromTeam: 'team-b', toTeam: 'team-a', label: 'b->a' })).toBe(false);
  });

  it('hides idle and working heartbeats and matches multi-hop pendingCorrs via reply_to.corr_id', () => {
    const hb = makeEnv({ kind: 'event', state: 'idle', summary: 'runner idle heartbeat' });
    const whb = makeEnv({ kind: 'event', state: 'working', summary: 'runner working heartbeat' });
    expect(isHeartbeatEvent(hb)).toBe(true);
    expect(isHeartbeatEvent(whb)).toBe(true);
    expect(matchesEventFilter(hb, baseFilter({ hideHeartbeats: true }), new Map())).toBe(false);
    expect(matchesEventFilter(whb, baseFilter({ hideHeartbeats: true }), new Map())).toBe(false);

    const forwarded = makeEnv({
      id: 'evt_fwd',
      team: 'team-b',
      ws: 'ws_b',
      to_team: 'team-c',
      to_ws: 'ws_c',
      corr_id: 'c_bc',
      reply_to: { team: 'team-a', corr_id: 'c_origin' },
    });
    const pending = new Map<string, Envelope>([['c_origin', forwarded]]);
    expect(matchesEventFilter(forwarded, baseFilter({ onlyPending: true }), pending)).toBe(true);
    expect(matchesEventFilter(forwarded, baseFilter({ searchQuery: 'c_ORIGIN' }), pending)).toBe(true);
  });

  it('builds trace highlight sets across multi-hop nodes and edges', () => {
    const s = createInitialBusState();
    applyEnvelopeMutable(s, makeEnv({ id: 'e1', trace_id: 't1', to_team: 'team-b', to_ws: 'ws_b' }), 1, NOW);
    applyEnvelopeMutable(
      s,
      makeEnv({ id: 'e2', trace_id: 't1', team: 'team-b', ws: 'ws_b', to_team: 'team-c', to_ws: 'ws_c', from: 'agent_b' }),
      2,
      NOW,
    );
    const hl = buildTraceHighlight(s, 't1')!;
    expect(Array.from(hl.globalNodes).sort()).toEqual(['ws_a', 'ws_b', 'ws_c']);
    expect(hl.globalEdges.has('xws-ws_a->ws_b')).toBe(true);
    expect(hl.globalEdges.has('xws-ws_b->ws_c')).toBe(true);

    // pending_review draft must not highlight P2P edges or match inbox/<to_team> filter.
    const s2 = createInitialBusState();
    const draft = makeEnv({ id: 'e_pr', trace_id: 't_pr', kind: 'artifact', state: 'pending_review', to_team: 'team-b', to: 'agent_b' });
    applyEnvelopeMutable(s2, draft, 1, NOW);
    const hlPr = buildTraceHighlight(s2, 't_pr')!;
    expect(hlPr.agentEdges.size).toBe(0);
    expect(matchesEventFilter(draft, baseFilter({ agentFilter: 'inbox/team-b' }), s2.pendingCorrs)).toBe(false);
  });
});


describe('isExpiredAt', () => {
  it('flags an expires_at in the past relative to the supplied clock', () => {
    expect(isExpiredAt('2026-12-22T11:59:59.000Z', NOW)).toBe(true);
  });

  it('does not flag an expires_at in the future relative to the supplied clock', () => {
    expect(isExpiredAt('2026-12-22T12:00:01.000Z', NOW)).toBe(false);
  });

  it('treats missing or unparseable expires_at as not expired', () => {
    expect(isExpiredAt(undefined, NOW)).toBe(false);
    expect(isExpiredAt('', NOW)).toBe(false);
    expect(isExpiredAt('not-a-date', NOW)).toBe(false);
  });
});
