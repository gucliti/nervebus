import { describe, expect, it } from 'vitest';
import { applyEnvelopeMutable, createInitialBusState } from './reducer';
import { buildTraceHighlight } from './filters';
import { buildGlobalGraph, buildViewGraph, buildWorkspaceGraph, GraphBuildOpts } from './graphBuilder';
import { Envelope } from './types';

const NOW = Date.parse('2026-12-22T18:00:00.000Z');

function makeEnv(partial: Partial<Envelope>): Envelope {
  return {
    id: partial.id || `evt_${Math.random().toString(16).slice(2)}`,
    ts: new Date(NOW).toISOString(),
    ws: 'team-a',
    team: 'team-a',
    from: 'pi_a',
    kind: 'request',
    ...partial,
  };
}

function baseOpts(busState: ReturnType<typeof createInitialBusState>, extra: Partial<GraphBuildOpts> = {}): GraphBuildOpts {
  return {
    busState,
    nowMs: NOW,
    hideOffline: false,
    getPosition: (_id, fallback) => fallback,
    onSelectWorkspace: () => {},
    onSelectEdge: () => {},
    selectedEdgeId: '',
    traceHL: null,
    ...extra,
  };
}

describe('graphBuilder', () => {
  it('dispatches global/workspace views through buildViewGraph', () => {
    const s = createInitialBusState();
    applyEnvelopeMutable(s, makeEnv({ id: 'v1', kind: 'event', state: 'idle' }), 1, NOW);
    const opts = baseOpts(s);
    expect(buildViewGraph({ level: 'global' }, opts).desiredNodes.length).toBeGreaterThan(0);
    expect(buildViewGraph({ level: 'workspace', ws: 'team-a' }, opts).desiredNodes.length).toBeGreaterThan(0);
  });

  it('renders dashed crossTeam edges on global graph when to_ws is omitted', () => {
    const s = createInitialBusState();
    applyEnvelopeMutable(s, makeEnv({ id: 'e1', team: 'team-a', ws: 'team-a', from: 'pi_a', kind: 'event', state: 'idle' }), 1, NOW);
    applyEnvelopeMutable(s, makeEnv({ id: 'e2', team: 'team-b', ws: 'team-b', from: 'pi_b', kind: 'event', state: 'idle' }), 2, NOW);
    applyEnvelopeMutable(s, makeEnv({ id: 'e3', team: 'team-a', ws: 'team-a', to_team: 'team-b', to_ws: undefined, trace_id: 't1', summary: 'handoff' }), 3, NOW);

    const hl = buildTraceHighlight(s, 't1');
    const g = buildGlobalGraph(baseOpts(s, { traceHL: hl }));
    expect(g.desiredNodes.map((n) => n.id).sort()).toEqual(['team-a', 'team-b']);
    expect(g.edges).toHaveLength(1);
    expect(g.edges[0].id).toBe('xtm-team-a->team-b');
    expect(g.edges[0].source).toBe('team-a');
    expect(g.edges[0].target).toBe('team-b');
    expect(g.edges[0].style?.strokeDasharray).toBe('6 3');
    expect(g.edges[0].style?.opacity).toBe(1);
  });

  it('does not duplicate edges when crossWs already covers the team pair', () => {
    const s = createInitialBusState();
    applyEnvelopeMutable(s, makeEnv({ id: 'e1', team: 'team-a', ws: 'ws_a', from: 'pi_a', kind: 'event', state: 'idle' }), 1, NOW);
    applyEnvelopeMutable(s, makeEnv({ id: 'e2', team: 'team-b', ws: 'ws_b', from: 'pi_b', kind: 'event', state: 'idle' }), 2, NOW);
    applyEnvelopeMutable(s, makeEnv({ id: 'e3', team: 'team-a', ws: 'ws_a', to_team: 'team-b', to_ws: 'ws_b', summary: 'direct ws' }), 3, NOW);

    const g = buildGlobalGraph(baseOpts(s));
    expect(g.edges).toHaveLength(1);
    expect(g.edges[0].id).toBe('xws-ws_a->ws_b');
  });

  it('teamFocus restricts the global view to one team', () => {
    const s = createInitialBusState();
    applyEnvelopeMutable(s, makeEnv({ id: 'e1', team: 'team-a', ws: 'ws_a', from: 'pi_a', kind: 'event', state: 'idle' }), 1, NOW);
    applyEnvelopeMutable(s, makeEnv({ id: 'e2', team: 'team-b', ws: 'ws_b', from: 'pi_b', kind: 'event', state: 'idle' }), 2, NOW);
    applyEnvelopeMutable(s, makeEnv({ id: 'e3', team: 'team-a', ws: 'ws_a', to_team: 'team-b', to_ws: 'ws_b', summary: 'handoff' }), 3, NOW);

    // Unfocused: both workspaces + the cross-team edge.
    const all = buildGlobalGraph(baseOpts(s));
    expect(all.desiredNodes.map((n) => n.id).sort()).toEqual(['ws_a', 'ws_b']);
    expect(all.edges).toHaveLength(1);

    // Focused on team-a: only ws_a, no cross-team edge to the hidden team.
    const focused = buildGlobalGraph(baseOpts(s, { teamFocus: 'team-a' }));
    expect(focused.desiredNodes.map((n) => n.id)).toEqual(['ws_a']);
    expect(focused.edges).toHaveLength(0);
  });

  it('renders virtual inbox node in workspace view for cross-team requests', () => {
    const s = createInitialBusState();
    applyEnvelopeMutable(s, makeEnv({ id: 'e1', team: 'team-a', ws: 'team-a', from: 'pi_a', kind: 'event', state: 'idle' }), 1, NOW);
    applyEnvelopeMutable(s, makeEnv({ id: 'e2', team: 'team-a', ws: 'team-a', to_team: 'team-b', summary: 'relay' }), 2, NOW);

    const ws = buildWorkspaceGraph('team-a', baseOpts(s));
    expect(ws.desiredNodes.some((n) => n.id === 'inbox/team-b')).toBe(true);
    expect(ws.edges.some((e) => e.id === 'ct-team-a->team-b')).toBe(true);
  });
});
