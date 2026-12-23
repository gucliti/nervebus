import { describe, expect, it } from 'vitest';
import {
  applyEnvelope,
  applyPresenceEntry,
  createInitialBusState,
  EDGE_ACTIVE_MS,
  evaluatePresenceEntry,
  isAgentOnline,
  mergePresence,
  mergeReviews,
  PRESENCE_TTL_MS,
} from './reducer';
import { AgentRecord, Envelope, PresenceEntry } from './types';
import envelopeContract from '../../internal/bus/testdata/envelope_contract.json';

const NOW = Date.parse('2026-12-16T12:00:00.000Z');

function makeEnv(partial: Partial<Envelope>): Envelope {
  return {
    id: 'evt_1',
    ts: '2026-12-16T11:59:59.000Z',
    team: 'frontend-squad',
    ws: 'web_ui',
    from: 'pi_frontend',
    kind: 'event',
    state: 'working',
    ...partial,
  };
}

describe('reducer', () => {
  it('deduplicates envelopes by id and derives agent state & presence', () => {
    let s = createInitialBusState();
    const ev = makeEnv({ id: 'evt_a', state: 'working', summary: 'Working' });
    s = applyEnvelope(s, ev, 1, NOW);
    const same = applyEnvelope(s, ev, 2, NOW);
    expect(same).toBe(s);

    const agent = s.agents.get('web_ui/pi_frontend')!;
    expect(agent.state).toBe('working');
    expect(isAgentOnline(agent, NOW)).toBe(true);
    expect(isAgentOnline(agent, NOW + PRESENCE_TTL_MS + 5_000)).toBe(false);

    // Explicit offline state immediately marks the agent offline even with a fresh timestamp.
    s = applyEnvelope(s, makeEnv({ id: 'evt_off', state: 'offline', summary: 'Stopped' }), 3, NOW);
    const offlineAgent = s.agents.get('web_ui/pi_frontend')!;
    expect(offlineAgent.state).toBe('offline');
    expect(isAgentOnline(offlineAgent, NOW)).toBe(false);
  });

  it('prevents replay animation flash for old messages and tracks P2P placeholders', () => {
    let s = createInitialBusState();
    const oldReq = makeEnv({
      id: 'evt_old',
      ts: '2026-12-16T10:00:00.000Z',
      to: 'pi_qa',
      kind: 'request',
      state: undefined,
      corr_id: 'c_1',
    });
    s = applyEnvelope(s, oldReq, 1, NOW);

    const edge = s.edges.get('web_ui/pi_frontend->web_ui/pi_qa')!;
    expect(edge.activeUntil).toBe(0);
    expect(s.pendingCorrs.has('c_1')).toBe(true);

    // Placeholder target node exists but is not marked online until it emits its own message
    const qa = s.agents.get('web_ui/pi_qa')!;
    expect(qa.lastSeenAt).toBeNull();
    expect(isAgentOnline(qa, NOW)).toBe(false);

    // Live response clears pending corr and arms 3s edge pulse
    s = applyEnvelope(
      s,
      makeEnv({
        id: 'evt_resp',
        ts: '2026-12-16T11:59:59.500Z',
        from: 'pi_qa',
        to: 'pi_frontend',
        kind: 'response',
        state: undefined,
        corr_id: 'c_1',
      }),
      2,
      NOW,
    );
    expect(s.pendingCorrs.has('c_1')).toBe(false);
    expect(s.edges.get('web_ui/pi_qa->web_ui/pi_frontend')!.activeUntil).toBe(
      NOW + EDGE_ACTIVE_MS,
    );
  });

  it('requires approved_by to mark L2 pending_review drafts approved and handles rejection', () => {
    let s = createInitialBusState();
    const draft = makeEnv({
      id: 'evt_draft_1',
      to_team: 'platform-team',
      to_ws: 'core_api',
      kind: 'artifact',
      state: 'pending_review',
    });
    s = applyEnvelope(s, draft, 1, NOW);
    expect(s.reviews.get('evt_draft_1')?.status).toBe('pending');
    expect(s.crossTeam.size).toBe(0);

    // Unapproved artifact with same corr_id must NOT mark draft approved
    s = applyEnvelope(
      s,
      makeEnv({
        id: 'evt_spoof',
        corr_id: 'evt_draft_1',
        to_team: 'platform-team',
        kind: 'artifact',
        state: undefined,
      }),
      2,
      NOW,
    );
    expect(s.reviews.get('evt_draft_1')?.status).toBe('pending');

    // Server-stamped approved_by pairs via draft_id while preserving caller's business corr_id
    s = applyEnvelope(
      s,
      makeEnv({
        id: 'evt_apv_evt_draft_1',
        corr_id: 'handoff_biz_1',
        draft_id: 'evt_draft_1',
        to_team: 'platform-team',
        kind: 'artifact',
        state: undefined,
        approved_by: 'human_ops',
      }),
      3,
      NOW,
    );
    expect(s.reviews.get('evt_draft_1')?.status).toBe('approved');
    expect(s.crossTeam.get('frontend-squad->platform-team')?.count).toBe(2);

    // Rejection without server-stamped rejected_by must NOT transition the draft
    const draft2 = makeEnv({
      id: 'evt_draft_2',
      to_team: 'platform-team',
      kind: 'artifact',
      state: 'pending_review',
    });
    s = applyEnvelope(s, draft2, 4, NOW);
    s = applyEnvelope(
      s,
      makeEnv({
        id: 'evt_rej_spoof',
        from: 'pi_qa',
        to: 'pi_frontend',
        corr_id: 'evt_draft_2',
        kind: 'response',
        state: 'rejected',
      }),
      5,
      NOW,
    );
    expect(s.reviews.get('evt_draft_2')?.status).toBe('pending');

    // Server-stamped rejected_by transitions draft2 to rejected
    s = applyEnvelope(
      s,
      makeEnv({
        id: 'evt_rej_evt_draft_2',
        from: 'human_ops',
        to: 'pi_frontend',
        corr_id: 'evt_draft_2',
        kind: 'response',
        state: 'rejected',
        rejected_by: 'human_ops',
      }),
      6,
      NOW,
    );
    expect(s.reviews.get('evt_draft_2')?.status).toBe('rejected');
  });

  it('keeps the origin request pending across multi-hop relay until the direct response arrives', () => {
    const contract = envelopeContract as unknown as Envelope[];
    const [originReq, forwardedReq, directResp] = contract;
    expect(contract.length).toBeGreaterThanOrEqual(7);

    let s = createInitialBusState();
    s = applyEnvelope(s, originReq, 1, NOW);
    expect(s.pendingCorrs.has('c_chain_1')).toBe(true);
    expect(s.pendingCorrs.get('c_chain_1')?.id).toBe(originReq.id);

    // Forwarded hop B -> C carries reply_to.corr_id and must not overwrite the origin entry.
    s = applyEnvelope(s, forwardedReq, 2, NOW);
    expect(s.pendingCorrs.size).toBe(1);
    expect(s.pendingCorrs.get('c_chain_1')?.id).toBe(originReq.id);

    // All three envelopes stay linked in the same trace.
    expect(s.traces.get('trc_chain_1')).toEqual([originReq.id, forwardedReq.id]);

    // Direct C -> A response clears the origin pending correlation.
    s = applyEnvelope(s, directResp, 3, NOW);
    expect(s.pendingCorrs.size).toBe(0);
    expect(s.pendingCorrs.has('c_chain_1')).toBe(false);
    expect(s.traces.get('trc_chain_1')).toEqual([originReq.id, forwardedReq.id, directResp.id]);
    expect(s.events.size).toBe(3);

    // Apply expanded contract envelopes: artifact pending -> approved, rejected response, heartbeat event.
    const [pendingArt, approvedArt, rejectedResp, hbEvent] = contract.slice(3);
    s = applyEnvelope(s, pendingArt, 4, NOW);
    expect(s.reviews.get(pendingArt.id)?.status).toBe('pending');
    expect(pendingArt.refs?.[0].content_type).toBe('application/yaml');
    s = applyEnvelope(s, approvedArt, 5, NOW);
    expect(s.reviews.get(pendingArt.id)?.status).toBe('approved');
    expect(s.reviews.get(pendingArt.id)?.decisionEvent?.approved_by).toBe('human_ops');
    s = applyEnvelope(s, rejectedResp, 6, NOW);
    expect(rejectedResp.rejected_by).toBe('human_ops');
    s = applyEnvelope(s, hbEvent, 7, NOW);
    expect(s.agents.get('ws_a/agent_a')?.state).toBe('working');
  });

  it('clears pendingCorrs when a hop_limit_exceeded audit event terminates the request', () => {
    let s = createInitialBusState();
    s = applyEnvelope(
      s,
      makeEnv({
        id: 'evt_loop_req',
        to_team: 'platform-team',
        kind: 'request',
        state: undefined,
        corr_id: 'c_loop_1',
        hop: 3,
        max_hops: 3,
      }),
      1,
      NOW,
    );
    expect(s.pendingCorrs.has('c_loop_1')).toBe(true);

    s = applyEnvelope(
      s,
      makeEnv({
        id: 'evt_loop_stop',
        team: 'platform-team',
        ws: 'core_api',
        from: 'pi_worker',
        kind: 'event',
        state: 'error',
        corr_id: 'c_loop_1',
        payload: { reason: 'hop_limit_exceeded', hop: 3, max_hops: 3 },
      }),
      2,
      NOW,
    );
    expect(s.pendingCorrs.size).toBe(0);
  });

  it('hydrates older pending reviews via mergeReviews without clobbering decided state', () => {
    let s = createInitialBusState();
    const draft = makeEnv({
      id: 'evt_old_draft',
      to_team: 'platform-team',
      kind: 'artifact',
      state: 'pending_review',
    });
    s = mergeReviews(s, [{ draftId: draft.id, draft, status: 'pending' }]);
    expect(s.reviews.get('evt_old_draft')?.status).toBe('pending');

    s = mergeReviews(s, [{ draftId: draft.id, draft, status: 'approved' }]);
    expect(s.reviews.get('evt_old_draft')?.status).toBe('approved');

    // Stale pending payload cannot regress an approved review
    s = mergeReviews(s, [{ draftId: draft.id, draft, status: 'pending' }]);
    expect(s.reviews.get('evt_old_draft')?.status).toBe('approved');
  });

  it('does not let heartbeats clobber blocked, error, done, or offline states', () => {
    for (const initial of ['blocked', 'error', 'done', 'offline'] as const) {
      let s = createInitialBusState();
      s = applyEnvelope(
        s,
        makeEnv({
          id: `evt_init_${initial}`,
          ts: new Date(NOW - 60_000).toISOString(),
          kind: 'event',
          state: initial,
          summary: `important ${initial}`,
        }),
        1,
        NOW,
      );
      const hbTs = new Date(NOW).toISOString();
      s = applyEnvelope(
        s,
        makeEnv({
          id: `evt_hb_${initial}`,
          ts: hbTs,
          kind: 'event',
          event_type: initial === 'offline' ? undefined : 'heartbeat',
          state: 'idle',
          summary: 'runner idle heartbeat',
        }),
        2,
        NOW,
      );
      const agt = s.agents.get('web_ui/pi_frontend')!;
      expect(agt.state).toBe(initial);
      expect(agt.summary).toBe(`important ${initial}`);
      expect(agt.lastSeenAt).toBe(hbTs);
    }
  });

  it('merges ephemeral presence safely across stale, leave, alert, TTL, and empty snapshots', () => {
    let s = createInitialBusState();
    const t0 = new Date(NOW - 30_000).toISOString();
    const t1 = new Date(NOW - 10_000).toISOString();
    const t2 = new Date(NOW).toISOString();

    // Seed blocked and offline agents.
    s = applyEnvelope(s, makeEnv({ id: 'e_blk', ts: t0, from: 'a_blk', state: 'blocked', summary: 'need human' }), 1, NOW);
    s = applyEnvelope(s, makeEnv({ id: 'e_off', ts: t1, from: 'a_off', state: 'offline', summary: 'bye' }), 2, NOW);

    // Snapshot with blocked refresh, stale pre-leave heartbeat, expired entry, and a brand-new agent.
    s = mergePresence(
      s,
      {
        server_ts: t2,
        ttl_seconds: 180,
        agents: [
          { team: 'frontend-squad', ws: 'web_ui', agent: 'a_blk', state: 'idle', summary: 'runner idle heartbeat', ts: t2 },
          { team: 'frontend-squad', ws: 'web_ui', agent: 'a_off', state: 'idle', summary: 'runner idle heartbeat', ts: t0 },
          { team: 'frontend-squad', ws: 'web_ui', agent: 'a_exp', state: 'idle', ts: new Date(NOW - 200_000).toISOString() },
          { team: 'team-b', ws: 'ws_b', agent: 'pi_b', state: 'working', summary: 'runner working heartbeat', ts: t2 },
        ],
      },
      NOW,
    );

    const blk = s.agents.get('web_ui/a_blk')!;
    expect(blk.state).toBe('blocked');
    expect(blk.summary).toBe('need human');
    expect(isAgentOnline(blk, NOW)).toBe(true);

    const off = s.agents.get('web_ui/a_off')!;
    expect(off.state).toBe('offline');
    expect(isAgentOnline(off, NOW)).toBe(false);

    expect(s.agents.has('web_ui/a_exp')).toBe(false);

    const newAgent = s.agents.get('ws_b/pi_b')!;
    expect(newAgent.state).toBe('working');
    expect(newAgent.team).toBe('team-b');
    expect(isAgentOnline(newAgent, NOW)).toBe(true);

    // Empty snapshot (e.g. right after NATS restart) holds last-known agents until TTL.
    const same = mergePresence(s, { server_ts: t2, ttl_seconds: 180, agents: [] }, NOW);
    expect(same).toBe(s);

    // Clock-skew adjustment: if server_ts is 5m ahead of client NOW, a fresh entry still looks online now.
    const skewedServer = new Date(NOW + 300_000).toISOString();
    const skewedEntry = new Date(NOW + 295_000).toISOString();
    const afterSkew = mergePresence(
      s,
      {
        server_ts: skewedServer,
        ttl_seconds: 180,
        agents: [{ team: 'team-c', ws: 'ws_c', agent: 'pi_c', state: 'idle', ts: skewedEntry }],
      },
      NOW,
    );
    expect(isAgentOnline(afterSkew.agents.get('ws_c/pi_c')!, NOW)).toBe(true);

    // No-change snapshot keeps referential identity.
    expect(
      mergePresence(afterSkew, {
        server_ts: t2,
        ttl_seconds: 180,
        agents: [{ team: 'team-c', ws: 'ws_c', agent: 'pi_c', state: 'idle', ts: t0 }],
      }, NOW),
    ).toBe(afterSkew);
  });

  it.each<{
    name: string;
    entry: PresenceEntry;
    existing?: AgentRecord;
    wantAccept: boolean;
  }>([
    {
      name: 'rejects missing ws',
      entry: { team: 't', ws: '', agent: 'a', state: 'idle', ts: new Date(NOW).toISOString() },
      wantAccept: false,
    },
    {
      name: 'rejects expired entry',
      entry: { team: 't', ws: 'ws_a', agent: 'a', state: 'idle', ts: new Date(NOW - 200_000).toISOString() },
      wantAccept: false,
    },
    {
      name: 'rejects offline existing agent',
      entry: { team: 't', ws: 'ws_a', agent: 'a', state: 'idle', ts: new Date(NOW).toISOString() },
      existing: {
        key: 'ws_a/a', ws: 'ws_a', team: 't', id: 'a', state: 'offline',
        summary: 'bye', stateUpdatedAt: new Date(NOW - 10_000).toISOString(), lastSeenAt: new Date(NOW - 10_000).toISOString(),
      },
      wantAccept: false,
    },
    {
      name: 'accepts fresh update and preserves blocked state on apply',
      entry: { team: 't', ws: 'ws_a', agent: 'a', state: 'idle', summary: 'hb', ts: new Date(NOW).toISOString() },
      existing: {
        key: 'ws_a/a', ws: 'ws_a', team: 't', id: 'a', state: 'blocked',
        summary: 'need approval', stateUpdatedAt: new Date(NOW - 10_000).toISOString(), lastSeenAt: new Date(NOW - 10_000).toISOString(),
      },
      wantAccept: true,
    },
  ])('evaluatePresenceEntry & applyPresenceEntry: $name', ({ entry, existing, wantAccept }) => {
    const evald = evaluatePresenceEntry(entry, existing, NOW, PRESENCE_TTL_MS, NOW);
    expect(Boolean(evald)).toBe(wantAccept);
    if (evald) {
      const agents = new Map<string, AgentRecord>();
      if (existing) agents.set(evald.key, existing);
      const workspaces = new Map<string, { ws: string; team: string }>();
      applyPresenceEntry(agents, workspaces, entry, evald);
      expect(agents.get(evald.key)?.state).toBe(existing ? existing.state : 'idle');
      expect(workspaces.has(entry.ws)).toBe(true);
    }
  });

  it('uses received_at as timestamp authority for ordering/liveness/activeUntil while keeping ts for display', () => {
    const skewedClientTs = new Date(NOW + 600_000).toISOString(); // +10m fast runner clock
    const recvAt = new Date(NOW - 10_000).toISOString();
    const presenceLater = new Date(NOW - 5_000).toISOString();
    const serverNow = new Date(NOW).toISOString();

    let s = createInitialBusState();
    s = applyEnvelope(
      s,
      makeEnv({
        id: 'evt_skew_sse',
        ts: skewedClientTs,
        received_at: recvAt,
        from: 'pi_fast',
        to: 'pi_b',
        kind: 'request',
        state: undefined,
        summary: 'hi',
      }),
      1,
      NOW,
    );
    // Non-event sets lastSeenAt to received_at (not future ts) and activeUntil=0 (10s old > EDGE_ACTIVE_MS).
    expect(s.agents.get('web_ui/pi_fast')?.lastSeenAt).toBe(recvAt);
    expect(s.edges.get('web_ui/pi_fast->web_ui/pi_b')?.lastTs).toBe(skewedClientTs);
    expect(s.edges.get('web_ui/pi_fast->web_ui/pi_b')?.activeUntil).toBe(0);

    // Event with fast ts uses received_at for stateUpdatedAt so subsequent presence at NOW-5s is not rejected.
    s = applyEnvelope(
      s,
      makeEnv({
        id: 'evt_skew_state',
        ts: skewedClientTs,
        received_at: recvAt,
        from: 'pi_fast',
        kind: 'event',
        state: 'working',
      }),
      2,
      NOW,
    );
    expect(s.agents.get('web_ui/pi_fast')?.stateUpdatedAt).toBe(recvAt);

    s = mergePresence(
      s,
      {
        server_ts: serverNow,
        ttl_seconds: 180,
        agents: [{ team: 'frontend-squad', ws: 'web_ui', agent: 'pi_fast', state: 'idle', ts: presenceLater }],
      },
      NOW,
    );
    expect(s.agents.get('web_ui/pi_fast')?.state).toBe('idle');
    expect(s.agents.get('web_ui/pi_fast')?.lastSeenAt).toBe(presenceLater);

    // Malformed received_at falls back cleanly to valid ts.
    const fallbackTs = new Date(NOW - 1_000).toISOString();
    s = applyEnvelope(
      s,
      makeEnv({
        id: 'evt_bad_recv',
        ts: fallbackTs,
        received_at: 'not-a-date',
        from: 'pi_fallback',
        kind: 'event',
        state: 'working',
      }),
      3,
      NOW,
    );
    expect(s.agents.get('web_ui/pi_fallback')?.stateUpdatedAt).toBe(fallbackTs);

    // Browser behind server clock by 5m: newer server presence still updates SSE-seeded agent.
    const srvNow = NOW + 300_000;
    const sseRecv = new Date(srvNow - 10_000).toISOString();
    const presLater = new Date(srvNow - 5_000).toISOString();
    s = applyEnvelope(
      s,
      makeEnv({ id: 'evt_srv_ahead', ts: sseRecv, received_at: sseRecv, from: 'pi_skew', kind: 'event', state: 'working' }),
      4,
      NOW,
    );
    s = mergePresence(
      s,
      {
        server_ts: new Date(srvNow).toISOString(),
        ttl_seconds: 180,
        agents: [{ team: 'frontend-squad', ws: 'web_ui', agent: 'pi_skew', state: 'idle', ts: presLater }],
      },
      NOW,
    );
    expect(s.agents.get('web_ui/pi_skew')?.state).toBe('idle');
    expect(isAgentOnline(s.agents.get('web_ui/pi_skew')!, NOW)).toBe(true);
  });
});
