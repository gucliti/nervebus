import { describe, expect, it } from 'vitest';
import {
  applyEnvelopeMutable,
  applyPresenceEntry,
  createInitialBusState,
  DEFAULT_BOUNDS,
  enforceBounds,
  EDGE_ACTIVE_MS,
  evaluatePresenceEntry,
  isAgentOnline,
  mergePresence,
  replaceReviews,
  PRESENCE_TTL_MS,
  trimBoundedMap,
} from './reducer';
import { AgentRecord, BusState, Envelope, PresenceEntry, ReviewRecord } from './types';
import { BoardSession } from './boardSession';
import envelopeContract from '../../internal/bus/testdata/envelope_contract.json';

const NOW = Date.parse('2026-12-16T12:00:00.000Z');

function makeReview(id: string, status: ReviewRecord['status'] = 'pending'): ReviewRecord {
  return { draftId: id, draft: makeEnv({ id, kind: 'artifact', state: 'pending_review' }), status };
}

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
    const s = createInitialBusState();
    const ev = makeEnv({ id: 'evt_a', state: 'working', summary: 'Working' });
    expect(applyEnvelopeMutable(s, ev, 1, NOW)).toBe(true);
    expect(applyEnvelopeMutable(s, ev, 2, NOW)).toBe(false);

    const agent = s.agents.get('web_ui/pi_frontend')!;
    expect(agent.state).toBe('working');
    expect(isAgentOnline(agent, NOW)).toBe(true);
    expect(isAgentOnline(agent, NOW + PRESENCE_TTL_MS + 5_000)).toBe(false);

    // Explicit offline state immediately marks the agent offline even with a fresh timestamp.
    applyEnvelopeMutable(s, makeEnv({ id: 'evt_off', state: 'offline', summary: 'Stopped' }), 3, NOW);
    const offlineAgent = s.agents.get('web_ui/pi_frontend')!;
    expect(offlineAgent.state).toBe('offline');
    expect(isAgentOnline(offlineAgent, NOW)).toBe(false);
  });


  it('mutable path updates maps in place and can skip event retention', () => {
    const s = createInitialBusState();
    const agents = s.agents;
    const events = s.events;
    expect(applyEnvelopeMutable(s, makeEnv({ id: 'mut_1', from: 'mut_agent', state: 'working' }), 1, NOW)).toBe(true);
    expect(s.agents).toBe(agents);
    expect(s.events).toBe(events);
    expect(s.agents.get('web_ui/mut_agent')?.state).toBe('working');
    expect(applyEnvelopeMutable(s, makeEnv({ id: 'mut_1', from: 'mut_agent' }), 2, NOW)).toBe(false);
    expect(applyEnvelopeMutable(s, makeEnv({ id: 'mut_old', from: 'old_agent', state: 'idle' }), 3, NOW, { retainEvent: false })).toBe(true);
    expect(s.events.has('mut_old')).toBe(false);
    expect(s.agents.has('web_ui/old_agent')).toBe(true);
  });

  it('prevents replay animation flash for old messages and tracks P2P placeholders', () => {
    const s = createInitialBusState();
    const oldReq = makeEnv({
      id: 'evt_old',
      ts: '2026-12-16T10:00:00.000Z',
      to: 'pi_qa',
      kind: 'request',
      state: undefined,
      corr_id: 'c_1',
    });
    applyEnvelopeMutable(s, oldReq, 1, NOW);

    const edge = s.edges.get('web_ui/pi_frontend->web_ui/pi_qa')!;
    expect(edge.activeUntil).toBe(0);
    expect(s.pendingCorrs.has('c_1')).toBe(true);

    // Placeholder target node exists but is not marked online until it emits its own message
    const qa = s.agents.get('web_ui/pi_qa')!;
    expect(qa.lastSeenAt).toBeNull();
    expect(isAgentOnline(qa, NOW)).toBe(false);

    // Live response clears pending corr and arms 3s edge pulse
    applyEnvelopeMutable(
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
    const s = createInitialBusState();
    const draft = makeEnv({
      id: 'evt_draft_1',
      to_team: 'platform-team',
      to_ws: 'core_api',
      kind: 'artifact',
      state: 'pending_review',
    });
    applyEnvelopeMutable(s, draft, 1, NOW);
    expect(s.reviews.get('evt_draft_1')?.status).toBe('pending');
    expect(s.crossTeam.size).toBe(0);

    // Unapproved artifact with same corr_id must NOT mark draft approved
    applyEnvelopeMutable(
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
    applyEnvelopeMutable(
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
    applyEnvelopeMutable(s, draft2, 4, NOW);
    applyEnvelopeMutable(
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
    applyEnvelopeMutable(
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

    const s = createInitialBusState();
    applyEnvelopeMutable(s, originReq, 1, NOW);
    expect(s.pendingCorrs.has('c_chain_1')).toBe(true);
    expect(s.pendingCorrs.get('c_chain_1')?.id).toBe(originReq.id);

    // Forwarded hop B -> C carries reply_to.corr_id and must not overwrite the origin entry.
    applyEnvelopeMutable(s, forwardedReq, 2, NOW);
    expect(s.pendingCorrs.size).toBe(1);
    expect(s.pendingCorrs.get('c_chain_1')?.id).toBe(originReq.id);

    // All three envelopes stay linked in the same trace.
    expect(s.traces.get('trc_chain_1')).toEqual([originReq.id, forwardedReq.id]);

    // Direct C -> A response clears the origin pending correlation.
    applyEnvelopeMutable(s, directResp, 3, NOW);
    expect(s.pendingCorrs.size).toBe(0);
    expect(s.pendingCorrs.has('c_chain_1')).toBe(false);
    expect(s.traces.get('trc_chain_1')).toEqual([originReq.id, forwardedReq.id, directResp.id]);
    expect(s.events.size).toBe(3);

    // Apply expanded contract envelopes: artifact pending -> approved, rejected response, heartbeat event.
    const [pendingArt, approvedArt, rejectedResp, hbEvent] = contract.slice(3);
    applyEnvelopeMutable(s, pendingArt, 4, NOW);
    expect(s.reviews.get(pendingArt.id)?.status).toBe('pending');
    expect(pendingArt.refs?.[0].content_type).toBe('application/yaml');
    applyEnvelopeMutable(s, approvedArt, 5, NOW);
    expect(s.reviews.get(pendingArt.id)?.status).toBe('approved');
    expect(s.reviews.get(pendingArt.id)?.decisionEvent?.approved_by).toBe('human_ops');
    applyEnvelopeMutable(s, rejectedResp, 6, NOW);
    expect(rejectedResp.rejected_by).toBe('human_ops');
    applyEnvelopeMutable(s, hbEvent, 7, NOW);
    expect(s.agents.get('ws_a/agent_a')?.state).toBe('working');
  });

  it('clears pendingCorrs when a hop_limit_exceeded audit event terminates the request', () => {
    const s = createInitialBusState();
    applyEnvelopeMutable(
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

    applyEnvelopeMutable(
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

  it('hydrates withdrawn reviews as a terminal state with withdrawal metadata', () => {
    let s = createInitialBusState();
    const draft = makeEnv({
      id: 'evt_withdraw_1',
      kind: 'artifact',
      state: 'pending_review',
      to_team: 'platform-team',
      from: 'pi_fe',
    });
    applyEnvelopeMutable(s, draft, 1, NOW);
    expect(s.reviews.get('evt_withdraw_1')?.status).toBe('pending');
    const withdrawn: ReviewRecord = {
      draftId: 'evt_withdraw_1',
      draft,
      status: 'withdrawn',
      withdrawnBy: 'frontend-agent',
      withdrawnAt: '2026-12-16T12:00:00Z',
    };
    s = replaceReviews(s, [withdrawn]);
    const rec = s.reviews.get('evt_withdraw_1');
    expect(rec?.status).toBe('withdrawn');
    expect(rec?.withdrawnBy).toBe('frontend-agent');
    expect(rec?.withdrawnAt).toBe('2026-12-16T12:00:00Z');
    // Stale pending hydration with an in-flight withdrawn overlay must keep withdrawn status.
    s = replaceReviews(s, [{ draftId: 'evt_withdraw_1', draft, status: 'pending' }], [{ draftId: 'evt_withdraw_1', record: withdrawn }]);
    expect(s.reviews.get('evt_withdraw_1')?.status).toBe('withdrawn');
  });

  it('does not let SSE pending_review overwrite withdrawn/approved/rejected reviews', () => {
    let s = createInitialBusState();
    const draft = makeEnv({ id: 'evt_wd', kind: 'artifact', state: 'pending_review', to_team: 'platform-team', from: 'pi_fe' });
    applyEnvelopeMutable(s, draft, 1, NOW);
    expect(s.reviews.get('evt_wd')?.status).toBe('pending');
    // Simulate fetchReviews returning withdrawn
    s = replaceReviews(s, [{ draftId: 'evt_wd', draft, status: 'withdrawn', withdrawnBy: 'pi_fe', withdrawnAt: '2026-12-16T12:01:00Z' }]);
    expect(s.reviews.get('evt_wd')?.status).toBe('withdrawn');
    // SSE replays the same pending_review envelope — must NOT overwrite withdrawn
    applyEnvelopeMutable(s, draft, 2, NOW);
    expect(s.reviews.get('evt_wd')?.status).toBe('withdrawn');
    // Same for approved/rejected
    for (const status of ['approved', 'rejected'] as const) {
      let s2 = createInitialBusState();
      applyEnvelopeMutable(s2, draft, 1, NOW);
      s2 = replaceReviews(s2, [{ draftId: 'evt_wd', draft, status }]);
      applyEnvelopeMutable(s2, draft, 2, NOW);
      expect(s2.reviews.get('evt_wd')?.status).toBe(status);
    }
  });

  it('does not let heartbeats clobber blocked, error, done, or offline states', () => {
    for (const initial of ['blocked', 'error', 'done', 'offline'] as const) {
      const s = createInitialBusState();
      applyEnvelopeMutable(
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
      applyEnvelopeMutable(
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
    applyEnvelopeMutable(s, makeEnv({ id: 'e_blk', ts: t0, from: 'a_blk', state: 'blocked', summary: 'need human' }), 1, NOW);
    applyEnvelopeMutable(s, makeEnv({ id: 'e_off', ts: t1, from: 'a_off', state: 'offline', summary: 'bye' }), 2, NOW);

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
      name: 'rejects stale presence for offline existing agent',
      entry: { team: 't', ws: 'ws_a', agent: 'a', state: 'idle', ts: new Date(NOW - 20_000).toISOString() },
      existing: {
        key: 'ws_a/a', ws: 'ws_a', team: 't', id: 'a', state: 'offline',
        summary: 'bye', stateUpdatedAt: new Date(NOW - 10_000).toISOString(), lastSeenAt: new Date(NOW - 10_000).toISOString(),
        lastSeenServerAt: new Date(NOW - 10_000).toISOString(),
      },
      wantAccept: false,
    },
    {
      name: 'accepts newer presence for offline agent that came back online',
      entry: { team: 't', ws: 'ws_a', agent: 'a', state: 'idle', ts: new Date(NOW).toISOString() },
      existing: {
        key: 'ws_a/a', ws: 'ws_a', team: 't', id: 'a', state: 'offline',
        summary: 'bye', stateUpdatedAt: new Date(NOW - 10_000).toISOString(), lastSeenAt: new Date(NOW - 10_000).toISOString(),
        lastSeenServerAt: new Date(NOW - 10_000).toISOString(),
      },
      wantAccept: true,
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
      const expectedState = existing?.state === 'offline' ? 'idle' : (existing ? existing.state : 'idle');
      expect(agents.get(evald.key)?.state).toBe(expectedState);
      expect(workspaces.has(entry.ws)).toBe(true);
    }
  });

  it('uses received_at as timestamp authority for ordering/liveness/activeUntil while keeping ts for display', () => {
    const skewedClientTs = new Date(NOW + 600_000).toISOString(); // +10m fast runner clock
    const recvAt = new Date(NOW - 10_000).toISOString();
    const presenceLater = new Date(NOW - 5_000).toISOString();
    const serverNow = new Date(NOW).toISOString();

    let s = createInitialBusState();
    applyEnvelopeMutable(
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
    applyEnvelopeMutable(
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
    applyEnvelopeMutable(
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
    applyEnvelopeMutable(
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

  it('clears pendingCorrs on auto_reply_failed, tracks corr_id-less requests, and protects workspace team from to_ws hints', () => {
    const s = createInitialBusState();
    // Request without corr_id is tracked by env.id and cleared by auto_reply_failed.
    applyEnvelopeMutable(s, makeEnv({ id: 'evt_nocorr', kind: 'request', team: 'team-a', ws: 'ws_a', to_team: 'team-b' }), 1, NOW);
    expect(s.pendingCorrs.has('evt_nocorr')).toBe(true);
    applyEnvelopeMutable(
      s,
      makeEnv({
        id: 'evt_arf', kind: 'event', state: 'error', team: 'team-b', ws: 'ws_b',
        corr_id: 'evt_nocorr', payload: { reason: 'auto_reply_failed', event_id: 'evt_nocorr' },
      }),
      2,
      NOW,
    );
    expect(s.pendingCorrs.has('evt_nocorr')).toBe(false);

    // Seed workspace dsh-team under team dsh-team; a mismatched to_ws hint must not hijack its team or create a crossWs edge.
    applyEnvelopeMutable(s, makeEnv({ id: 'evt_dsh', kind: 'event', state: 'idle', team: 'dsh-team', ws: 'dsh-team', from: 'd' }), 3, NOW);
    applyEnvelopeMutable(s, makeEnv({ id: 'evt_hijack', kind: 'response', team: 'Workers', ws: 'Workers', to_team: 'master', to_ws: 'dsh-team', from: 'w' }), 4, NOW);
    expect(s.workspaces.get('dsh-team')?.team).toBe('dsh-team');
    expect(s.crossWs.has('Workers->dsh-team')).toBe(false);
  });

  it('no_reply requests never enter pendingCorrs, while normal requests do and clear on response/hop_limit_exceeded', () => {
    // no_reply:true with corr_id must NOT enter pendingCorrs
    const s = createInitialBusState();
    applyEnvelopeMutable(s, makeEnv({ id: 'evt_nr', kind: 'request', team: 'team-a', ws: 'ws_a', to_team: 'team-b', corr_id: 'c_nr', no_reply: true }), 1, NOW);
    expect(s.pendingCorrs.has('c_nr')).toBe(false);
    expect(s.pendingCorrs.size).toBe(0);
    // no_reply:true without corr_id (key falls back to id) must also NOT enter
    applyEnvelopeMutable(s, makeEnv({ id: 'evt_nr2', kind: 'request', team: 'team-a', ws: 'ws_a', to_team: 'team-b', no_reply: true }), 2, NOW);
    expect(s.pendingCorrs.has('evt_nr2')).toBe(false);
    expect(s.pendingCorrs.size).toBe(0);
    // no_reply:true with reply_to.corr_id must NOT enter
    applyEnvelopeMutable(s, makeEnv({ id: 'evt_nr3', kind: 'request', team: 'team-a', ws: 'ws_a', to_team: 'team-b', reply_to: { team: 'team-a', mode: 'queue', corr_id: 'c_rt' }, no_reply: true }), 3, NOW);
    expect(s.pendingCorrs.has('c_rt')).toBe(false);
    expect(s.pendingCorrs.size).toBe(0);
    // Normal request (no no_reply) enters pendingCorrs
    applyEnvelopeMutable(s, makeEnv({ id: 'evt_ok', kind: 'request', team: 'team-a', ws: 'ws_a', to_team: 'team-b', corr_id: 'c_ok' }), 4, NOW);
    expect(s.pendingCorrs.has('c_ok')).toBe(true);
    // Response clears it
    applyEnvelopeMutable(s, makeEnv({ id: 'evt_resp_ok', kind: 'response', team: 'team-b', ws: 'ws_b', from: 'pi_b', corr_id: 'c_ok' }), 5, NOW);
    expect(s.pendingCorrs.has('c_ok')).toBe(false);
    // Normal request cleared by hop_limit_exceeded audit event
    applyEnvelopeMutable(s, makeEnv({ id: 'evt_ok2', kind: 'request', team: 'team-a', ws: 'ws_a', to_team: 'team-b', corr_id: 'c_ok2' }), 6, NOW);
    expect(s.pendingCorrs.has('c_ok2')).toBe(true);
    applyEnvelopeMutable(s, makeEnv({ id: 'evt_hop', kind: 'event', state: 'error', team: 'team-b', ws: 'ws_b', corr_id: 'c_ok2', payload: { reason: 'hop_limit_exceeded' } }), 7, NOW);
    expect(s.pendingCorrs.has('c_ok2')).toBe(false);
    // kind=event must never enter pendingCorrs
    applyEnvelopeMutable(s, makeEnv({ id: 'evt_evt', kind: 'event', state: 'working' }), 8, NOW);
    expect(s.pendingCorrs.size).toBe(0);
    // cross-team pending_review artifact must NOT enter pendingCorrs (only non-pending_review artifacts do)
    applyEnvelopeMutable(s, makeEnv({ id: 'evt_art_pending', kind: 'artifact', state: 'pending_review', team: 'team-a', ws: 'ws_a', to_team: 'team-b' }), 9, NOW);
    expect(s.pendingCorrs.size).toBe(0);
  });

  it('older backfill events do not overwrite newer agent timestamps', () => {
    let s = createInitialBusState();
    const recentTs = new Date(NOW - 5_000).toISOString();
    const oldTs = new Date(NOW - 100_000).toISOString();
    // Recent event creates agent with fresh timestamp
    applyEnvelopeMutable(s, makeEnv({ id: 'evt_recent', kind: 'event', state: 'working', from: 'a_recent', ts: recentTs, received_at: recentTs }), 1, NOW);
    expect(s.agents.get('web_ui/a_recent')?.lastSeenAt).toBe(recentTs);
    expect(s.agents.get('web_ui/a_recent')?.state).toBe('working');
    expect(isAgentOnline(s.agents.get('web_ui/a_recent')!, NOW)).toBe(true);
    // Older backfill event should NOT overwrite newer timestamp/state
    applyEnvelopeMutable(s, makeEnv({ id: 'evt_old2', kind: 'event', state: 'idle', from: 'a_recent', ts: oldTs, received_at: oldTs }), 2, NOW);
    expect(s.agents.get('web_ui/a_recent')?.lastSeenAt).toBe(recentTs);
    expect(s.agents.get('web_ui/a_recent')?.state).toBe('working');
    expect(isAgentOnline(s.agents.get('web_ui/a_recent')!, NOW)).toBe(true);
    // Older backfill offline should NOT overwrite newer presence idle
    let s2 = createInitialBusState();
    const presenceTs = new Date(NOW - 2_000).toISOString();
    const serverTs = new Date(NOW).toISOString();
    applyEnvelopeMutable(s2, makeEnv({ id: 'evt_recent2', kind: 'event', state: 'working', from: 'a2', ts: recentTs, received_at: recentTs }), 1, NOW);
    // Presence makes it idle with newer ts
    s2 = mergePresence(s2, { server_ts: serverTs, ttl_seconds: 180, agents: [{ team: 'frontend-squad', ws: 'web_ui', agent: 'a2', state: 'idle', ts: presenceTs }] }, NOW);
    expect(s2.agents.get('web_ui/a2')?.state).toBe('idle');
    expect(isAgentOnline(s2.agents.get('web_ui/a2')!, NOW)).toBe(true);
    // Older offline backfill should NOT overwrite newer idle presence
    applyEnvelopeMutable(s2, makeEnv({ id: 'evt_off_old', kind: 'event', state: 'offline', from: 'a2', ts: oldTs, received_at: oldTs }), 2, NOW);
    expect(s2.agents.get('web_ui/a2')?.state).toBe('idle');
    expect(isAgentOnline(s2.agents.get('web_ui/a2')!, NOW)).toBe(true);
  });

  it('presence idle updates offline agents when presence ts is newer than offline ts', () => {
    let s = createInitialBusState();
    // SSE offline event makes agent offline
    const offlineTs = new Date(NOW - 10_000).toISOString();
    applyEnvelopeMutable(s, makeEnv({ id: 'evt_off', kind: 'event', state: 'offline', from: 'a_off', ts: offlineTs }), 1, NOW);
    expect(s.agents.get('web_ui/a_off')?.state).toBe('offline');
    expect(isAgentOnline(s.agents.get('web_ui/a_off')!, NOW)).toBe(false);
    // Presence says agent is idle with newer ts — should update to online
    const presenceTs = new Date(NOW - 2_000).toISOString();
    const serverTs = new Date(NOW).toISOString();
    s = mergePresence(s, { server_ts: serverTs, ttl_seconds: 180, agents: [{ team: 'frontend-squad', ws: 'web_ui', agent: 'a_off', state: 'idle', ts: presenceTs }] }, NOW);
    expect(s.agents.get('web_ui/a_off')?.state).toBe('idle');
    expect(isAgentOnline(s.agents.get('web_ui/a_off')!, NOW)).toBe(true);
    // But stale presence (older than offline) should NOT update
    let s2 = createInitialBusState();
    applyEnvelopeMutable(s2, makeEnv({ id: 'evt_off2', kind: 'event', state: 'offline', from: 'a_off2', ts: offlineTs, received_at: offlineTs }), 1, NOW);
    const staleTs = new Date(NOW - 20_000).toISOString();
    s2 = mergePresence(s2, { server_ts: serverTs, ttl_seconds: 180, agents: [{ team: 'frontend-squad', ws: 'web_ui', agent: 'a_off2', state: 'idle', ts: staleTs }] }, NOW);
    expect(s2.agents.get('web_ui/a_off2')?.state).toBe('offline');
  });

  it('prunes evicted events from traces and pendingCorrs past maxEvents', () => {
    const cap = 5;
    const s = createInitialBusState();
    applyEnvelopeMutable(
      s,
      makeEnv({ id: 'evt_old', kind: 'request', team: 'team-a', ws: 'ws_a', to_team: 'team-b', trace_id: 'trc_old', corr_id: 'corr_old' }),
      1,
      NOW,
      { maxEvents: cap },
    );
    expect(s.traces.get('trc_old')).toEqual(['evt_old']);
    expect(s.pendingCorrs.has('corr_old')).toBe(true);

    for (let i = 0; i < cap; i++) {
      applyEnvelopeMutable(s, makeEnv({ id: `evt_fill_${i}`, kind: 'event', state: 'idle', team: 'team-a', ws: 'ws_a' }), i + 2, NOW, { maxEvents: cap });
    }
    expect(s.events.size).toBe(cap);
    expect(s.events.has('evt_old')).toBe(false);
    expect(s.traces.has('trc_old')).toBe(false);
    expect(s.pendingCorrs.has('corr_old')).toBe(false);

    // Reusing an evicted request's corr_id on the evicting event must retain the new pending request.
    const s2 = createInitialBusState();
    applyEnvelopeMutable(
      s2,
      makeEnv({ id: 'evt_req_1', kind: 'request', team: 'team-a', ws: 'ws_a', to_team: 'team-b', corr_id: 'corr_reuse' }),
      1,
      NOW,
      { maxEvents: 1 },
    );
    applyEnvelopeMutable(
      s2,
      makeEnv({ id: 'evt_req_2', kind: 'request', team: 'team-a', ws: 'ws_a', to_team: 'team-b', corr_id: 'corr_reuse' }),
      2,
      NOW,
      { maxEvents: 1 },
    );
    expect(s2.events.size).toBe(1);
    expect(s2.pendingCorrs.get('corr_reuse')?.id).toBe('evt_req_2');

    // Non-positive maxEvents clamps to 1 so events/traces/pendingCorrs stay consistent.
    const s3 = createInitialBusState();
    applyEnvelopeMutable(
      s3,
      makeEnv({ id: 'evt_clamp', kind: 'request', team: 'team-a', ws: 'ws_a', to_team: 'team-b', trace_id: 'trc_clamp', corr_id: 'corr_clamp' }),
      1,
      NOW,
      { maxEvents: 0 },
    );
    expect(s3.events.size).toBe(1);
    expect(s3.traces.get('trc_clamp')).toEqual(['evt_clamp']);
    expect(s3.pendingCorrs.get('corr_clamp')?.id).toBe('evt_clamp');
  });
});

describe('reducer bounds', () => {
  const big = { ...DEFAULT_BOUNDS };
  const agent = (ws: string, id: string, state: AgentRecord['state'] = 'idle'): AgentRecord => ({
    key: `${ws}/${id}`, ws, team: ws, id, state, summary: '', stateUpdatedAt: null, lastSeenAt: null,
  });
  const withAgents = (list: AgentRecord[]): BusState => {
    const s = createInitialBusState();
    list.forEach((a) => s.agents.set(a.key, a));
    return s;
  };

  it('has the documented default caps', () => {
    expect(DEFAULT_BOUNDS).toEqual({ agents: 1000, workspaces: 500, reviews: 1000, edges: 2000, crossWs: 500, crossTeam: 500 });
  });

  it('trimBoundedMap evicts preferred entries first, then oldest', () => {
    const m = new Map([['a', 1], ['b', 2], ['c', 3], ['d', 4]]);
    expect(trimBoundedMap(m, 3, (v) => v === 3)).toEqual(['c']);
    expect(trimBoundedMap(m, 1, (v) => v === 99)).toEqual(['a', 'b']);
    expect([...m.keys()]).toEqual(['d']);
  });

  it('returns the same state when under every cap', () => {
    const s = withAgents([agent('w', 'a')]);
    expect(enforceBounds(s)).toBe(s);
  });

  it('evicts offline agents before online ones and prunes their edges', () => {
    const s = withAgents([agent('w', 'old'), agent('w', 'off', 'offline'), agent('w', 'new')]);
    s.edges.set('e1', { key: 'e1', srcKey: 'w/off', dstKey: 'w/new', srcWs: 'w', dstWs: 'w', lastKind: 'request', lastSummary: '', lastTs: '', activeUntil: 0, count: 1 });
    s.edges.set('e2', { key: 'e2', srcKey: 'w/old', dstKey: 'w/new', srcWs: 'w', dstWs: 'w', lastKind: 'request', lastSummary: '', lastTs: '', activeUntil: 0, count: 1 });
    const out = enforceBounds(s, { ...big, agents: 2 });
    expect([...out.agents.keys()]).toEqual(['w/old', 'w/new']);
    expect([...out.edges.keys()]).toEqual(['e2']);
    expect(s.agents.size).toBe(3);
  });

  it('falls back to the oldest agent when none is offline', () => {
    const out = enforceBounds(withAgents([agent('w', 'a'), agent('w', 'b'), agent('w', 'c')]), { ...big, agents: 2 });
    expect([...out.agents.keys()]).toEqual(['w/b', 'w/c']);
  });

  it('evicts unreferenced workspaces first and prunes dangling crossWs', () => {
    const s = withAgents([agent('w_used', 'a')]);
    s.workspaces.set('w_orphan', { ws: 'w_orphan', team: 't' });
    s.workspaces.set('w_used', { ws: 'w_used', team: 't' });
    s.workspaces.set('w_other', { ws: 'w_other', team: 't' });
    s.events.set('e', makeEnv({ id: 'e', ws: 'w_other' }));
    s.crossWs.set('x1', { key: 'x1', fromWs: 'w_orphan', toWs: 'w_used', count: 1, lastTs: '', lastSummary: '', activeUntil: 0 });
    s.crossWs.set('x2', { key: 'x2', fromWs: 'w_used', toWs: 'w_other', count: 1, lastTs: '', lastSummary: '', activeUntil: 0 });
    const out = enforceBounds(s, { ...big, workspaces: 2 });
    expect([...out.workspaces.keys()]).toEqual(['w_used', 'w_other']);
    expect([...out.crossWs.keys()]).toEqual(['x2']);
  });

  it('trims edges, crossWs and crossTeam to their caps (oldest first)', () => {
    const s = createInitialBusState();
    for (const k of ['1', '2', '3']) {
      s.edges.set(k, { key: k, srcKey: 'a', dstKey: 'b', srcWs: 'w', dstWs: 'w', lastKind: 'request', lastSummary: '', lastTs: '', activeUntil: 0, count: 1 });
      s.crossWs.set(k, { key: k, fromWs: 'a', toWs: 'b', count: 1, lastTs: '', lastSummary: '', activeUntil: 0 });
      s.crossTeam.set(k, { key: k, fromTeam: 'a', toTeam: 'b', count: 1, lastTs: '', lastSummary: '', activeUntil: 0 });
    }
    const out = enforceBounds(s, { ...big, edges: 2, crossWs: 1, crossTeam: 2 });
    expect([...out.edges.keys()]).toEqual(['2', '3']);
    expect([...out.crossWs.keys()]).toEqual(['3']);
    expect([...out.crossTeam.keys()]).toEqual(['2', '3']);
  });

  it('mergePresence enforces the default agent and workspace caps', () => {
    const n = DEFAULT_BOUNDS.agents + 5;
    const ts = new Date(NOW - 1000).toISOString();
    const agents: PresenceEntry[] = Array.from({ length: n }, (_, i) => ({ team: 't', ws: `w${i}`, agent: 'a', state: 'idle', summary: '', ts }));
    const out = mergePresence(createInitialBusState(), { server_ts: new Date(NOW).toISOString(), ttl_seconds: 180, agents }, NOW);
    expect(out.agents.size).toBe(DEFAULT_BOUNDS.agents);
    expect(out.agents.has('w0/a')).toBe(false);
    expect(out.agents.has(`w${n - 1}/a`)).toBe(true);
    expect(out.workspaces.size).toBe(DEFAULT_BOUNDS.workspaces);
  });

});

describe('replaceReviews', () => {
  it('prunes drafts missing from the authoritative list', () => {
    let s = replaceReviews(createInitialBusState(), [makeReview('d_keep'), makeReview('d_gone')]);
    s = replaceReviews(s, [makeReview('d_keep')]);
    expect([...s.reviews.keys()]).toEqual(['d_keep']);
  });

  it('re-applies SSE review updates recorded after the fetch started', () => {
    let s = replaceReviews(createInitialBusState(), [makeReview('d1')]);
    s = replaceReviews(s, [makeReview('d1')], [
      { draftId: 'd1', record: { ...makeReview('d1'), status: 'withdrawn', withdrawnBy: 'frontend-agent' } },
      { draftId: 'd_new', record: makeReview('d_new') },
    ]);
    expect(s.reviews.get('d1')?.status).toBe('withdrawn');
    expect(s.reviews.get('d1')?.withdrawnBy).toBe('frontend-agent');
    expect(s.reviews.has('d_new')).toBe(true);
  });

  it('honours an overlay deletion and keeps the review cap', () => {
    const s = replaceReviews(createInitialBusState(), [makeReview('a'), makeReview('b')], [{ draftId: 'a', record: null }], { ...DEFAULT_BOUNDS, reviews: 1 });
    expect([...s.reviews.keys()]).toEqual(['b']);
  });
});

describe('BoardSession', () => {
  it('tracks token epochs and rejects stale review refreshes', () => {
    const session = new BoardSession();
    expect(session.syncToken('tok-a')).toBe(true);
    expect(session.syncToken('tok-a')).toBe(false);
    const epochA = session.currentEpoch();
    const slowA = session.beginReviewRefresh('tok-a')!;
    expect(session.isEpoch(epochA)).toBe(true);

    expect(session.syncToken('tok-b')).toBe(true);
    expect(session.isEpoch(epochA)).toBe(false);
    expect(session.beginReviewRefresh('tok-a')).toBeNull();
    expect(session.isCurrentRefresh(slowA, 'tok-a')).toBe(false);

    const fetchB = session.beginReviewRefresh('tok-b')!;
    expect(session.isCurrentRefresh(fetchB, 'tok-b')).toBe(true);
  });

  it('a slower earlier refresh does not overwrite a newer one', () => {
    const session = new BoardSession();
    session.syncToken('tok');
    const first = session.beginReviewRefresh('tok')!;
    const second = session.beginReviewRefresh('tok')!;
    expect(session.isCurrentRefresh(first, 'tok')).toBe(false);
    expect(session.isCurrentRefresh(second, 'tok')).toBe(true);
  });

  it('keeps mutable review updates that land while a refresh is in flight', () => {
    const session = new BoardSession();
    session.syncToken('tok');
    const handle = session.beginReviewRefresh('tok')!;
    const rec: ReviewRecord = { ...makeReview('d1'), status: 'withdrawn', withdrawnBy: 'x' };
    session.recordReviewChange('d1', rec);
    const overlay = session.reviewOverlaySince(handle);
    expect(overlay).toEqual([{ draftId: 'd1', record: rec }]);
    const state = replaceReviews(createInitialBusState(), [makeReview('d1')], overlay);
    expect(state.reviews.get('d1')?.status).toBe('withdrawn');
  });
});
