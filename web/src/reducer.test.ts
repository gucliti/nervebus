import { describe, expect, it } from 'vitest';
import {
  applyEnvelope,
  createInitialBusState,
  EDGE_ACTIVE_MS,
  isAgentOnline,
  mergeReviews,
  PRESENCE_TTL_MS,
} from './reducer';
import { Envelope } from './types';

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
});
