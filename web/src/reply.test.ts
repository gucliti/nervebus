import { describe, expect, it } from 'vitest';
import { buildL1Reply, l1ReplyTarget } from './reply';
import type { Envelope } from './types';

describe('l1ReplyTarget', () => {
  it('answers the sender of an agent message with its team and ws', () => {
    const e = { team: 't1', ws: 'w1', from: 'pi_a', kind: 'event', state: 'blocked' } as Envelope;
    expect(l1ReplyTarget(e)).toEqual({ team: 't1', ws: 'w1', agent: 'pi_a' });
  });
  it('answers the addressee of a human message, keeping its team-scoped address', () => {
    const e = {
      team: 't1', ws: 'w1', from: 'human', kind: 'response',
      delivery: 'direct', to_team: 't2', to_ws: 'w2', to: 'pi_b',
    } as Envelope;
    expect(l1ReplyTarget(e)).toEqual({ team: 't2', ws: 'w2', agent: 'pi_b' });
  });
});

describe('buildL1Reply', () => {
  const ev = {
    id: 'evt_1', trace_id: 'trc', corr_id: 'c1', team: 't1', ws: 'w1', from: 'pi_a',
    kind: 'request', hop: 2, max_hops: 5,
  } as Envelope;

  it('is a relay step: parent_id, hop+1, same budget, direct to the sender', () => {
    const r = buildL1Reply(ev, 'go ahead');
    if (!r.ok) throw new Error(r.reason);
    expect(r.envelope).toMatchObject({
      parent_id: 'evt_1', hop: 3, max_hops: 5, trace_id: 'trc', corr_id: 'c1',
      delivery: 'direct', to_team: 't1', to_ws: 'w1', to: 'pi_a', kind: 'response', from: 'human',
    });
  });

  it('prefers the originator reply_to.corr_id, then corr_id, then the event id', () => {
    const withRT = { ...ev, reply_to: { corr_id: 'origin', mode: 'direct' } } as Envelope;
    expect(buildL1Reply(withRT, 'x')).toMatchObject({ envelope: { corr_id: 'origin' } });
    expect(buildL1Reply({ ...ev, corr_id: undefined } as Envelope, 'x')).toMatchObject({ envelope: { corr_id: 'evt_1' } });
  });

  it('defaults to hop 1 and max_hops 8 for an event without a hop budget', () => {
    const r = buildL1Reply({ id: 'e', team: 't', ws: 'w', from: 'a', kind: 'event' } as Envelope, 'x');
    expect(r).toMatchObject({ ok: true, envelope: { hop: 1, max_hops: 8 } });
  });

  it('refuses when hop+1 would reach max_hops, like the bridge gate', () => {
    expect(buildL1Reply({ ...ev, hop: 3 } as Envelope, 'x')).toMatchObject({ ok: true, envelope: { hop: 4 } });
    expect(buildL1Reply({ ...ev, hop: 4 } as Envelope, 'x').ok).toBe(false);
  });
});

