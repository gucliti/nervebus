import { describe, expect, it, vi } from 'vitest';
import { DeliveryController, DeliveryFetch, DeliveryLookup, DeliveryReceipt, describeReceipt, hasDelivery } from './deliveryController';

const receipt = (extra: Partial<DeliveryReceipt> = {}): DeliveryReceipt => ({
  id: 'evt_1', seq: 7, delivery: 'queue', ack_model: 'hub_ack', status: 'owned', basis: 'ledger',
  owner: { team: 't', ws: 'w', agent: 'a' }, target: null, redacted: false, observed_at: '2026-01-01T00:00:00Z', ...extra,
});
const mailEvent = (extra: Record<string, unknown> = {}) => ({ id: 'evt_1', kind: 'request' as const, delivery: 'queue' as const, state: undefined, ...extra });

// A lookup whose answers the test settles by hand, in any order.
function manual() {
  const calls: Array<{ id: string; token?: string; signal: AbortSignal; settle: (r: DeliveryFetch) => void }> = [];
  const lookup: DeliveryLookup = (id, token, signal) =>
    new Promise((resolve) => calls.push({ id, token, signal, settle: resolve }));
  return { calls, lookup };
}
const flush = () => new Promise((r) => setTimeout(r, 0));

describe('hasDelivery', () => {
  it('hides heartbeats, review drafts and bridges without delivery_v1', () => {
    expect(hasDelivery({ kind: 'request' }, true)).toBe(true);
    expect(hasDelivery({ kind: 'event' }, true)).toBe(false);
    expect(hasDelivery({ kind: 'artifact', state: 'pending_review' }, true)).toBe(false);
    expect(hasDelivery({ kind: 'request' }, false)).toBe(false);
  });
});

describe('DeliveryController', () => {
  it.each([
    ['event', mailEvent({ kind: 'event' }), true],
    ['pending_review', mailEvent({ kind: 'artifact', state: 'pending_review' }), true],
    ['no capability', mailEvent(), false],
  ])('%s: hidden and no request', async (_n, event, enabled) => {
    const h = manual();
    const c = new DeliveryController(event, 'tok', enabled, h.lookup);
    c.start();
    await c.refresh();
    expect(c.getView().phase).toBe('hidden');
    expect(h.calls).toHaveLength(0);
  });

  it('shows broadcast as no_ack straight from the envelope, with no request', async () => {
    const h = manual();
    const c = new DeliveryController(mailEvent({ delivery: 'broadcast' }), 'tok', true, h.lookup);
    c.start();
    await c.refresh();
    expect(c.getView().phase).toBe('broadcast');
    expect(h.calls).toHaveLength(0);
  });

  it('fetches once on start with the token and shows the receipt; no polling', async () => {
    const h = manual();
    const c = new DeliveryController(mailEvent(), 'tok', true, h.lookup);
    expect(c.getView().phase).toBe('loading');
    c.start();
    expect(h.calls).toHaveLength(1);
    expect(h.calls[0]).toMatchObject({ id: 'evt_1', token: 'tok' });
    h.calls[0].settle({ kind: 'ok', receipt: receipt() });
    await flush();
    expect(c.getView()).toMatchObject({ phase: 'ready' });
    await new Promise((r) => setTimeout(r, 50));
    expect(h.calls).toHaveLength(1);
  });

  it('refresh cancels the request in flight and discards its late answer', async () => {
    const h = manual();
    const c = new DeliveryController(mailEvent(), 'tok', true, h.lookup);
    c.start();
    void c.refresh();
    expect(h.calls).toHaveLength(2);
    expect(h.calls[0].signal.aborted).toBe(true);
    h.calls[1].settle({ kind: 'ok', receipt: receipt({ status: 'acked' }) });
    await flush();
    h.calls[0].settle({ kind: 'ok', receipt: receipt({ status: 'owned' }) }); // stale, lands last
    await flush();
    expect(c.getView()).toMatchObject({ phase: 'ready', receipt: { status: 'acked' } });
  });

  it('stop aborts and drops the answer; start works again (StrictMode replay)', async () => {
    const h = manual();
    const c = new DeliveryController(mailEvent(), 'tok', true, h.lookup);
    const seen = vi.fn();
    c.subscribe(seen);
    c.start();
    c.stop();
    expect(h.calls[0].signal.aborted).toBe(true);
    h.calls[0].settle({ kind: 'ok', receipt: receipt() });
    await flush();
    expect(c.getView().phase).toBe('loading');
    c.start();
    h.calls[1].settle({ kind: 'ok', receipt: receipt() });
    await flush();
    expect(c.getView().phase).toBe('ready');
  });

  it('maps 403/404 to unavailable and other failures to an error with Refresh possible', async () => {
    const h = manual();
    const c = new DeliveryController(mailEvent(), 'tok', true, h.lookup);
    c.start();
    h.calls[0].settle({ kind: 'unavailable' });
    await flush();
    expect(c.getView().phase).toBe('unavailable');
    void c.refresh();
    h.calls[1].settle({ kind: 'error', message: 'HTTP 503' });
    await flush();
    expect(c.getView()).toEqual({ phase: 'error', message: 'HTTP 503' });
  });
});

describe('describeReceipt', () => {
  it('names status, scoped owner, hidden owner, target and in-flight attempts', () => {
    expect(describeReceipt(receipt({ live: { in_flight: true, attempts: 2 } }))).toBe('owned · owner t/w/a · in flight, attempt 2 · basis ledger');
    expect(describeReceipt(receipt({ owner: null, redacted: true }))).toContain('owner hidden');
    expect(describeReceipt(receipt({ delivery: 'direct', status: 'unacked', owner: null, target: { team: 't', ws: 'w', agent: 'b' } }))).toContain('target t/w/b');
  });
});
