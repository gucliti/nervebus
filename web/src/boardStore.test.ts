import { afterEach, describe, expect, it, vi } from 'vitest';
import { BoardStore } from './boardStore';
import { Envelope } from './types';
import { HistoryPage } from './historyClient';

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

function env(id: string, from = 'a', seq?: number, ws = 'w'): Envelope {
  return { id, ts: '2026-12-25T12:00:00.000Z', ws, team: 'team', from, kind: 'event', state: 'working', summary: id, seq };
}

function page(events: Envelope[], extra: Partial<HistoryPage> = {}): HistoryPage {
  return {
    events,
    windowFirstSeq: 1,
    windowLastSeq: 10,
    hasMore: false,
    truncated: false,
    ...extra,
  };
}

describe('BoardStore', () => {
  it('mutates in place and publishes a versioned snapshot', () => {
    const store = new BoardStore();
    const before = store.getSnapshot();
    store.ingest(env('e1'), 1);
    expect(store.getSnapshot().version).toBe(0);
    store.flush();
    const after = store.getSnapshot();
    expect(after.version).toBe(1);
    expect(after.state).not.toBe(before.state);
    expect(after.state.agents).toBe(before.state.agents);
    expect(after.state.events.get('e1')?.id).toBe('e1');
  });

  it('dedupes by seq and id and keeps a 2k event ring with newest-200 display', () => {
    const store = new BoardStore();
    store.ingest(env('e1'), 1);
    store.ingest(env('e1'), 2);
    store.ingest(env('e1-other'), 1);
    store.flush();
    expect(store.state.events.size).toBe(1);
    for (let i = 2; i <= 2105; i++) store.ingest(env(`e${i}`), i);
    store.flush();
    expect(store.state.events.size).toBe(2000);
    expect(store.state.eventOrder.length).toBe(2000);
    const visible = store.visibleEvents();
    expect(visible.length).toBe(200);
    expect(visible[visible.length - 1].id).toBe('e2105');
    expect(store.state.events.has('e1')).toBe(false);
  });

  it('bounds dedupe sets after more than 50k live events while preserving recent dedupe', () => {
    const store = new BoardStore({ maxBacklog: 60_000 });
    for (let i = 1; i <= 55_000; i++) store.ingest(env(`bulk_${i}`), i);
    store.flush();
    const snap = store.getSnapshot();
    expect(snap.dropped).toBe(0);
    expect(snap.dedupeIds).toBe(50_000);
    expect(snap.dedupeSeqs).toBe(50_000);
    expect(store.state.events.size).toBe(2000);
    const before = snap.version;
    store.ingest(env('bulk_55000'), 55_000);
    store.flush();
    expect(store.getSnapshot().version).toBe(before);
  });

  it('tracks dropped batches and history truncation for the gap indicator', () => {
    const store = new BoardStore({ maxBacklog: 2 });
    store.ingest(env('e1'), 1);
    store.ingest(env('e2'), 2);
    store.ingest(env('e3'), 3);
    store.flush();
    expect(store.getSnapshot().dropped).toBe(1);
    expect(store.getSnapshot().state.events.size).toBe(2);
    store.applyHistoryPage(page([env('old', 'a', 0)], { truncated: true, hasMore: true }));
    expect(store.getSnapshot().historyTruncated).toBe(true);
    expect(store.getSnapshot().hasOlder).toBe(true);
  });

  it('applies initial history then backfills old graph state without retaining events', async () => {
    const store = new BoardStore();
    const newest = page(
      [env('new-8', 'new-agent', 8), env('new-9', 'new-agent', 9), env('new-10', 'new-agent', 10)],
      { windowFirstSeq: 1, windowLastSeq: 10, hasMore: true },
    );
    store.applyHistoryPage(newest, true);
    expect(store.state.events.size).toBe(3);

    const old = page(
      Array.from({ length: 7 }, (_, i) => env(`old-${i + 1}`, 'old-agent', i + 1)),
      { windowFirstSeq: 1, windowLastSeq: 10, hasMore: false },
    );
    const fetchMock = vi.fn(async (_url: string) => ({ ok: true, json: async () => ({
      events: old.events,
      window_first_seq: old.windowFirstSeq,
      window_last_seq: old.windowLastSeq,
      has_more: old.hasMore,
      truncated: old.truncated,
    }) }));
    vi.stubGlobal('fetch', fetchMock);
    const result = await store.backfill(undefined, { limit: 500 });
    expect(result.pages).toBe(1);
    expect(fetchMock.mock.calls[0][0]).toContain('since_seq=0');
    expect(store.state.agents.has('w/new-agent')).toBe(true);
    expect(store.state.agents.has('w/old-agent')).toBe(true);
    expect(store.state.events.size).toBe(3); // old backfill events were not retained
    expect(store.visibleEvents().map((e) => e.id)).toEqual(['new-8', 'new-9', 'new-10']);
  });

  it('loads older event pages with before_seq and keeps ascending order', async () => {
    const store = new BoardStore();
    store.applyHistoryPage(page([env('e8', 'a', 8), env('e9', 'a', 9), env('e10', 'a', 10)], { hasMore: true }), true);
    const older = page([env('e6', 'a', 6), env('e7', 'a', 7)], { hasMore: false });
    const fetchMock = vi.fn(async (_url: string) => ({ ok: true, json: async () => ({
      events: older.events,
      window_first_seq: older.windowFirstSeq,
      window_last_seq: older.windowLastSeq,
      has_more: older.hasMore,
      truncated: older.truncated,
    }) }));
    vi.stubGlobal('fetch', fetchMock);
    const loaded = await store.loadOlder(undefined, 200);
    expect(loaded?.events.length).toBe(2);
    expect(fetchMock.mock.calls[0][0]).toContain('before_seq=8');
    expect(store.state.eventOrder).toEqual(['e6', 'e7', 'e8', 'e9', 'e10']);
  });

  it('applies tier2 at 10Hz', () => {
    vi.useFakeTimers();
    vi.setSystemTime(0);
    const store = new BoardStore();
    store.setTier(2);
    const base = store.getSnapshot().version;
    store.ingest(env('e1'), 1);
    vi.advanceTimersByTime(99);
    expect(store.getSnapshot().version).toBe(base);
    vi.advanceTimersByTime(1);
    expect(store.getSnapshot().version).toBe(base + 1);
    expect(store.getSnapshot().tier).toBe(2);
    store.dispose();
  });
});
