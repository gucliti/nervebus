import { afterEach, describe, expect, it, vi } from 'vitest';
import { beforeCursor, fetchHistory, historyQueryString, sinceCursor, HistoryPage } from './historyClient';

afterEach(() => vi.unstubAllGlobals());

describe('historyClient', () => {
  it('builds exclusive cursors and rejects both directions', () => {
    expect(historyQueryString({ sinceSeq: 10, limit: 50 })).toBe('?since_seq=10&limit=50');
    expect(historyQueryString({ beforeSeq: 20, team: 'team-a' })).toBe('?before_seq=20&team=team-a');
    expect(() => historyQueryString({ sinceSeq: 1, beforeSeq: 2 })).toThrow();
  });

  it('maps the wire response and sends auth', async () => {
    const fetchMock = vi.fn(async () => ({
      ok: true,
      json: async () => ({
        events: [{ id: 'e1', seq: 11, ts: 't', ws: 'w', from: 'a', kind: 'event' }],
        window_first_seq: 1,
        window_last_seq: 20,
        has_more: true,
        truncated: false,
      }),
    }));
    vi.stubGlobal('fetch', fetchMock);
    const page = await fetchHistory({ beforeSeq: 20, limit: 1 }, 'tok');
    expect(fetchMock).toHaveBeenCalledWith('/api/history?before_seq=20&limit=1', { headers: { Authorization: 'Bearer tok' } });
    expect(page.windowFirstSeq).toBe(1);
    expect(page.windowLastSeq).toBe(20);
    expect(page.hasMore).toBe(true);
    expect(page.events[0].seq).toBe(11);
    expect(beforeCursor(page)).toBe(11);
    expect(sinceCursor(page)).toBe(11);
  });

  it('throws the server error message', async () => {
    vi.stubGlobal('fetch', vi.fn(async () => ({ ok: false, status: 400, json: async () => ({ error: 'bad limit' }) })));
    await expect(fetchHistory({ limit: 0 })).rejects.toThrow('bad limit');
  });

  it('cursor helpers ignore pages with no seq', () => {
    const page: HistoryPage = { events: [{ id: 'e', ts: 't', ws: 'w', from: 'a', kind: 'event' }], windowFirstSeq: 0, windowLastSeq: 0, hasMore: false, truncated: false };
    expect(beforeCursor(page)).toBeUndefined();
    expect(sinceCursor(page)).toBeUndefined();
  });
});
