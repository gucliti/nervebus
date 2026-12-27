import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { isSSEAuthStatus, nextReconnect, subscribeStream, StreamStatus } from './api';

describe('nextReconnect', () => {
  it('doubles from 1.5s to a 15s cap', () => {
    let prev = 1500;
    const delays: number[] = [];
    for (let i = 0; i < 6; i++) {
      const s = nextReconnect(prev, 0);
      delays.push(s.delay);
      prev = s.next;
    }
    expect(delays).toEqual([1500, 3000, 6000, 12000, 15000, 15000]);
  });

  it('resets after a connection of 5s or more only', () => {
    expect(nextReconnect(12000, 5000).delay).toBe(1500);
    expect(nextReconnect(12000, 4999).delay).toBe(12000);
  });
});

describe('isSSEAuthStatus', () => {
  it('flags only 401 and 403', () => {
    expect([401, 403].every(isSSEAuthStatus)).toBe(true);
    expect([200, 400, 404, 429, 500, 503].some(isSSEAuthStatus)).toBe(false);
  });
});

describe('subscribeStream fetch loop', () => {
  const calls: { url: string; headers: Record<string, string> }[] = [];
  let statuses: StreamStatus[];

  const respond = (queue: Array<number | 'stream'>) => {
    vi.stubGlobal('fetch', vi.fn(async (url: string, init: { headers: Record<string, string> }) => {
      calls.push({ url, headers: init.headers });
      const next = queue.shift() ?? 500;
      if (next === 'stream') {
        const body = new ReadableStream<Uint8Array>({
          start(c) {
            c.enqueue(new TextEncoder().encode('id: 7\nevent: msg\ndata: {"id":"evt_7"}\n\n'));
            c.close();
          },
        });
        return { status: 200, ok: true, body };
      }
      return { status: next, ok: next < 300, body: null };
    }));
  };

  beforeEach(() => {
    vi.useFakeTimers();
    calls.length = 0;
    statuses = [];
  });
  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  const start = (token?: string) =>
    subscribeStream({ token, onMessage: () => {}, onStatus: (s) => statuses.push(s) });

  it('no-auth sends no Authorization header and retries a non-200', async () => {
    respond([503, 'stream']);
    const stop = start();
    await vi.advanceTimersByTimeAsync(0);
    expect(calls[0].headers.Authorization).toBeUndefined();
    expect(calls[0].url).toBe('/api/stream?last_n=200');
    await vi.advanceTimersByTimeAsync(1500);
    expect(calls).toHaveLength(2);
    expect(statuses).not.toContain('auth_error');
    stop();
  });

  it('token sends Bearer; 401 and 403 stop with auth_error', async () => {
    for (const code of [401, 403]) {
      calls.length = 0;
      statuses = [];
      respond([code]);
      const stop = start('tok');
      await vi.advanceTimersByTimeAsync(0);
      expect(calls[0].headers.Authorization).toBe('Bearer tok');
      await vi.advanceTimersByTimeAsync(60000);
      expect(calls).toHaveLength(1);
      expect(statuses[statuses.length - 1]).toBe('auth_error');
      stop();
    }
  });

  it('reconnect resumes with Last-Event-ID and backs off 1.5s then 3s', async () => {
    respond(['stream', 500, 500, 'stream']);
    const stop = start();
    await vi.advanceTimersByTimeAsync(0);
    expect(calls).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(1499);
    expect(calls).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(1);
    expect(calls).toHaveLength(2);
    expect(calls[1].headers['Last-Event-ID']).toBe('7');
    expect(calls[1].url).toBe('/api/stream');
    await vi.advanceTimersByTimeAsync(2999);
    expect(calls).toHaveLength(2);
    await vi.advanceTimersByTimeAsync(1);
    expect(calls).toHaveLength(3);
    stop();
  });
});
