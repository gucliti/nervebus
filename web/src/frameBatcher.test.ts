import { afterEach, describe, expect, it, vi } from 'vitest';
import { FrameBatcher } from './frameBatcher';

afterEach(() => {
  vi.useRealTimers();
});

describe('FrameBatcher', () => {
  it('drops the oldest backlog items and reports the gap', () => {
    const flushes: Array<{ items: number[]; dropped: number }> = [];
    const b = new FrameBatcher<number>({ maxHz: 60, maxBacklog: 3, onFlush: (items, dropped) => flushes.push({ items, dropped }) });
    for (let n = 1; n <= 5; n++) b.enqueue(n);
    expect(b.size).toBe(3);
    expect(b.dropped).toBe(2);
    b.flushNow();
    expect(flushes).toEqual([{ items: [3, 4, 5], dropped: 2 }]);
  });

  it('coalesces bursts to the configured maximum frequency', () => {
    vi.useFakeTimers();
    vi.setSystemTime(0);
    const flushes: number[][] = [];
    const b = new FrameBatcher<number>({ maxHz: 10, maxBacklog: 100, onFlush: (items) => flushes.push(items) });
    b.enqueue(1);
    vi.advanceTimersByTime(99);
    expect(flushes).toHaveLength(0);
    b.enqueue(2);
    vi.advanceTimersByTime(1);
    expect(flushes).toEqual([[1, 2]]);
    b.enqueue(3);
    vi.advanceTimersByTime(50);
    expect(flushes).toEqual([[1, 2]]);
    vi.advanceTimersByTime(50);
    expect(flushes).toEqual([[1, 2], [3]]);
    b.stop();
  });

  it('emits a dropped-only gap flush and updates frequency', () => {
    vi.useFakeTimers();
    vi.setSystemTime(0);
    const flushes: Array<{ items: number[]; dropped: number }> = [];
    const b = new FrameBatcher<number>({ maxHz: 10, maxBacklog: 1, onFlush: (items, dropped) => flushes.push({ items, dropped }) });
    b.enqueue(1);
    b.enqueue(2);
    b.flushNow();
    b.setMaxHz(60);
    b.enqueue(3);
    vi.advanceTimersByTime(17);
    expect(flushes[0]).toEqual({ items: [2], dropped: 1 });
    expect(flushes).toHaveLength(2);
    b.stop();
  });
});
