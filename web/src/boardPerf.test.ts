import { afterEach, describe, expect, it, vi } from 'vitest';
import { BoardStore } from './boardStore';
import { Envelope } from './types';

const env = (globalThis as { process?: { env?: Record<string, string | undefined> } }).process?.env ?? {};
const runPerf = env.MSGBUS_PERF === '1';

afterEach(() => {
  vi.useRealTimers();
});

function pct(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * p))];
}

function simulate(tier: 1 | 2, agents: number, rate: number, seconds: number): { store: BoardStore; latencies: number[]; commits: number } {
  vi.useFakeTimers();
  vi.setSystemTime(0);
  const store = new BoardStore({ tier });
  const inflight = new Map<string, number>();
  const latencies: number[] = [];
  let seq = 0;
  let commits = 0;
  const unsub = store.subscribe(() => {
    commits += 1;
  });
  const perTick = Math.max(1, Math.round((rate * 5) / 1000));
  for (let tick = 0; tick < (seconds * 1000) / 5; tick++) {
    for (let j = 0; j < perTick; j++) {
      seq += 1;
      const id = `perf_${seq}`;
      const ev: Envelope = {
        id,
        ts: new Date().toISOString(),
        ws: `ws_${seq % Math.max(1, Math.min(agents, 500))}`,
        team: `team_${seq % Math.max(1, Math.min(agents, 500))}`,
        from: `agent_${seq % agents}`,
        kind: 'event',
        state: 'working',
        summary: id,
        seq,
      };
      store.ingest(ev, seq);
      inflight.set(id, Date.now());
    }
    vi.advanceTimersByTime(5);
    for (const [id, at] of inflight) {
      if (store.state.events.has(id)) {
        latencies.push(Date.now() - at);
        inflight.delete(id);
      }
    }
  }
  vi.advanceTimersByTime(250);
  for (const [id, at] of inflight) {
    if (store.state.events.has(id)) {
      latencies.push(Date.now() - at);
      inflight.delete(id);
    }
  }
  unsub();
  latencies.sort((a, b) => a - b);
  return { store, latencies, commits };
}

// Store-only proxy: fake timers measure BoardStore/FrameBatcher commit behavior, NOT
// React/browser frame paint. Real-browser evidence is the external harness in
// msgbus-artifacts/2026-12-25-w4/browser-perf.mjs (kept outside the repo).
describe.skipIf(!runPerf)('BoardStore store-only proxy (MSGBUS_PERF=1, opt-in, bounded; no React/browser frames)', () => {
  it('Tier1: 500 agents / 200 ev/s / 60s ingest, 60Hz commits, p95<=50ms p99<=100ms', () => {
    const { store, latencies, commits } = simulate(1, 500, 200, 60);
    expect(store.getSnapshot().dropped).toBe(0);
    expect(store.state.agents.size).toBe(500);
    expect(latencies.length).toBe(12_000);
    expect(pct(latencies, 0.95)).toBeLessThanOrEqual(50);
    expect(pct(latencies, 0.99)).toBeLessThanOrEqual(100);
    expect(commits).toBeLessThanOrEqual(60 * 60 + 2);
    store.dispose();
  });

  it('Tier2: 2000 ev/s / 5s, 10Hz commits, 2k tail, no freeze; burst drops oldest with gap', () => {
    const { store, commits } = simulate(2, 500, 2000, 5);
    expect(store.getSnapshot().dropped).toBe(0);
    expect(store.state.events.size).toBe(2000);
    expect(commits).toBeLessThanOrEqual(10 * 5 + 3);
    store.dispose();

    const burst = new BoardStore({ tier: 2 });
    for (let i = 1; i <= 22_000; i++) {
      burst.ingest({
        id: `burst_${i}`,
        ts: new Date().toISOString(),
        ws: 'w',
        team: 't',
        from: `a${i % 500}`,
        kind: 'event',
        state: 'working',
        summary: 'burst',
      }, i);
    }
    burst.flush();
    expect(burst.getSnapshot().dropped).toBe(2_000);
    expect(burst.state.events.size).toBe(2000);
    burst.dispose();
  });
});
