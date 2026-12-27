import { afterEach, describe, expect, it, vi } from 'vitest';
import { Edge, Node } from '@xyflow/react';
import { GraphStore } from './graphStore';

afterEach(() => vi.useRealTimers());

const node = (id: string): Node => ({ id, position: { x: 0, y: 0 }, data: {} });
const edge = (id: string): Edge => ({ id, source: 'a', target: 'b' });

describe('GraphStore', () => {
  it('commits snapshots at most at the graph interval and coalesces updates', () => {
    vi.useFakeTimers();
    vi.setSystemTime(0);
    let calls = 0;
    const store = new GraphStore<{ n: number }>((opts) => {
      calls += 1;
      return { desiredNodes: [node(`n${opts.n}`)], edges: [edge('e1')] };
    }, 100);
    store.update({ n: 1 });
    expect(calls).toBe(1);
    store.update({ n: 2 });
    store.update({ n: 3 });
    vi.advanceTimersByTime(99);
    expect(calls).toBe(1);
    vi.advanceTimersByTime(1);
    expect(calls).toBe(2);
    expect(store.getSnapshot().nodes[0].id).toBe('n3');
    store.stop();
  });

  it('applies selection and positions immediately outside the throttle', () => {
    const store = new GraphStore<{ n: number }>(() => ({ desiredNodes: [node('a')], edges: [edge('e1')] }), 100);
    store.update({ n: 1 });
    store.update({ n: 2 }); // queued, not committed yet
    store.setSelection('e1');
    expect(store.getSnapshot().selectedEdgeId).toBe('e1');
    expect((store.getSnapshot().edges[0] as Edge & { selected?: boolean }).selected).toBe(true);
    store.setPosition('a', { x: 42, y: 7 });
    expect(store.getSnapshot().nodes[0].position).toEqual({ x: 42, y: 7 });
    store.stop();
  });

  it('notifies subscribers on commits', () => {
    const store = new GraphStore<{ n: number }>(() => ({ desiredNodes: [], edges: [] }), 100);
    const seen: number[] = [];
    const unsub = store.subscribe(() => seen.push(store.getSnapshot().version));
    store.update({ n: 1 });
    store.update({ n: 2 });
    store.flushNow();
    expect(seen.length).toBe(2);
    unsub();
    store.stop();
  });
});
