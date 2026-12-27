import { Edge, Node, XYPosition } from '@xyflow/react';

export interface GraphSnapshot {
  nodes: Node[];
  edges: Edge[];
  selectedEdgeId: string;
  version: number;
}

export type GraphBuilder<O> = (opts: O) => { desiredNodes: Node[]; edges: Edge[] };

/**
 * Owns the React Flow snapshot. The builder runs at most every intervalMs (10Hz by
 * default), never once per incoming event. Edge selection and node drag positions are
 * applied to the current snapshot immediately, outside the rebuild throttle.
 */
export class GraphStore<O> {
  private snapshot: GraphSnapshot | null = null;
  private pending: O | null = null;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private listeners = new Set<() => void>();
  private selectedEdgeId = '';
  private version = 0;

  constructor(
    private readonly builder: GraphBuilder<O>,
    private readonly intervalMs = 100,
  ) {}

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };

  getSnapshot = (): GraphSnapshot => {
    if (!this.snapshot) {
      this.snapshot = { nodes: [], edges: [], selectedEdgeId: this.selectedEdgeId, version: 0 };
    }
    return this.snapshot;
  };

  /** Queue a graph input change. The first call builds immediately; later calls coalesce. */
  update(opts: O): void {
    this.pending = opts;
    if (!this.snapshot) {
      this.commit();
      return;
    }
    if (this.timer !== null) return;
    this.timer = setTimeout(() => {
      this.timer = null;
      if (this.pending) this.commit();
    }, this.intervalMs);
  }

  /** Apply selection immediately without waiting for the next graph snapshot. */
  setSelection(selectedEdgeId: string): void {
    // TopologyCanvas calls this on every BoardStore commit; keep the existing snapshot
    // and avoid a React Flow re-render when the selected edge did not change.
    if (this.snapshot && selectedEdgeId === this.selectedEdgeId) return;
    this.selectedEdgeId = selectedEdgeId;
    const cur = this.getSnapshot();
    const edges = cur.edges.map((edge) => {
      if (edge.id === selectedEdgeId) {
        return { ...edge, selected: true };
      }
      if ((edge as Edge & { selected?: boolean }).selected) {
        return { ...edge, selected: false };
      }
      return edge;
    });
    this.snapshot = { ...cur, edges, selectedEdgeId, version: this.version + 1 };
    this.version += 1;
    this.emit();
  }

  /** Apply a node drag position immediately; the next snapshot preserves it by id. */
  setPosition(nodeId: string, position: XYPosition): void {
    const cur = this.getSnapshot();
    const nodes = cur.nodes.map((node) =>
      node.id === nodeId ? { ...node, position: { ...node.position, ...position } } : node,
    );
    this.snapshot = { ...cur, nodes, version: this.version + 1 };
    this.version += 1;
    this.emit();
  }

  flushNow(): void {
    if (this.timer !== null) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    if (this.pending) this.commit();
  }

  stop(): void {
    if (this.timer !== null) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    this.listeners.clear();
  }

  private commit(): void {
    if (!this.pending) return;
    const { desiredNodes, edges } = this.builder(this.pending);
    this.snapshot = {
      nodes: desiredNodes,
      edges: edges.map((edge) => ({
        ...edge,
        selected: edge.id === this.selectedEdgeId || Boolean((edge as Edge & { selected?: boolean }).selected),
      })),
      selectedEdgeId: this.selectedEdgeId,
      version: this.version + 1,
    };
    this.version += 1;
    this.emit();
  }

  private emit(): void {
    for (const listener of this.listeners) listener();
  }
}
