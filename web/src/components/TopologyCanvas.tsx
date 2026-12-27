import React, { useCallback, useEffect, useMemo, useRef, useState, useSyncExternalStore } from 'react';
import {
  applyNodeChanges,
  Background,
  Controls,
  Edge,
  Handle,
  Node,
  NodeChange,
  NodeProps,
  Position,
  ReactFlow,
  useReactFlow,
  XYPosition,
} from '@xyflow/react';
import {
  AlertTriangle,
  Bot,
  Inbox,
  Layers,
  ShieldAlert,
} from 'lucide-react';
import { AgentState, BusState, EdgeFilter, ViewMode } from '../types';
import { edgeFilterKey, TraceHighlight } from '../filters';
import {
  AgentNodeData,
  buildViewGraph,
  GraphBuildOpts,
  PositionLookup,
  WorkspaceNodeData,
} from '../graphBuilder';
import { BidirectionalEdge, BidirectionalEdgeData } from './BidirectionalEdge';
import { GraphStore } from '../graphStore';

const STATE_STYLES: Record<
  AgentState,
  { border: string; badge: string; dot: string }
> = {
  working: {
    border: 'border-sky-400 shadow-sky-200/70',
    badge: 'bg-sky-50 text-sky-700 border-sky-200',
    dot: 'bg-sky-500 animate-pulse',
  },
  idle: {
    border: 'border-slate-300',
    badge: 'bg-slate-100 text-slate-600 border-slate-200',
    dot: 'bg-slate-400',
  },
  done: {
    border: 'border-emerald-400',
    badge: 'bg-emerald-50 text-emerald-700 border-emerald-200',
    dot: 'bg-emerald-500',
  },
  blocked: {
    border: 'border-amber-400 shadow-amber-200/80',
    badge: 'bg-amber-50 text-amber-800 border-amber-300',
    dot: 'bg-amber-500 animate-ping',
  },
  error: {
    border: 'border-rose-400 shadow-rose-200/80',
    badge: 'bg-rose-50 text-rose-700 border-rose-300',
    dot: 'bg-rose-500 animate-pulse',
  },
  offline: {
    border: 'border-slate-200 border-dashed opacity-60',
    badge: 'bg-slate-100 text-slate-400 border-slate-200',
    dot: 'bg-slate-300',
  },
  unknown: {
    border: 'border-slate-200',
    badge: 'bg-slate-100 text-slate-500 border-slate-200',
    dot: 'bg-slate-400',
  },
};

function WorkspaceNode({ data, selected }: NodeProps<Node<WorkspaceNodeData>>) {
  return (
    <div
      className={`min-w-[280px] max-w-[360px] rounded-xl border bg-white p-4 shadow-sm transition ${
        selected
          ? 'border-indigo-500 ring-2 ring-indigo-500/20'
          : 'border-slate-300 hover:border-indigo-400'
      }`}
    >
      <Handle type="target" position={Position.Left} className="!opacity-0 !pointer-events-none" />
      <Handle type="source" position={Position.Right} className="!opacity-0 !pointer-events-none" />
      <div className="flex items-center justify-between gap-2">
        <div className="flex items-center gap-2">
          <Layers className="h-4 w-4 text-indigo-600" />
          <span className="font-mono text-sm font-semibold text-slate-900">
            {data.ws}
          </span>
        </div>
        <span className="rounded-full border border-indigo-200 bg-indigo-50 px-2 py-0.5 text-[11px] font-medium text-indigo-700">
          {data.team}
        </span>
      </div>
      <div className="mt-3 flex flex-wrap items-center gap-2 text-xs">
        <span className="rounded border border-emerald-200 bg-emerald-50 px-2 py-0.5 font-medium text-emerald-700">
          {data.onlineCount}/{data.totalCount} online
        </span>
        {data.blockedCount > 0 && (
          <span className="flex items-center gap-1 rounded border border-amber-200 bg-amber-50 px-2 py-0.5 font-medium text-amber-800">
            <AlertTriangle className="h-3 w-3" />
            {data.blockedCount} blocked/err
          </span>
        )}
        {data.pendingReviews > 0 && (
          <span className="flex items-center gap-1 rounded border border-purple-200 bg-purple-50 px-2 py-0.5 font-medium text-purple-800">
            <ShieldAlert className="h-3 w-3" />
            {data.pendingReviews} review
          </span>
        )}
      </div>
      <button
        type="button"
        onClick={(e) => {
          e.stopPropagation();
          data.onInspect(data.ws);
        }}
        className="nodrag mt-3 w-full rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-1 text-left text-[11px] font-medium text-indigo-700 transition hover:border-indigo-300 hover:bg-indigo-50/70"
      >
        Inspect workspace agents →
      </button>
    </div>
  );
}

function agentCardClasses(data: AgentNodeData, isInbox: boolean, selected?: boolean): string {
  const st = STATE_STYLES[data.state];
  const ext = data.isExternal ? 'border-dashed bg-purple-50/40' : '';
  const dim = !data.online && !isInbox && data.state !== 'offline' ? 'opacity-75' : '';
  const ring = selected ? 'ring-2 ring-sky-500/25' : '';
  return `min-w-[290px] max-w-[360px] rounded-xl border bg-white p-3.5 shadow-sm transition ${st.border} ${ext} ${dim} ${ring}`;
}

function AgentNode({ data, selected }: NodeProps<Node<AgentNodeData>>) {
  const st = STATE_STYLES[data.state];
  const isInbox = Boolean(data.isExternal && data.ws === 'inbox');
  return (
      <div className={agentCardClasses(data, isInbox, selected)}>
      <Handle type="target" position={Position.Left} className="!opacity-0 !pointer-events-none" />
      <Handle type="source" position={Position.Right} className="!opacity-0 !pointer-events-none" />
      <div className="flex items-start justify-between gap-2.5">
        <div className="flex items-center gap-2 min-w-0">
          {data.isExternal ? (
            <Inbox className="h-4 w-4 shrink-0 text-purple-600" />
          ) : (
            <Bot className="h-4 w-4 shrink-0 text-sky-600" />
          )}
          <span
            title={data.id}
            className="break-all font-mono text-sm font-semibold leading-snug text-slate-900"
          >
            {data.id}
          </span>
        </div>
        <div className="flex items-center gap-1.5 shrink-0 pt-0.5">
          <span
            className={`h-2 w-2 rounded-full ${
              data.online ? 'bg-emerald-500' : 'bg-slate-300'
            }`}
            title={data.online ? 'Online (<180s)' : 'Offline / Stale'}
          />
          {isInbox ? (
            <span className="rounded-full border border-purple-200 bg-purple-50 px-2 py-0.5 text-[10px] font-medium uppercase text-purple-700">
              inbox
            </span>
          ) : (
            <span
              className={`rounded-full border px-2 py-0.5 text-[10px] font-medium uppercase ${st.badge}`}
            >
              {data.state}
            </span>
          )}
        </div>
      </div>
      <div className="mt-1.5 flex flex-wrap items-center gap-1.5 text-[11px] text-slate-500">
        <span>{data.team}</span>
        <span>·</span>
        <span className="font-mono">{data.ws}</span>
      </div>
      <p
        title={data.summary}
        className="mt-2 line-clamp-3 min-h-[36px] text-xs leading-relaxed text-slate-600"
      >
        {data.summary || 'No state events yet'}
      </p>
    </div>
  );
}

const nodeTypes = {
  workspace: WorkspaceNode,
  agent: AgentNode,
};

const edgeTypes = {
  bidirectional: BidirectionalEdge,
};

const POSITIONS_STORAGE_KEY = 'msgbus_node_positions_v1';

function loadSavedPositions(): Record<string, XYPosition> {
  try {
    const raw = window.localStorage.getItem(POSITIONS_STORAGE_KEY);
    return raw ? (JSON.parse(raw) as Record<string, XYPosition>) : {};
  } catch {
    return {};
  }
}

interface Props {
  busState: BusState;
  /** BoardStore commit version; forces memo/effect invalidation for in-place maps. */
  version?: number;
  view: ViewMode;
  nowMs: number;
  hideOffline: boolean;
  teamFocus?: string;
  selectedEdge: EdgeFilter | null;
  traceHighlight: TraceHighlight | null;
  onSelectWorkspace: (ws: string) => void;
  onSelectAgent: (agentKey: string) => void;
  onSelectEdge: (filter: EdgeFilter) => void;
}

interface TopologyBuildOpts extends GraphBuildOpts {
  view: ViewMode;
}

// useGraphSnapshot feeds board state into the GraphStore and returns its latest snapshot.
// Selection is applied immediately; the builder itself is coalesced to <=10Hz.
function useGraphSnapshot(buildOpts: TopologyBuildOpts, version: number | undefined) {
  const storeRef = useRef<GraphStore<TopologyBuildOpts> | null>(null);
  if (!storeRef.current) {
    const store = new GraphStore<TopologyBuildOpts>((opts) => buildViewGraph(opts.view, opts), 100);
    store.update(buildOpts);
    storeRef.current = store;
  }
  const graphStore = storeRef.current;
  const graph = useSyncExternalStore(graphStore.subscribe, graphStore.getSnapshot);
  useEffect(() => {
    graphStore.setSelection(buildOpts.selectedEdgeId);
    graphStore.update(buildOpts);
  }, [version, graphStore, buildOpts]);
  return graph;
}

export const TopologyCanvas: React.FC<Props> = (props) => {
  const { busState, version, view, nowMs, hideOffline, teamFocus, selectedEdge, traceHighlight, onSelectWorkspace, onSelectAgent, onSelectEdge } = props;
  const savedPositionsRef = useRef<Record<string, XYPosition>>(loadSavedPositions());
  const viewKey = view.level === 'global' ? 'global' : `ws:${view.ws}`;
  const selectedEdgeId = edgeFilterKey(selectedEdge);

  const getInitialPosition = useCallback<PositionLookup>(
    (nodeId, fallback) => savedPositionsRef.current[`${viewKey}::${nodeId}`] ?? fallback,
    [viewKey],
  );

  const buildOpts = useMemo<TopologyBuildOpts>(
    () => ({
      busState,
      nowMs,
      hideOffline,
      teamFocus,
      getPosition: getInitialPosition,
      onSelectWorkspace,
      onSelectEdge,
      selectedEdgeId,
      traceHL: traceHighlight,
      view,
    }),
    [busState, nowMs, hideOffline, teamFocus, getInitialPosition, onSelectWorkspace, onSelectEdge, selectedEdgeId, traceHighlight, view],
  );
  const graph = useGraphSnapshot(buildOpts, version);

  return (
    <CanvasView
      key={viewKey}
      viewKey={viewKey}
      viewLevel={view.level}
      desiredNodes={graph.nodes}
      edges={graph.edges}
      savedPositionsRef={savedPositionsRef}
      onSelectWorkspace={onSelectWorkspace}
      onSelectAgent={onSelectAgent}
    />
  );
};

interface CanvasViewProps {
  viewKey: string;
  viewLevel: ViewMode['level'];
  desiredNodes: Node[];
  edges: Edge[];
  savedPositionsRef: React.MutableRefObject<Record<string, XYPosition>>;
  onSelectWorkspace: (ws: string) => void;
  onSelectAgent: (agentKey: string) => void;
}

const AutoFitOnPopulate: React.FC<{ nodeCount: number }> = ({ nodeCount }) => {
  const { fitView } = useReactFlow();
  const prevCountRef = useRef(nodeCount);
  useEffect(() => {
    if (prevCountRef.current === 0 && nodeCount > 0) {
      window.setTimeout(() => fitView({ padding: 0.25, duration: 250 }), 60);
    }
    prevCountRef.current = nodeCount;
  }, [nodeCount, fitView]);
  return null;
};

// mergeDesiredNodes keeps each existing node's live state (position, drag) and takes the
// builder's type, data and style.
function mergeDesiredNodes(prev: Node[], desiredNodes: Node[]): Node[] {
  const prevById = new Map(prev.map((n) => [n.id, n]));
  return desiredNodes.map((desired) => {
    const existing = prevById.get(desired.id);
    return existing ? { ...existing, type: desired.type, data: desired.data, style: desired.style } : desired;
  });
}

// persistPositionChanges records dragged node positions and saves them when any changed.
function persistPositionChanges(saved: Record<string, XYPosition>, viewKey: string, changes: NodeChange[]): void {
  let persisted = false;
  for (const ch of changes) {
    if (ch.type === 'position' && ch.position) {
      saved[`${viewKey}::${ch.id}`] = ch.position;
      persisted = true;
    }
  }
  if (!persisted) return;
  try {
    window.localStorage.setItem(POSITIONS_STORAGE_KEY, JSON.stringify(saved));
  } catch (err) {
    // Storage may be full or blocked; positions stay in memory for this session.
    console.warn('msgbus: failed to persist node positions', err);
  }
}

const CanvasView: React.FC<CanvasViewProps> = ({
  viewKey,
  viewLevel,
  desiredNodes,
  edges,
  savedPositionsRef,
  onSelectWorkspace,
  onSelectAgent,
}) => {
  const [nodes, setNodes] = useState<Node[]>(() => desiredNodes);

  useEffect(() => {
    setNodes((prev) => mergeDesiredNodes(prev, desiredNodes));
  }, [desiredNodes]);

  const onNodesChange = useCallback(
    (changes: NodeChange[]) => {
      setNodes((prev) => applyNodeChanges(changes, prev));
      persistPositionChanges(savedPositionsRef.current, viewKey, changes);
    },
    [viewKey, savedPositionsRef],
  );

  return (
    <div className="h-full w-full bg-[#f5f7fa]">
      <ReactFlow
        nodes={nodes}
        edges={edges}
        nodeTypes={nodeTypes}
        edgeTypes={edgeTypes}
        onNodesChange={onNodesChange}
        nodesDraggable
        fitView
        fitViewOptions={{ padding: 0.25 }}
        onNodeClick={(_, node) => {
          if (viewLevel === 'workspace') onSelectAgent(node.id);
        }}
        onNodeDoubleClick={(_, node) => {
          if (viewLevel === 'global') onSelectWorkspace(node.id);
        }}
        onEdgeClick={(_, edge) => {
          (edge.data as BidirectionalEdgeData | undefined)?.onLabelClick?.();
        }}
        proOptions={{ hideAttribution: true }}
      >
        <AutoFitOnPopulate nodeCount={nodes.length} />
        <Background color="#cbd5e1" gap={22} />
        <Controls />
      </ReactFlow>
    </div>
  );
};
