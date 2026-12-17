import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  applyNodeChanges,
  Background,
  Controls,
  Edge,
  Handle,
  MarkerType,
  Node,
  NodeChange,
  NodeProps,
  Position,
  ReactFlow,
  XYPosition,
} from '@xyflow/react';
import {
  AlertTriangle,
  Bot,
  Inbox,
  Layers,
  ShieldAlert,
} from 'lucide-react';
import { AgentRecord, AgentState, BusState, ViewMode } from '../types';
import { isAgentOnline } from '../reducer';
import {
  BidirectionalEdge,
  BidirectionalEdgeData,
} from './BidirectionalEdge';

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
  unknown: {
    border: 'border-slate-200',
    badge: 'bg-slate-100 text-slate-500 border-slate-200',
    dot: 'bg-slate-400',
  },
};

type WorkspaceNodeData = {
  ws: string;
  team: string;
  onlineCount: number;
  totalCount: number;
  blockedCount: number;
  pendingReviews: number;
  onInspect: (ws: string) => void;
};

type AgentNodeData = {
  agentKey: string;
  id: string;
  ws: string;
  team: string;
  state: AgentState;
  summary: string;
  online: boolean;
  isExternal?: boolean;
};

type PositionLookup = (nodeId: string, fallback: XYPosition) => XYPosition;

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

function AgentNode({ data, selected }: NodeProps<Node<AgentNodeData>>) {
  const st = STATE_STYLES[data.state];
  const isInbox = Boolean(data.isExternal && data.ws === 'inbox');
  return (
    <div
      className={`min-w-[290px] max-w-[360px] rounded-xl border bg-white p-3.5 shadow-sm transition ${st.border} ${
        data.isExternal ? 'border-dashed bg-purple-50/40' : ''
      } ${selected ? 'ring-2 ring-sky-500/25' : ''}`}
    >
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
            title={data.online ? 'Online (<120s)' : 'Offline / Stale'}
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

function buildGlobalGraph(
  busState: BusState,
  nowMs: number,
  getPosition: PositionLookup,
  onSelectWorkspace: (ws: string) => void,
): { desiredNodes: Node[]; edges: Edge[] } {
  const allAgents = Array.from(busState.agents.values());
  const allReviews = Array.from(busState.reviews.values());

  const desiredNodes: Node[] = Array.from(busState.workspaces.values()).map((entry, idx) => {
    const wsAgents = allAgents.filter((a) => a.ws === entry.ws);
    return {
      id: entry.ws,
      type: 'workspace',
      position: getPosition(entry.ws, {
        x: 80 + (idx % 3) * 420,
        y: 120 + Math.floor(idx / 3) * 240,
      }),
      data: {
        ws: entry.ws,
        team: entry.team,
        onlineCount: wsAgents.filter((a) => isAgentOnline(a, nowMs)).length,
        totalCount: wsAgents.length,
        blockedCount: wsAgents.filter((a) => a.state === 'blocked' || a.state === 'error').length,
        pendingReviews: allReviews.filter((r) => r.status === 'pending' && r.draft.ws === entry.ws).length,
        onInspect: onSelectWorkspace,
      } satisfies WorkspaceNodeData,
    };
  });

  const edges: Edge[] = Array.from(busState.crossWs.values()).map((rec) => {
    const active = rec.activeUntil > nowMs;
    const stroke = active ? '#9333ea' : '#6366f1';
    return {
      id: `xws-${rec.key}`,
      type: 'bidirectional',
      source: rec.fromWs,
      target: rec.toWs,
      animated: active,
      data: {
        bidirectional: busState.crossWs.has(`${rec.toWs}->${rec.fromWs}`),
        label: `${rec.count} msg${rec.count > 1 ? 's' : ''}`,
        labelColor: active ? '#6b21a8' : '#3730a3',
        labelBg: 'rgba(255, 255, 255, 0.96)',
      } satisfies BidirectionalEdgeData,
      style: { stroke, strokeWidth: active ? 3 : 2 },
      markerEnd: { type: MarkerType.ArrowClosed, color: stroke },
    };
  });

  return { desiredNodes, edges };
}

function makeAgentNode(
  agent: AgentRecord,
  position: XYPosition,
  nowMs: number,
  isExternal = false,
): Node {
  return {
    id: agent.key,
    type: 'agent',
    position,
    data: {
      agentKey: agent.key,
      id: agent.id,
      ws: agent.ws,
      team: agent.team,
      state: agent.state,
      summary: agent.summary,
      online: isAgentOnline(agent, nowMs),
      isExternal,
    } satisfies AgentNodeData,
  };
}

interface WorkspaceGraphCtx {
  busState: BusState;
  targetWs: string;
  nowMs: number;
  getPosition: PositionLookup;
  externalNodes: Map<string, Node>;
  edges: Edge[];
}

function ensureExternalPeer(ctx: WorkspaceGraphCtx, localSet: Set<string>, peerKey: string) {
  if (localSet.has(peerKey) || ctx.externalNodes.has(peerKey)) return;
  const peer = ctx.busState.agents.get(peerKey);
  const pos = ctx.getPosition(peerKey, { x: 920, y: 80 + ctx.externalNodes.size * 240 });
  ctx.externalNodes.set(
    peerKey,
    peer
      ? makeAgentNode(peer, pos, ctx.nowMs, true)
      : {
          id: peerKey,
          type: 'agent',
          position: pos,
          data: {
            agentKey: peerKey,
            id: peerKey.split('/')[1],
            ws: peerKey.split('/')[0],
            team: 'external',
            state: 'unknown',
            summary: 'External workspace peer',
            online: false,
            isExternal: true,
          } satisfies AgentNodeData,
        },
  );
}

function appendExternalPeersAndEdges(ctx: WorkspaceGraphCtx, localSet: Set<string>) {
  for (const edge of ctx.busState.edges.values()) {
    if (edge.srcWs !== ctx.targetWs && edge.dstWs !== ctx.targetWs) continue;
    ensureExternalPeer(ctx, localSet, edge.srcKey);
    ensureExternalPeer(ctx, localSet, edge.dstKey);

    const active = edge.activeUntil > ctx.nowMs;
    ctx.edges.push({
      id: edge.key,
      type: 'bidirectional',
      source: edge.srcKey,
      target: edge.dstKey,
      animated: active,
      data: {
        bidirectional: ctx.busState.edges.has(`${edge.dstKey}->${edge.srcKey}`),
        label: `${edge.lastKind} (${edge.count})`,
        labelColor: active ? '#0369a1' : '#334155',
        labelBg: 'rgba(255, 255, 255, 0.96)',
      } satisfies BidirectionalEdgeData,
      style: { stroke: active ? '#0284c7' : '#94a3b8', strokeWidth: active ? 2.5 : 1.75 },
      markerEnd: { type: MarkerType.ArrowClosed, color: active ? '#0284c7' : '#64748b' },
    });
  }
}

function appendCrossTeamInboxEdges(ctx: WorkspaceGraphCtx, localAgents: AgentRecord[]) {
  const teamOfWs = ctx.busState.workspaces.get(ctx.targetWs)?.team;
  if (!teamOfWs) return;

  for (const ct of ctx.busState.crossTeam.values()) {
    if (ct.fromTeam !== teamOfWs) continue;
    const inboxNodeId = `inbox/${ct.toTeam}`;
    if (!ctx.externalNodes.has(inboxNodeId)) {
      ctx.externalNodes.set(inboxNodeId, {
        id: inboxNodeId,
        type: 'agent',
        position: ctx.getPosition(inboxNodeId, { x: 920, y: 80 + ctx.externalNodes.size * 240 }),
        data: {
          agentKey: inboxNodeId,
          id: `inbox:${ct.toTeam}`,
          ws: 'inbox',
          team: ct.toTeam,
          state: 'idle',
          summary: ct.lastSummary || `Cross-team durable inbox (${ct.count} msgs)`,
          online: true,
          isExternal: true,
        } satisfies AgentNodeData,
      });
    }
    const sender = localAgents[0];
    if (!sender) continue;
    const active = ct.activeUntil > ctx.nowMs;
    ctx.edges.push({
      id: `ct-${ct.key}`,
      type: 'bidirectional',
      source: sender.key,
      target: inboxNodeId,
      animated: active,
      data: {
        bidirectional: false,
        label: `to_team (${ct.count})`,
        labelColor: '#6b21a8',
        labelBg: 'rgba(250, 245, 255, 0.96)',
      } satisfies BidirectionalEdgeData,
      style: {
        stroke: active ? '#9333ea' : '#a855f7',
        strokeWidth: active ? 3 : 2,
        strokeDasharray: '6 3',
      },
      markerEnd: { type: MarkerType.ArrowClosed, color: '#9333ea' },
    });
  }
}

function buildWorkspaceGraph(
  busState: BusState,
  targetWs: string,
  nowMs: number,
  getPosition: PositionLookup,
): { desiredNodes: Node[]; edges: Edge[] } {
  const localAgents = Array.from(busState.agents.values()).filter((a) => a.ws === targetWs);
  const localSet = new Set(localAgents.map((a) => a.key));
  const localNodes = localAgents.map((a, idx) =>
    makeAgentNode(
      a,
      getPosition(a.key, { x: 80 + (idx % 2) * 440, y: 80 + Math.floor(idx / 2) * 240 }),
      nowMs,
    ),
  );

  const ctx: WorkspaceGraphCtx = {
    busState,
    targetWs,
    nowMs,
    getPosition,
    externalNodes: new Map<string, Node>(),
    edges: [],
  };
  appendExternalPeersAndEdges(ctx, localSet);
  appendCrossTeamInboxEdges(ctx, localAgents);

  return {
    desiredNodes: [...localNodes, ...Array.from(ctx.externalNodes.values())],
    edges: ctx.edges,
  };
}

interface Props {
  busState: BusState;
  view: ViewMode;
  nowMs: number;
  onSelectWorkspace: (ws: string) => void;
  onSelectAgent: (agentKey: string) => void;
}

export const TopologyCanvas: React.FC<Props> = ({
  busState,
  view,
  nowMs,
  onSelectWorkspace,
  onSelectAgent,
}) => {
  const savedPositionsRef = useRef<Record<string, XYPosition>>(loadSavedPositions());
  const viewKey = view.level === 'global' ? 'global' : `ws:${view.ws}`;

  const getInitialPosition = useCallback<PositionLookup>(
    (nodeId, fallback) => savedPositionsRef.current[`${viewKey}::${nodeId}`] ?? fallback,
    [viewKey],
  );

  const { desiredNodes, edges } = useMemo(
    () =>
      view.level === 'global'
        ? buildGlobalGraph(busState, nowMs, getInitialPosition, onSelectWorkspace)
        : buildWorkspaceGraph(busState, view.ws!, nowMs, getInitialPosition),
    [busState, view, nowMs, getInitialPosition, onSelectWorkspace],
  );

  return (
    <CanvasView
      key={viewKey}
      viewKey={viewKey}
      viewLevel={view.level}
      desiredNodes={desiredNodes}
      edges={edges}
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
    setNodes((prev) => {
      const prevById = new Map(prev.map((n) => [n.id, n]));
      return desiredNodes.map((desired) => {
        const existing = prevById.get(desired.id);
        return existing ? { ...existing, type: desired.type, data: desired.data } : desired;
      });
    });
  }, [desiredNodes]);

  const onNodesChange = useCallback(
    (changes: NodeChange[]) => {
      setNodes((prev) => applyNodeChanges(changes, prev));
      let persisted = false;
      for (const ch of changes) {
        if (ch.type === 'position' && ch.position) {
          savedPositionsRef.current[`${viewKey}::${ch.id}`] = ch.position;
          persisted = true;
        }
      }
      if (persisted) {
        try {
          window.localStorage.setItem(POSITIONS_STORAGE_KEY, JSON.stringify(savedPositionsRef.current));
        } catch {
          // Ignore storage quota errors
        }
      }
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
        proOptions={{ hideAttribution: true }}
      >
        <Background color="#cbd5e1" gap={22} />
        <Controls />
      </ReactFlow>
    </div>
  );
};
