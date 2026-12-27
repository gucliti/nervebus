import { Edge, MarkerType, Node, XYPosition } from '@xyflow/react';
import { AgentRecord, AgentState, BusState, EdgeFilter, ViewMode } from './types';
import { TraceHighlight } from './filters';
import { isAgentOnline } from './reducer';
import type { BidirectionalEdgeData } from './components/BidirectionalEdge';

/** Builds the React Flow snapshot for the active view without deciding how often to run. */
export function buildViewGraph(view: ViewMode, opts: GraphBuildOpts): { desiredNodes: Node[]; edges: Edge[] } {
  return view.level === 'global' ? buildGlobalGraph(opts) : buildWorkspaceGraph(view.ws!, opts);
}

export type WorkspaceNodeData = {
  ws: string;
  team: string;
  onlineCount: number;
  totalCount: number;
  blockedCount: number;
  pendingReviews: number;
  onInspect: (ws: string) => void;
};

export type AgentNodeData = {
  agentKey: string;
  id: string;
  ws: string;
  team: string;
  state: AgentState;
  summary: string;
  online: boolean;
  isExternal?: boolean;
};

export type PositionLookup = (nodeId: string, fallback: XYPosition) => XYPosition;

export interface GraphBuildOpts {
  busState: BusState;
  nowMs: number;
  hideOffline: boolean;
  teamFocus?: string;
  getPosition: PositionLookup;
  onSelectWorkspace: (ws: string) => void;
  onSelectEdge: (filter: EdgeFilter) => void;
  selectedEdgeId: string;
  traceHL: TraceHighlight | null;
}

interface FlowEdgeSpec {
  id: string;
  source: string;
  target: string;
  label: string;
  bidirectional: boolean;
  active: boolean;
  selected: boolean;
  dimmed: boolean;
  baseColor: string;
  activeColor: string;
  labelColor: string;
  labelBg: string;
  strokeWidth: number;
  dashed?: boolean;
  onClick: () => void;
}

function makeFlowEdge(spec: FlowEdgeSpec): Edge {
  const stroke = spec.selected ? '#0284c7' : spec.active ? spec.activeColor : spec.baseColor;
  return {
    id: spec.id,
    type: 'bidirectional',
    source: spec.source,
    target: spec.target,
    animated: spec.active,
    data: {
      bidirectional: spec.bidirectional,
      label: spec.label,
      labelColor: spec.selected ? '#0369a1' : spec.labelColor,
      labelBg: spec.labelBg,
      selected: spec.selected,
      onLabelClick: spec.onClick,
    } satisfies BidirectionalEdgeData,
    style: {
      stroke,
      strokeWidth: spec.selected || spec.active ? Math.max(spec.strokeWidth, 2.5) : spec.strokeWidth,
      strokeDasharray: spec.dashed ? '6 3' : undefined,
      opacity: spec.dimmed ? 0.2 : 1,
    },
    markerEnd: { type: MarkerType.ArrowClosed, color: stroke },
  };
}

function applyNodeDim(node: Node, activeIds: Set<string> | undefined): Node {
  if (!activeIds || activeIds.has(node.id)) return node;
  return { ...node, style: { ...node.style, opacity: 0.25 } };
}

function buildWorkspaceSummaryNode(
  entry: { ws: string; team: string },
  idx: number,
  allAgents: AgentRecord[],
  allReviews: { status: string; draft: { ws: string } }[],
  nowMs: number,
  getPosition: PositionLookup,
  onSelectWorkspace: (ws: string) => void,
): { node: Node; visible: (hideOffline: boolean) => boolean } {
  const wsAgents = allAgents.filter((a) => a.ws === entry.ws);
  const onlineCount = wsAgents.filter((a) => isAgentOnline(a, nowMs)).length;
  const pendingReviews = allReviews.filter(
    (r) => r.status === 'pending' && r.draft.ws === entry.ws,
  ).length;
  const node: Node = {
    id: entry.ws,
    type: 'workspace',
    position: getPosition(entry.ws, {
      x: 80 + (idx % 3) * 420,
      y: 120 + Math.floor(idx / 3) * 240,
    }),
    data: {
      ws: entry.ws,
      team: entry.team,
      onlineCount,
      totalCount: wsAgents.length,
      blockedCount: wsAgents.filter((a) => a.state === 'blocked' || a.state === 'error').length,
      pendingReviews,
      onInspect: onSelectWorkspace,
    } satisfies WorkspaceNodeData,
  };
  return { node, visible: (hideOffline) => !hideOffline || onlineCount > 0 || pendingReviews > 0 };
}

function buildGlobalCrossTeamEdges(
  opts: GraphBuildOpts,
  visibleWS: Set<string>,
  coveredPairs: Set<string>,
): Edge[] {
  const { busState, nowMs, onSelectEdge, selectedEdgeId, traceHL } = opts;
  const teamToWs = new Map<string, string>();
  for (const entry of busState.workspaces.values()) {
    if (visibleWS.has(entry.ws) && !teamToWs.has(entry.team)) {
      teamToWs.set(entry.team, entry.ws);
    }
  }
  const out: Edge[] = [];
  for (const rec of busState.crossTeam.values()) {
    const srcWs = teamToWs.get(rec.fromTeam);
    const dstWs = teamToWs.get(rec.toTeam);
    if (!srcWs || !dstWs || srcWs === dstWs) continue;
    if (coveredPairs.has(`${rec.fromTeam}->${rec.toTeam}`)) continue;
    const id = `xtm-${rec.key}`;
    const active = rec.activeUntil > nowMs;
    const filter: EdgeFilter = {
      kind: 'crossTeam',
      fromTeam: rec.fromTeam,
      toTeam: rec.toTeam,
      label: `${rec.fromTeam} → ${rec.toTeam}`,
    };
    out.push(
      makeFlowEdge({
        id,
        source: srcWs,
        target: dstWs,
        label: `${rec.count} msg${rec.count > 1 ? 's' : ''}`,
        bidirectional: busState.crossTeam.has(`${rec.toTeam}->${rec.fromTeam}`),
        active,
        selected: selectedEdgeId === id,
        dimmed: Boolean(traceHL && !traceHL.globalEdges.has(id)),
        baseColor: '#0284c7',
        activeColor: '#0369a1',
        labelColor: active ? '#075985' : '#0369a1',
        labelBg: 'rgba(240, 249, 255, 0.96)',
        strokeWidth: 2,
        dashed: true,
        onClick: () => onSelectEdge(filter),
      }),
    );
  }
  return out;
}

export function buildGlobalGraph(opts: GraphBuildOpts): { desiredNodes: Node[]; edges: Edge[] } {
  const { busState, nowMs, hideOffline, teamFocus, getPosition, onSelectWorkspace, onSelectEdge, selectedEdgeId, traceHL } = opts;
  const allAgents = Array.from(busState.agents.values()).filter((a) => !teamFocus || a.team === teamFocus);
  const allReviews = Array.from(busState.reviews.values());

  const desiredNodes = Array.from(busState.workspaces.values())
    .filter((entry) => !teamFocus || entry.team === teamFocus)
    .map((entry, idx) =>
      buildWorkspaceSummaryNode(entry, idx, allAgents, allReviews, nowMs, getPosition, onSelectWorkspace),
    )
    .filter((item) => item.visible(hideOffline))
    .map((item) => applyNodeDim(item.node, traceHL?.globalNodes));

  const visibleWS = new Set(desiredNodes.map((n) => n.id));
  const coveredTeamPairs = new Set<string>();
  const crossWsEdges = Array.from(busState.crossWs.values())
    .filter((rec) => visibleWS.has(rec.fromWs) && visibleWS.has(rec.toWs))
    .map((rec) => {
      const fromTeam = busState.workspaces.get(rec.fromWs)?.team;
      const toTeam = busState.workspaces.get(rec.toWs)?.team;
      if (fromTeam && toTeam) coveredTeamPairs.add(`${fromTeam}->${toTeam}`);
      const id = `xws-${rec.key}`;
      const active = rec.activeUntil > nowMs;
      const filter: EdgeFilter = { kind: 'crossWs', fromWs: rec.fromWs, toWs: rec.toWs, label: `${rec.fromWs} → ${rec.toWs}` };
      return makeFlowEdge({
        id,
        source: rec.fromWs,
        target: rec.toWs,
        label: `${rec.count} msg${rec.count > 1 ? 's' : ''}`,
        bidirectional: busState.crossWs.has(`${rec.toWs}->${rec.fromWs}`),
        active,
        selected: selectedEdgeId === id,
        dimmed: Boolean(traceHL && !traceHL.globalEdges.has(id)),
        baseColor: '#6366f1',
        activeColor: '#9333ea',
        labelColor: active ? '#6b21a8' : '#3730a3',
        labelBg: 'rgba(255, 255, 255, 0.96)',
        strokeWidth: 2,
        onClick: () => onSelectEdge(filter),
      });
    });

  const crossTeamEdges = buildGlobalCrossTeamEdges(opts, visibleWS, coveredTeamPairs);
  return { desiredNodes, edges: [...crossWsEdges, ...crossTeamEdges] };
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
  onSelectEdge: (filter: EdgeFilter) => void;
  selectedEdgeId: string;
  traceHL: TraceHighlight | null;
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
    const filter: EdgeFilter = {
      kind: 'p2p',
      srcKey: edge.srcKey,
      dstKey: edge.dstKey,
      label: `${edge.srcKey.split('/')[1]} → ${edge.dstKey.split('/')[1]}`,
    };
    ctx.edges.push(
      makeFlowEdge({
        id: edge.key,
        source: edge.srcKey,
        target: edge.dstKey,
        label: `${edge.lastKind} (${edge.count})`,
        bidirectional: ctx.busState.edges.has(`${edge.dstKey}->${edge.srcKey}`),
        active,
        selected: ctx.selectedEdgeId === edge.key,
        dimmed: Boolean(ctx.traceHL && !ctx.traceHL.agentEdges.has(edge.key)),
        baseColor: '#94a3b8',
        activeColor: '#0284c7',
        labelColor: active ? '#0369a1' : '#334155',
        labelBg: 'rgba(255, 255, 255, 0.96)',
        strokeWidth: 1.75,
        onClick: () => ctx.onSelectEdge(filter),
      }),
    );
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
    const id = `ct-${ct.key}`;
    const filter: EdgeFilter = { kind: 'toTeam', fromWs: ctx.targetWs, toTeam: ct.toTeam, label: `${ctx.targetWs} → inbox:${ct.toTeam}` };
    ctx.edges.push(
      makeFlowEdge({
        id,
        source: sender.key,
        target: inboxNodeId,
        label: `to_team (${ct.count})`,
        bidirectional: false,
        active: ct.activeUntil > ctx.nowMs,
        selected: ctx.selectedEdgeId === `ct-${ctx.targetWs}->${ct.toTeam}`,
        dimmed: Boolean(ctx.traceHL && !ctx.traceHL.agentEdges.has(id)),
        baseColor: '#a855f7',
        activeColor: '#9333ea',
        labelColor: '#6b21a8',
        labelBg: 'rgba(250, 245, 255, 0.96)',
        strokeWidth: 2,
        dashed: true,
        onClick: () => ctx.onSelectEdge(filter),
      }),
    );
  }
}

export function buildWorkspaceGraph(
  targetWs: string,
  opts: GraphBuildOpts,
): { desiredNodes: Node[]; edges: Edge[] } {
  const { busState, nowMs, hideOffline, getPosition, onSelectEdge, selectedEdgeId, traceHL } = opts;
  const localAgents = Array.from(busState.agents.values()).filter(
    (a) => a.ws === targetWs && (!hideOffline || isAgentOnline(a, nowMs)),
  );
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
    onSelectEdge,
    selectedEdgeId,
    traceHL,
  };
  appendExternalPeersAndEdges(ctx, localSet);
  appendCrossTeamInboxEdges(ctx, localAgents);

  const allNodes = [...localNodes, ...Array.from(ctx.externalNodes.values())];
  const visibleNodes = (hideOffline
    ? allNodes.filter((n) => {
        const d = n.data as AgentNodeData;
        return d.ws === 'inbox' || d.online;
      })
    : allNodes
  ).map((n) => applyNodeDim(n, traceHL?.agentNodes));
  const visibleIds = new Set(visibleNodes.map((n) => n.id));
  return {
    desiredNodes: visibleNodes,
    edges: ctx.edges.filter((e) => visibleIds.has(e.source) && visibleIds.has(e.target)),
  };
}
