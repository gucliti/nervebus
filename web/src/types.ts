export type EnvelopeKind = 'request' | 'response' | 'event' | 'artifact';

export type AgentState =
  | 'idle'
  | 'working'
  | 'blocked'
  | 'done'
  | 'error'
  | 'unknown';

export interface ArtifactRef {
  uri: string;
  content_type?: string;
  sha256?: string;
  title?: string;
}

export interface Envelope {
  id: string;
  ts: string;
  trace_id?: string;
  corr_id?: string;
  draft_id?: string;
  team?: string;
  to_team?: string;
  ws: string;
  to_ws?: string;
  from: string;
  to?: string;
  kind: EnvelopeKind;
  artifact_type?: string;
  state?: string;
  approved_by?: string;
  rejected_by?: string;
  summary?: string;
  payload?: unknown;
  refs?: ArtifactRef[];
}

export interface AgentRecord {
  key: string; // "${ws}/${id}"
  ws: string;
  team: string;
  id: string;
  state: AgentState;
  summary: string;
  stateUpdatedAt: string | null;
  lastSeenAt: string | null;
}

export interface EdgeRecord {
  key: string; // "${srcKey}->${dstKey}"
  srcKey: string;
  dstKey: string;
  srcWs: string;
  dstWs: string;
  lastKind: EnvelopeKind;
  lastSummary: string;
  lastTs: string;
  activeUntil: number;
  count: number;
}

export interface CrossWsRecord {
  key: string; // "${ws}->${to_ws}"
  fromWs: string;
  toWs: string;
  count: number;
  lastTs: string;
  lastSummary: string;
  activeUntil: number;
}

export interface CrossTeamRecord {
  key: string; // "${team}->${to_team}"
  fromTeam: string;
  toTeam: string;
  count: number;
  lastTs: string;
  lastSummary: string;
  activeUntil: number;
}

export interface ReviewRecord {
  draftId: string;
  draft: Envelope;
  status: 'pending' | 'approved' | 'rejected';
  decisionEvent?: Envelope;
}

export interface BusState {
  events: Map<string, Envelope>;
  eventOrder: string[]; // newest-last IDs matching events Map
  agents: Map<string, AgentRecord>;
  workspaces: Map<string, { ws: string; team: string }>;
  edges: Map<string, EdgeRecord>;
  crossWs: Map<string, CrossWsRecord>;
  crossTeam: Map<string, CrossTeamRecord>;
  reviews: Map<string, ReviewRecord>;
  traces: Map<string, string[]>;
  pendingCorrs: Map<string, Envelope>;
  lastSeq: number;
}

export interface ViewMode {
  level: 'global' | 'workspace';
  ws?: string;
}
