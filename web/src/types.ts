export type EnvelopeKind = 'request' | 'response' | 'event' | 'artifact';

export type LifecycleEventType = 'join' | 'rejoin' | 'heartbeat' | 'leave';

export type AgentState =
  | 'idle'
  | 'working'
  | 'blocked'
  | 'done'
  | 'error'
  | 'offline'
  | 'unknown';

export interface ArtifactRef {
  uri: string;
  content_type?: string;
  sha256?: string;
  title?: string;
}

export interface ReplyTo {
  team?: string;
  ws?: string;
  agent?: string;
  corr_id?: string;
  mode?: 'queue' | 'direct';
}

export type Delivery = 'queue' | 'broadcast' | 'direct';

export interface Envelope {
  id: string;
  ts: string;
  received_at?: string;
  seq?: number;
  schema_version?: number;
  trace_id?: string;
  corr_id?: string;
  parent_id?: string;
  draft_id?: string;
  team?: string;
  to_team?: string;
  ws: string;
  to_ws?: string;
  from: string;
  to?: string;
  kind: EnvelopeKind;
  event_type?: LifecycleEventType;
  artifact_type?: string;
  state?: string;
  approved_by?: string;
  rejected_by?: string;
  summary?: string;
  payload?: unknown;
  refs?: ArtifactRef[];
  reply_to?: ReplyTo;
  delivery?: Delivery;
  reply_required?: boolean;
  no_reply?: boolean;
  hop?: number;
  max_hops?: number;
  presence_gen?: number;
  expires_at?: string;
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
  lastSeenServerAt?: string | null;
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
  status: 'pending' | 'approved' | 'rejected' | 'withdrawn';
  decisionEvent?: Envelope;
  withdrawnBy?: string;
  withdrawnAt?: string;
  /** Set by GET /api/reviews on a pending draft past its expires_at: approve is refused. */
  expired?: boolean;
}

export interface PresenceEntry {
  team: string;
  ws: string;
  agent: string;
  state: string;
  summary?: string;
  ts: string;
}

export interface PresenceSnapshot {
  server_ts: string;
  ttl_seconds: number;
  agents: PresenceEntry[];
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

export type EdgeFilter =
  | { kind: 'crossWs'; fromWs: string; toWs: string; label: string }
  | { kind: 'crossTeam'; fromTeam: string; toTeam: string; label: string }
  | { kind: 'p2p'; srcKey: string; dstKey: string; label: string }
  | { kind: 'toTeam'; fromWs: string; toTeam: string; label: string };
