import { Envelope, PresenceSnapshot, ReviewRecord } from './types';

export type PresenceFetchResult =
  | { ok: true; snapshot: PresenceSnapshot }
  | { ok: false; stop: boolean };

export interface StreamResetInfo {
  reason: 'evicted' | 'reset';
  requested_since: number;
  first_seq: number;
  last_seq: number;
}

export interface ParsedSSEFrame {
  id: string;
  env: Envelope | null;
  reset?: StreamResetInfo;
}

export interface PostEventResponse {
  id: string;
  subject: string;
  seq: number;
  duplicate: boolean;
}

export type StreamStatus = 'connecting' | 'open' | 'reconnecting' | 'auth_error';

function generateEventId(): string {
  const bytes = new Uint8Array(8);
  crypto.getRandomValues(bytes);
  return 'evt_' + Array.from(bytes, (b) => b.toString(16).padStart(2, '0')).join('');
}

function authHeaders(token?: string, json = true): Record<string, string> {
  const headers: Record<string, string> = {};
  if (json) headers['Content-Type'] = 'application/json';
  if (token) headers['Authorization'] = `Bearer ${token}`;
  return headers;
}

// One JSON request. A body adds Content-Type; a bodiless call (DELETE) sends none.
async function requestJSON<T>(method: string, url: string, payload: unknown, token?: string): Promise<T> {
  const hasBody = payload !== undefined;
  const res = await fetch(url, {
    method,
    headers: authHeaders(token, hasBody),
    ...(hasBody ? { body: JSON.stringify(payload) } : {}),
  });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error((body as { error?: string }).error || `HTTP ${res.status}`);
  }
  return body as T;
}

function postJSON<T>(url: string, payload: unknown, token?: string): Promise<T> {
  return requestJSON<T>('POST', url, payload, token);
}

export function postEvent(env: Partial<Envelope>, token?: string): Promise<PostEventResponse> {
  const body = env.id ? env : { ...env, id: generateEventId() };
  return postJSON<PostEventResponse>('/api/events', body, token);
}

function reviewUrl(draftId: string, action = ''): string {
  return `/api/reviews/${encodeURIComponent(draftId)}${action}`;
}

export function approveReview(
  draftId: string,
  token?: string,
): Promise<PostEventResponse & { approved_by: string }> {
  return postJSON(reviewUrl(draftId, '/approve'), {}, token);
}

export function rejectReview(
  draftId: string,
  feedback: string,
  token?: string,
): Promise<PostEventResponse & { rejected_by: string }> {
  return postJSON(reviewUrl(draftId, '/reject'), { feedback }, token);
}

export interface WithdrawReviewResponse {
  ok: boolean;
  draft_id: string;
  status: 'withdrawn';
  withdrawn_by: string;
  withdrawn_at: string;
}

/** DELETE /api/reviews/{draftId}: an empty body, so no Content-Type header is sent. */
export function withdrawReview(draftId: string, token?: string): Promise<WithdrawReviewResponse> {
  return requestJSON('DELETE', reviewUrl(draftId), undefined, token);
}

export interface WhoAmI {
  auth_enabled: boolean;
  role: 'agent' | 'operator' | 'observer' | 'admin';
  name: string;
  team: string;
  allowed_teams?: string[];
  allowed_workspaces: string[];
  /** Teams this agent may send to besides its own; absent means no limit. */
  allowed_target_teams?: string[];
  default_ws?: string;
  auth_source?: 'file' | 'kv' | 'none';
  capabilities?: string[];
}

/** Resolves the identity of the current Bearer token (or the no-auth default). */
export async function fetchWhoAmI(token?: string): Promise<WhoAmI> {
  const res = await fetch('/api/whoami', { headers: authHeaders(token, false) });
  if (!res.ok) {
    const body = (await res.json().catch(() => ({}))) as { error?: string };
    throw new Error(body.error || `HTTP ${res.status}`);
  }
  return (await res.json()) as WhoAmI;
}

export async function fetchReviews(token?: string): Promise<ReviewRecord[]> {
  const res = await fetch('/api/reviews', { headers: authHeaders(token, false) });
  if (!res.ok) {
    const body = (await res.json().catch(() => ({}))) as { error?: string };
    throw new Error(body.error || `HTTP ${res.status}`);
  }
  const body = (await res.json().catch(() => ({}))) as {
    reviews?: Array<{
      draft_id: string;
      draft: Envelope;
      status: 'pending' | 'approved' | 'rejected' | 'withdrawn';
      decision_event?: Envelope;
      withdrawn_by?: string;
      withdrawn_at?: string;
      expired?: boolean;
    }>;
  };
  return (body.reviews ?? []).map((r) => ({
    draftId: r.draft_id,
    draft: r.draft,
    status: r.status,
    decisionEvent: r.decision_event,
    withdrawnBy: r.withdrawn_by,
    withdrawnAt: r.withdrawn_at,
    expired: r.expired,
  }));
}

export async function fetchPresence(token?: string): Promise<PresenceFetchResult> {
  try {
    const res = await fetch('/api/presence', { headers: authHeaders(token, false) });
    if (res.status === 404 || res.status === 401 || res.status === 403) {
      return { ok: false, stop: true };
    }
    if (!res.ok) return { ok: false, stop: false };
    return { ok: true, snapshot: (await res.json()) as PresenceSnapshot };
  } catch {
    return { ok: false, stop: false };
  }
}

function isStreamResetInfo(v: unknown): v is StreamResetInfo {
  if (typeof v !== 'object' || v === null) return false;
  const o = v as Record<string, unknown>;
  return (
    (o.reason === 'evicted' || o.reason === 'reset') &&
    typeof o.requested_since === 'number' &&
    typeof o.first_seq === 'number' &&
    typeof o.last_seq === 'number'
  );
}

function extractSSEFields(frame: string): { id: string; event: string; data: string } {
  let id = '';
  let event = '';
  const dataLines: string[] = [];
  for (const rawLine of frame.replace(/\r\n?/g, '\n').split('\n')) {
    if (rawLine.startsWith('id:')) {
      id = rawLine.slice(3).trim();
    } else if (rawLine.startsWith('event:')) {
      event = rawLine.slice(6).trim();
    } else if (rawLine.startsWith('data:')) {
      const val = rawLine.slice(5);
      dataLines.push(val.startsWith(' ') ? val.slice(1) : val);
    }
  }
  return { id, event, data: dataLines.join('\n').trim() };
}

export function parseSSEFrame(frame: string): ParsedSSEFrame {
  const { id, event, data } = extractSSEFields(frame);
  if (!data) return { id, env: null };
  if (event === 'reset') {
    try {
      const parsed: unknown = JSON.parse(data);
      return isStreamResetInfo(parsed) ? { id, env: null, reset: parsed } : { id, env: null };
    } catch {
      return { id, env: null };
    }
  }
  if (event && event !== 'msg') return { id, env: null };
  try {
    return { id, env: JSON.parse(data) as Envelope };
  } catch {
    return { id, env: null };
  }
}

async function consumeSSEBody(
  body: ReadableStream<Uint8Array>,
  isClosed: () => boolean,
  onFrame: (parsed: ParsedSSEFrame) => void,
): Promise<void> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let buffer = '';

  while (!isClosed()) {
    const { done, value } = await reader.read();
    if (done) break;
    buffer += decoder.decode(value, { stream: true });
    const normalized = buffer.replace(/\r\n/g, '\n');
    const frames = normalized.split('\n\n');
    buffer = frames.pop() ?? '';
    for (const frame of frames) {
      onFrame(parseSSEFrame(frame));
    }
  }
}

class SSEAuthError extends Error {
  constructor(status: number) {
    super(`SSE auth failed (${status})`);
  }
}

export const SSE_RETRY_FIRST_MS = 1500;
export const SSE_RETRY_CAP_MS = 15000;
export const SSE_STABLE_MS = 5000;

// nextReconnect returns the delay to wait now and the backoff to carry forward. A connection
// that stayed open for SSE_STABLE_MS resets the delay to the minimum; otherwise it keeps doubling.
export function nextReconnect(prev: number, connectedMs: number): { delay: number; next: number } {
  const delay = connectedMs >= SSE_STABLE_MS ? SSE_RETRY_FIRST_MS : prev;
  return { delay, next: Math.min(delay * 2, SSE_RETRY_CAP_MS) };
}

// isSSEAuthStatus reports whether an HTTP status means credentials are wrong (stop retrying).
export function isSSEAuthStatus(status: number): boolean {
  return status === 401 || status === 403;
}

// openSSE streams /api/stream with fetch for both auth and no-auth Boards: Authorization is
// sent only when a token is set, and Last-Event-ID resumes after a reconnect.
async function openSSE(
  token: string | undefined,
  lastEventId: string,
  signal: AbortSignal,
  onStatus: (status: StreamStatus) => void,
  onOpen: () => void,
  onFrame: (parsed: ParsedSSEFrame) => void,
  isClosed: () => boolean,
): Promise<void> {
  onStatus(lastEventId ? 'reconnecting' : 'connecting');
  const headers: Record<string, string> = { Accept: 'text/event-stream' };
  if (token) headers.Authorization = `Bearer ${token}`;
  if (lastEventId) headers['Last-Event-ID'] = lastEventId;
  const url = lastEventId ? '/api/stream' : '/api/stream?last_n=200';
  const res = await fetch(url, { headers, signal });
  if (isSSEAuthStatus(res.status)) throw new SSEAuthError(res.status);
  if (!res.ok || !res.body) throw new Error(`SSE HTTP ${res.status}`);
  onOpen();
  onStatus('open');
  await consumeSSEBody(res.body, isClosed, onFrame);
}

export function dispatchSSEFrame(
  parsed: ParsedSSEFrame,
  setLastId: (id: string) => void,
  onMessage: (env: Envelope, seq: number) => void,
  onReset?: (info: StreamResetInfo) => void,
): void {
  if (parsed.reset) {
    setLastId('');
    onReset?.(parsed.reset);
    return;
  }
  if (parsed.id) setLastId(parsed.id);
  if (parsed.env) onMessage(parsed.env, Number(parsed.id || 0));
}

interface StreamHandlers {
  onMessage: (env: Envelope, seq: number) => void;
  onStatus: (status: StreamStatus) => void;
  onReset?: (info: StreamResetInfo) => void;
}

interface StreamState {
  closed: boolean;
  controller: AbortController | null;
}

// runStreamLoop reconnects until closed or the server rejects the credentials.
async function runStreamLoop(token: string | undefined, st: StreamState, h: StreamHandlers): Promise<void> {
  let lastEventId = '';
  let backoff = SSE_RETRY_FIRST_MS;
  while (!st.closed) {
    st.controller = new AbortController();
    let openedAt = 0;
    try {
      await openSSE(
        token,
        lastEventId,
        st.controller.signal,
        h.onStatus,
        () => { openedAt = Date.now(); },
        (parsed) => dispatchSSEFrame(parsed, (id) => { lastEventId = id; }, h.onMessage, h.onReset),
        () => st.closed,
      );
    } catch (err) {
      if (err instanceof SSEAuthError) {
        h.onStatus('auth_error');
        return;
      }
    }
    if (st.closed) return;
    h.onStatus('reconnecting');
    const step = nextReconnect(backoff, openedAt ? Date.now() - openedAt : 0);
    backoff = step.next;
    await new Promise((r) => setTimeout(r, step.delay));
  }
}

export function subscribeStream(opts: StreamHandlers & { token?: string }): () => void {
  const st: StreamState = { closed: false, controller: null };
  void runStreamLoop(opts.token, st, opts);
  return () => {
    st.closed = true;
    st.controller?.abort();
  };
}

// History paging lives in historyClient; re-exported here for callers that already
// import Board transport helpers from api.ts.
export { fetchHistory, historyQueryString, beforeCursor, sinceCursor } from './historyClient';
export type { HistoryPage, HistoryQuery } from './historyClient';
