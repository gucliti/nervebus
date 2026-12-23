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

async function postJSON<T>(url: string, payload: unknown, token?: string): Promise<T> {
  const res = await fetch(url, {
    method: 'POST',
    headers: authHeaders(token, true),
    body: JSON.stringify(payload),
  });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error((body as { error?: string }).error || `HTTP ${res.status}`);
  }
  return body as T;
}

export function postEvent(env: Partial<Envelope>, token?: string): Promise<PostEventResponse> {
  const body = env.id ? env : { ...env, id: generateEventId() };
  return postJSON<PostEventResponse>('/api/events', body, token);
}

export function approveReview(
  draftId: string,
  token?: string,
): Promise<PostEventResponse & { approved_by: string }> {
  return postJSON(`/api/reviews/${encodeURIComponent(draftId)}/approve`, {}, token);
}

export function rejectReview(
  draftId: string,
  feedback: string,
  token?: string,
): Promise<PostEventResponse & { rejected_by: string }> {
  return postJSON(`/api/reviews/${encodeURIComponent(draftId)}/reject`, { feedback }, token);
}

export interface WhoAmI {
  auth_enabled: boolean;
  role: 'agent' | 'operator';
  name: string;
  team: string;
  allowed_teams?: string[];
  allowed_workspaces: string[];
  default_ws?: string;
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
      status: 'pending' | 'approved' | 'rejected';
      decision_event?: Envelope;
    }>;
  };
  return (body.reviews ?? []).map((r) => ({
    draftId: r.draft_id,
    draft: r.draft,
    status: r.status,
    decisionEvent: r.decision_event,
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

export function parseSSEFrame(frame: string): ParsedSSEFrame {
  let id = '';
  let event = '';
  let data = '';
  for (const line of frame.split('\n')) {
    if (line.startsWith('id:')) {
      id = line.slice(3).trim();
    } else if (line.startsWith('event:')) {
      event = line.slice(6).trim();
    } else if (line.startsWith('data:')) {
      data += line.slice(5).trim();
    }
  }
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
    const frames = buffer.split('\n\n');
    buffer = frames.pop() ?? '';
    for (const frame of frames) {
      onFrame(parseSSEFrame(frame));
    }
  }
}

function subscribeEventSource(
  onMessage: (env: Envelope, seq: number) => void,
  onStatus: (status: StreamStatus) => void,
  onReset?: (info: StreamResetInfo) => void,
): () => void {
  onStatus('connecting');
  const es = new EventSource('/api/stream?last_n=200');
  es.onopen = () => onStatus('open');
  es.onerror = () => onStatus('reconnecting');
  es.addEventListener('msg', (ev) => {
    const me = ev as MessageEvent<string>;
    try {
      const env = JSON.parse(me.data) as Envelope;
      onMessage(env, Number(me.lastEventId || 0));
    } catch (err) {
      console.warn('msgbus: skipped malformed SSE frame', err);
    }
  });
  es.addEventListener('reset', (ev) => {
    const me = ev as MessageEvent<string>;
    try {
      const parsed: unknown = JSON.parse(me.data);
      if (isStreamResetInfo(parsed)) onReset?.(parsed);
    } catch (err) {
      console.warn('msgbus: skipped malformed SSE reset frame', err);
    }
  });
  return () => es.close();
}

class SSEAuthError extends Error {
  constructor(status: number) {
    super(`SSE auth failed (${status})`);
  }
}

async function openAuthedSSE(
  token: string,
  lastEventId: string,
  signal: AbortSignal,
  onStatus: (status: StreamStatus) => void,
  onFrame: (parsed: ParsedSSEFrame) => void,
  isClosed: () => boolean,
): Promise<void> {
  onStatus(lastEventId ? 'reconnecting' : 'connecting');
  const headers: Record<string, string> = {
    Authorization: `Bearer ${token}`,
    Accept: 'text/event-stream',
  };
  if (lastEventId) headers['Last-Event-ID'] = lastEventId;
  const url = lastEventId ? '/api/stream' : '/api/stream?last_n=200';
  const res = await fetch(url, { headers, signal });
  if (res.status === 401 || res.status === 403) throw new SSEAuthError(res.status);
  if (!res.ok || !res.body) throw new Error(`SSE HTTP ${res.status}`);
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
    onReset?.(parsed.reset);
    return;
  }
  if (parsed.id) setLastId(parsed.id);
  if (parsed.env) onMessage(parsed.env, Number(parsed.id || 0));
}

export function subscribeStream(opts: {
  token?: string;
  onMessage: (env: Envelope, seq: number) => void;
  onStatus: (status: StreamStatus) => void;
  onReset?: (info: StreamResetInfo) => void;
}): () => void {
  const { token, onMessage, onStatus, onReset } = opts;
  if (!token) {
    return subscribeEventSource(onMessage, onStatus, onReset);
  }

  let closed = false;
  let lastEventId = '';
  let controller: AbortController | null = null;

  const loop = async () => {
    let backoff = 1500;
    while (!closed) {
      controller = new AbortController();
      try {
        await openAuthedSSE(
          token,
          lastEventId,
          controller.signal,
          onStatus,
          (parsed) => dispatchSSEFrame(parsed, (id) => { lastEventId = id; }, onMessage, onReset),
          () => closed,
        );
        backoff = 1500;
      } catch (err) {
        if (closed) return;
        if (err instanceof SSEAuthError) {
          onStatus('auth_error');
          return;
        }
        onStatus('reconnecting');
        await new Promise((r) => setTimeout(r, backoff));
        backoff = Math.min(backoff * 2, 15000);
      }
    }
  };

  void loop();
  return () => {
    closed = true;
    controller?.abort();
  };
}
