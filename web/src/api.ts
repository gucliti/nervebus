import { Envelope, ReviewRecord } from './types';

export interface PostEventResponse {
  id: string;
  subject: string;
  seq: number;
  duplicate: boolean;
}

export type StreamStatus = 'connecting' | 'open' | 'reconnecting';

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
  return postJSON<PostEventResponse>('/api/events', env, token);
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

export function parseSSEFrame(frame: string): { id: string; env: Envelope | null } {
  let id = '';
  let data = '';
  for (const line of frame.split('\n')) {
    if (line.startsWith('id:')) {
      id = line.slice(3).trim();
    } else if (line.startsWith('data:')) {
      data += line.slice(5).trim();
    }
  }
  if (!data) return { id, env: null };
  try {
    return { id, env: JSON.parse(data) as Envelope };
  } catch {
    return { id, env: null };
  }
}

async function consumeSSEBody(
  body: ReadableStream<Uint8Array>,
  isClosed: () => boolean,
  onFrame: (id: string, env: Envelope | null) => void,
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
      const parsed = parseSSEFrame(frame);
      onFrame(parsed.id, parsed.env);
    }
  }
}

function subscribeEventSource(
  onMessage: (env: Envelope, seq: number) => void,
  onStatus: (status: StreamStatus) => void,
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
  return () => es.close();
}

export function subscribeStream(opts: {
  token?: string;
  onMessage: (env: Envelope, seq: number) => void;
  onStatus: (status: StreamStatus) => void;
}): () => void {
  const { token, onMessage, onStatus } = opts;
  if (!token) {
    return subscribeEventSource(onMessage, onStatus);
  }

  let closed = false;
  let lastEventId = '';
  let controller: AbortController | null = null;

  const connectOnce = async () => {
    controller = new AbortController();
    onStatus(lastEventId ? 'reconnecting' : 'connecting');
    const headers: Record<string, string> = {
      Authorization: `Bearer ${token}`,
      Accept: 'text/event-stream',
    };
    if (lastEventId) headers['Last-Event-ID'] = lastEventId;

    const url = lastEventId ? '/api/stream' : '/api/stream?last_n=200';
    const res = await fetch(url, { headers, signal: controller.signal });
    if (!res.ok || !res.body) throw new Error(`SSE HTTP ${res.status}`);
    onStatus('open');

    await consumeSSEBody(res.body, () => closed, (id, env) => {
      if (id) lastEventId = id;
      if (env) onMessage(env, Number(id || 0));
    });
  };

  const loop = async () => {
    while (!closed) {
      try {
        await connectOnce();
      } catch {
        if (closed) return;
        onStatus('reconnecting');
        await new Promise((r) => setTimeout(r, 1500));
      }
    }
  };

  void loop();
  return () => {
    closed = true;
    controller?.abort();
  };
}
