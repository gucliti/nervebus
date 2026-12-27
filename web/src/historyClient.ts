import { Envelope } from './types';

export interface HistoryQuery {
  sinceSeq?: number;
  beforeSeq?: number;
  limit?: number;
  team?: string;
  ws?: string;
  kind?: string;
}

export interface HistoryPage {
  events: Envelope[];
  windowFirstSeq: number;
  windowLastSeq: number;
  hasMore: boolean;
  truncated: boolean;
}

interface WireHistoryResponse {
  events?: Envelope[];
  window_first_seq?: number;
  window_last_seq?: number;
  has_more?: boolean;
  truncated?: boolean;
}

/** Builds the GET /api/history query. since_seq and before_seq are exclusive and exclusive-only. */
export function historyQueryString(q: HistoryQuery): string {
  if (q.sinceSeq !== undefined && q.beforeSeq !== undefined) {
    throw new Error('history: sinceSeq and beforeSeq are mutually exclusive');
  }
  const params = new URLSearchParams();
  if (q.sinceSeq !== undefined) params.set('since_seq', String(q.sinceSeq));
  if (q.beforeSeq !== undefined) params.set('before_seq', String(q.beforeSeq));
  if (q.limit !== undefined) params.set('limit', String(q.limit));
  if (q.team) params.set('team', q.team);
  if (q.ws) params.set('ws', q.ws);
  if (q.kind) params.set('kind', q.kind);
  const raw = params.toString();
  return raw ? `?${raw}` : '';
}

export async function fetchHistory(q: HistoryQuery = {}, token?: string): Promise<HistoryPage> {
  const headers: Record<string, string> = {};
  if (token) headers.Authorization = `Bearer ${token}`;
  const res = await fetch(`/api/history${historyQueryString(q)}`, { headers });
  const body = (await res.json().catch(() => ({}))) as WireHistoryResponse & { error?: string };
  if (!res.ok) throw new Error(body.error || `HTTP ${res.status}`);
  return {
    events: Array.isArray(body.events) ? body.events : [],
    windowFirstSeq: Number(body.window_first_seq) || 0,
    windowLastSeq: Number(body.window_last_seq) || 0,
    hasMore: Boolean(body.has_more),
    truncated: Boolean(body.truncated),
  };
}

/** The cursor for the next older page, or undefined when the page has no retained event. */
export function beforeCursor(page: HistoryPage): number | undefined {
  let oldest: number | undefined;
  for (const ev of page.events) {
    if (typeof ev.seq === 'number' && (oldest === undefined || ev.seq < oldest)) oldest = ev.seq;
  }
  return oldest;
}

/** The cursor for the next ascending catch-up page. */
export function sinceCursor(page: HistoryPage): number | undefined {
  let newest: number | undefined;
  for (const ev of page.events) {
    if (typeof ev.seq === 'number' && (newest === undefined || ev.seq > newest)) newest = ev.seq;
  }
  return newest;
}
