// On-demand delivery receipt for the selected event. It is a small state machine with injected
// I/O so cancellation, stale answers and the hide rules can be tested without a DOM. It never
// polls: one fetch when the event is selected, one per Refresh.
import type { Envelope } from './types';

export interface DeliveryReceipt {
  id: string;
  seq: number;
  delivery: 'queue' | 'direct' | 'broadcast';
  ack_model: 'hub_ack' | 'none';
  status: string;
  basis: string;
  owner: { team: string; ws: string; agent: string } | null;
  target: { team: string; ws: string; agent: string } | null;
  redacted: boolean;
  live?: { in_flight: boolean; attempts: number };
  observed_at: string;
}

export type DeliveryFetch =
  | { kind: 'ok'; receipt: DeliveryReceipt }
  | { kind: 'unavailable' } // 403 or 404: not visible to this token, or no longer indexed
  | { kind: 'error'; message: string };

export type DeliveryView =
  | { phase: 'hidden' }
  | { phase: 'loading' }
  | { phase: 'broadcast' }
  | { phase: 'ready'; receipt: DeliveryReceipt }
  | { phase: 'unavailable' }
  | { phase: 'error'; message: string };

export type DeliveryLookup = (id: string, token: string | undefined, signal: AbortSignal) => Promise<DeliveryFetch>;

/** Only routed mail has a receipt; heartbeats and review drafts never do. */
export function hasDelivery(event: Pick<Envelope, 'kind' | 'state'>, enabled: boolean): boolean {
  return enabled && event.kind !== 'event' && event.state !== 'pending_review';
}

/** Real fetch against the same origin; the token only travels in the Authorization header. */
export const fetchDelivery: DeliveryLookup = async (id, token, signal) => {
  try {
    const res = await fetch(`/api/delivery/${encodeURIComponent(id)}`, {
      headers: token ? { Authorization: `Bearer ${token}` } : {},
      cache: 'no-store',
      credentials: 'omit',
      signal,
    });
    if (res.status === 404 || res.status === 403) return { kind: 'unavailable' };
    if (!res.ok) return { kind: 'error', message: `HTTP ${res.status}` };
    return { kind: 'ok', receipt: (await res.json()) as DeliveryReceipt };
  } catch (err) {
    if (signal.aborted) return { kind: 'unavailable' };
    return { kind: 'error', message: err instanceof Error ? err.message : 'request failed' };
  }
};

export class DeliveryController {
  private view: DeliveryView;
  private run = 0;
  private abort: AbortController | null = null;
  private readonly listeners = new Set<() => void>();
  private readonly shown: boolean;

  constructor(
    private readonly event: Pick<Envelope, 'id' | 'kind' | 'state' | 'delivery'>,
    private readonly token: string | undefined,
    enabled: boolean,
    private readonly lookup: DeliveryLookup = fetchDelivery,
  ) {
    this.shown = hasDelivery(event, enabled);
    this.view = !this.shown ? { phase: 'hidden' } : event.delivery === 'broadcast' ? { phase: 'broadcast' } : { phase: 'loading' };
  }

  getView = (): DeliveryView => this.view;

  subscribe = (fn: () => void): (() => void) => {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  };

  private set(view: DeliveryView): void {
    this.view = view;
    this.listeners.forEach((fn) => fn());
  }

  /** Runs the first fetch. Safe to call again after stop() (React StrictMode replays effects). */
  start(): void {
    void this.refresh();
  }

  /** Cancels the request in flight and drops its answer. */
  stop(): void {
    this.run++;
    this.abort?.abort();
    this.abort = null;
  }

  async refresh(): Promise<void> {
    // A broadcast has no ack, so it is shown from the envelope with no request at all.
    if (!this.shown || this.event.delivery === 'broadcast') return;
    this.abort?.abort();
    const mine = ++this.run;
    const ctl = new AbortController();
    this.abort = ctl;
    this.set({ phase: 'loading' });
    const res = await this.lookup(this.event.id, this.token, ctl.signal);
    if (mine !== this.run) return; // superseded by a newer refresh, or stopped
    this.abort = null;
    if (res.kind === 'ok') this.set({ phase: 'ready', receipt: res.receipt });
    else if (res.kind === 'unavailable') this.set({ phase: 'unavailable' });
    else this.set({ phase: 'error', message: res.message });
  }
}

/** One-line wording of a receipt for the compact row. */
export function describeReceipt(r: DeliveryReceipt): string {
  const who = (a: { team: string; ws: string; agent: string }) => `${a.team}/${a.ws}/${a.agent}`;
  const parts = [r.status.replace('_', ' ')];
  if (r.owner) parts.push(`owner ${who(r.owner)}`);
  else if (r.redacted) parts.push('owner hidden');
  if (r.target) parts.push(`target ${who(r.target)}`);
  if (r.live?.in_flight) parts.push(`in flight, attempt ${r.live.attempts}`);
  parts.push(`basis ${r.basis}`);
  return parts.join(' · ');
}
