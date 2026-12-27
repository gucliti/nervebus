import { FrameBatcher } from './frameBatcher';
import { beforeCursor, fetchHistory, HistoryPage } from './historyClient';
import { applyEnvelopeMutable, createInitialBusState, mergePresence } from './reducer';
import { BusState, Envelope, PresenceSnapshot, ReviewRecord } from './types';

export type BoardTier = 1 | 2;

export interface BoardSnapshot {
  state: BusState;
  version: number;
  /** Total live frames dropped by the 20k backlog cap (Tier2/gap indicator). */
  dropped: number;
  tier: BoardTier;
  historyWindowFirst: number;
  historyWindowLast: number;
  historyTruncated: boolean;
  hasOlder: boolean;
  dedupeIds: number;
  dedupeSeqs: number;
}

export interface BoardStoreOptions {
  tier?: BoardTier;
  maxEvents?: number;
  maxBacklog?: number;
  /** Bound for both dedupe sets; default matches the 50k history window. */
  maxDedupe?: number;
  onReviewChange?: (draftId: string, record: ReviewRecord | null) => void;
}

interface Queued {
  env: Envelope;
  seq: number;
}

/**
 * Mutable Board store: maps are updated in place and subscribers see a version bump.
 * Incoming SSE frames enter a capped batcher (Tier1 60Hz, Tier2 10Hz). The event ring is
 * 2k, while history backfill repeatedly applies older pages with retainEvent=false so the
 * graph advances to the 50k window without retaining 50k envelopes.
 */
export class BoardStore {
  readonly state: BusState;
  private version = 0;
  private snapshot: BoardSnapshot;
  private listeners = new Set<() => void>();
  private batcher: FrameBatcher<Queued>;
  private seenIds = new Set<string>();
  private seenSeqs = new Set<number>();
  private seenIdOrder: string[] = [];
  private seenSeqOrder: number[] = [];
  private seenIdHead = 0;
  private seenSeqHead = 0;
  private readonly maxDedupe: number;
  private tier: BoardTier;
  private historyWindowFirst = 0;
  private historyWindowLast = 0;
  private historyTruncated = false;
  private hasOlder = false;

  constructor(private readonly opts: BoardStoreOptions = {}) {
    this.tier = opts.tier ?? 1;
    this.maxDedupe = Math.max(1, opts.maxDedupe ?? 50_000);
    this.state = createInitialBusState();
    this.batcher = new FrameBatcher<Queued>({
      maxHz: this.tier === 2 ? 10 : 60,
      maxBacklog: opts.maxBacklog ?? 20_000,
      onFlush: (items, dropped) => this.commitQueued(items, dropped),
    });
    this.snapshot = this.makeSnapshot();
  }

  private makeSnapshot(): BoardSnapshot {
    return {
      // A fresh top-level wrapper gives React memo dependencies a new identity each
      // commit while all maps/arrays stay shared and mutable (no per-event copies).
      state: { ...this.state },
      version: this.version,
      dropped: this.batcher ? this.batcher.dropped : 0,
      tier: this.tier,
      historyWindowFirst: this.historyWindowFirst,
      historyWindowLast: this.historyWindowLast,
      historyTruncated: this.historyTruncated,
      hasOlder: this.hasOlder,
      dedupeIds: this.seenIds.size,
      dedupeSeqs: this.seenSeqs.size,
    };
  }

  /** Stable useSyncExternalStore-compatible accessors. */
  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };

  getSnapshot = (): BoardSnapshot => this.snapshot;

  private notify(): void {
    this.version += 1;
    this.snapshot = this.makeSnapshot();
    for (const listener of this.listeners) listener();
  }

  dispose(): void {
    this.batcher.stop();
    this.listeners.clear();
  }

  setTier(tier: BoardTier): void {
    if (this.tier === tier) return;
    this.tier = tier;
    this.batcher.setMaxHz(tier === 2 ? 10 : 60);
    this.notify();
  }

  reset(next: BusState = createInitialBusState()): void {
    this.batcher.flushNow();
    const replace = (target: BusState, source: BusState) => {
      target.events = source.events;
      target.eventOrder = source.eventOrder;
      target.agents = source.agents;
      target.workspaces = source.workspaces;
      target.edges = source.edges;
      target.crossWs = source.crossWs;
      target.crossTeam = source.crossTeam;
      target.reviews = source.reviews;
      target.traces = source.traces;
      target.pendingCorrs = source.pendingCorrs;
      target.lastSeq = source.lastSeq;
    };
    replace(this.state, next);
    this.seenIds.clear();
    this.seenSeqs.clear();
    this.seenIdOrder = [];
    this.seenSeqOrder = [];
    this.seenIdHead = 0;
    this.seenSeqHead = 0;
    this.historyWindowFirst = 0;
    this.historyWindowLast = 0;
    this.historyTruncated = false;
    this.hasOlder = false;
    this.notify();
  }

  /** Live SSE frame: queued and committed at the selected tier frequency. */
  ingest(env: Envelope, seq: number): void {
    this.batcher.enqueue({ env, seq });
  }

  /** Apply a history page. retain=false is used by graph backfill. */
  applyHistoryPage(page: HistoryPage, retain = true): void {
    let applied = false;
    const events = [...page.events].sort((a, b) => (a.seq ?? 0) - (b.seq ?? 0));
    for (const env of events) {
      const seq = env.seq ?? 0;
      if (this.applyOne(env, seq, retain)) applied = true;
    }
    this.historyWindowFirst = page.windowFirstSeq;
    this.historyWindowLast = page.windowLastSeq;
    this.historyTruncated = this.historyTruncated || page.truncated;
    if (retain) {
      this.hasOlder = page.hasMore;
      this.sortEventOrder();
    }
    void applied;
    this.notify();
  }

  /** Loads one older event-list page via before_seq. */
  async loadOlder(token?: string, limit = 200): Promise<HistoryPage | null> {
    let oldest: number | undefined;
    for (const id of this.state.eventOrder) {
      const seq = this.state.events.get(id)?.seq;
      if (typeof seq === 'number' && (oldest === undefined || seq < oldest)) oldest = seq;
    }
    if (oldest === undefined) return null;
    const page = await fetchHistory({ beforeSeq: oldest, limit }, token);
    this.applyHistoryPage(page, true);
    return page;
  }

  /**
   * Progressive ascending graph backfill from window_first to window_last. Pages are
   * requested newest? No: since_seq walks forward in seq order, so derived graph maps
   * receive events oldest-first. Event objects are not retained.
   */
  async backfill(
    token?: string,
    opts: { limit?: number; maxPages?: number; isCurrent?: () => boolean } = {},
  ): Promise<{ pages: number; applied: number }> {
    const limit = Math.max(1, Math.min(500, opts.limit ?? 500));
    const maxPages = opts.maxPages ?? 200;
    let cursor = this.historyWindowFirst > 0 ? this.historyWindowFirst - 1 : 0;
    let pages = 0;
    let applied = 0;
    while (pages < maxPages) {
      if (opts.isCurrent && !opts.isCurrent()) break;
      const page = await fetchHistory({ sinceSeq: cursor, limit }, token);
      if (opts.isCurrent && !opts.isCurrent()) break;
      if (page.events.length === 0) {
        if (page.hasMore && page.windowLastSeq > cursor) {
          // A bounded scan can return an empty filtered page; advance to avoid a spin.
          cursor = page.windowLastSeq;
          pages += 1;
          continue;
        }
        break;
      }
      const before = this.seenIds.size;
      this.applyHistoryPage(page, false);
      applied += this.seenIds.size - before;
      pages += 1;
      let next = cursor;
      for (const ev of page.events) {
        if (typeof ev.seq === 'number' && ev.seq > next) next = ev.seq;
      }
      if (next <= cursor) break;
      cursor = next;
      if (this.historyWindowLast > 0 && cursor >= this.historyWindowLast) break;
      if (!page.hasMore && page.events.length < limit) break;
    }
    return { pages, applied };
  }

  private isDuplicate(env: Envelope, seq: number): boolean {
    if (seq > 0 && this.seenSeqs.has(seq)) return true;
    return this.seenIds.has(env.id);
  }

  private remember(env: Envelope, seq: number): void {
    this.seenIds.add(env.id);
    this.seenIdOrder.push(env.id);
    if (seq > 0) {
      this.seenSeqs.add(seq);
      this.seenSeqOrder.push(seq);
    }
    while (this.seenIdOrder.length - this.seenIdHead > this.maxDedupe) {
      const old = this.seenIdOrder[this.seenIdHead++];
      this.seenIds.delete(old);
    }
    while (this.seenSeqOrder.length - this.seenSeqHead > this.maxDedupe) {
      const old = this.seenSeqOrder[this.seenSeqHead++];
      this.seenSeqs.delete(old);
    }
    if (this.seenIdHead > 1024 && this.seenIdHead * 2 > this.seenIdOrder.length) {
      this.seenIdOrder = this.seenIdOrder.slice(this.seenIdHead);
      this.seenIdHead = 0;
    }
    if (this.seenSeqHead > 1024 && this.seenSeqHead * 2 > this.seenSeqOrder.length) {
      this.seenSeqOrder = this.seenSeqOrder.slice(this.seenSeqHead);
      this.seenSeqHead = 0;
    }
  }

  private applyOne(env: Envelope, seq: number, retain: boolean): boolean {
    if (!env?.id) return false;
    if (this.isDuplicate(env, seq)) return false;
    if (seq > 0) env.seq = seq;
    const changed = applyEnvelopeMutable(this.state, env, seq, Date.now(), {
      retainEvent: retain,
      maxEvents: this.opts.maxEvents ?? 2_000,
      onReviewChange: this.opts.onReviewChange,
    });
    if (!changed) return false;
    this.remember(env, seq);
    if (seq > this.historyWindowLast) this.historyWindowLast = seq;
    return true;
  }

  private commitQueued(items: Queued[], dropped: number): void {
    let applied = false;
    for (const item of items) {
      if (this.applyOne(item.env, item.seq, true)) applied = true;
    }
    if (applied || dropped > 0) {
      // Live SSE is already ascending; history pages sort explicitly when retained.
      this.notify();
    }
  }

  private sortEventOrder(): void {
    const order = this.state.eventOrder;
    order.sort((a, b) => (this.state.events.get(a)?.seq ?? 0) - (this.state.events.get(b)?.seq ?? 0));
  }

  applyPresence(snapshot: PresenceSnapshot, nowMs = Date.now()): void {
    const next = mergePresence(this.state, snapshot, nowMs);
    if (next !== this.state) {
      // Presence is occasional; adopt its derived maps without touching the event ring.
      this.state.agents = next.agents;
      this.state.workspaces = next.workspaces;
      this.notify();
    }
  }

  replaceReviews(items: ReviewRecord[], overlay: { draftId: string; record: ReviewRecord | null }[]): void {
    const map = new Map<string, ReviewRecord>();
    for (const item of items) map.set(item.draftId, item);
    for (const entry of overlay) {
      if (entry.record === null) map.delete(entry.draftId);
      else map.set(entry.draftId, entry.record);
    }
    this.state.reviews = map;
    this.notify();
  }

  /** Test/debug helper: flush pending queued frames immediately. */
  flush(): void {
    this.batcher.flushNow();
  }

  /** Test/debug helper: events to render (newest-last, display newest 200). */
  visibleEvents(limit = 200): Envelope[] {
    const out: Envelope[] = [];
    for (let i = this.state.eventOrder.length - 1; i >= 0 && out.length < limit; i--) {
      const env = this.state.events.get(this.state.eventOrder[i]);
      if (env) out.push(env);
    }
    return out.reverse();
  }
}

export { beforeCursor };
