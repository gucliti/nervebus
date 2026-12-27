export interface FrameBatcherOptions<T> {
  /** Maximum commit frequency. Tier1 is 60Hz; Tier2 is 10Hz. */
  maxHz: number;
  /** Oldest items are dropped when this many items are pending. */
  maxBacklog: number;
  onFlush: (items: T[], dropped: number) => void;
}

/**
 * Mutable frame queue with a hard backlog cap and an explicit dropped-item gap.
 * It never calls onFlush more often than maxHz, so one event loop turn cannot cause
 * an unbounded React commit rate. A dropped oldest frame is reported to the consumer
 * with the next flush, even when that flush has no surviving items.
 */
export class FrameBatcher<T> {
  private queue: T[] = [];
  private head = 0;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private lastFlush = 0;
  private droppedTotal = 0;
  private droppedSinceFlush = 0;
  private maxHz: number;

  constructor(private readonly opts: FrameBatcherOptions<T>) {
    this.maxHz = Math.max(0.1, opts.maxHz);
  }

  get size(): number {
    return this.queue.length - this.head;
  }

  get dropped(): number {
    return this.droppedTotal;
  }

  enqueue(item: T): void {
    this.queue.push(item);
    if (this.size > this.opts.maxBacklog) {
      this.head += 1;
      this.droppedTotal += 1;
      this.droppedSinceFlush += 1;
    }
    this.schedule();
  }

  enqueueMany(items: Iterable<T>): void {
    for (const item of items) this.enqueue(item);
  }

  setMaxHz(maxHz: number): void {
    this.maxHz = Math.max(0.1, maxHz);
    if (this.timer !== null) {
      clearTimeout(this.timer);
      this.timer = null;
      if (this.size > 0 || this.droppedSinceFlush > 0) this.schedule();
    }
  }

  flushNow(): void {
    if (this.timer !== null) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    const items = this.queue.slice(this.head);
    const dropped = this.droppedSinceFlush;
    this.queue = [];
    this.head = 0;
    this.droppedSinceFlush = 0;
    this.lastFlush = Date.now();
    if (items.length > 0 || dropped > 0) this.opts.onFlush(items, dropped);
  }

  stop(): void {
    if (this.timer !== null) {
      clearTimeout(this.timer);
      this.timer = null;
    }
  }

  private schedule(): void {
    if (this.timer !== null) return;
    // setTimeout truncates fractional milliseconds; ceil keeps the commit rate at or below maxHz.
    const interval = Math.ceil(1000 / this.maxHz);
    const delay = Math.max(0, interval - (Date.now() - this.lastFlush));
    this.timer = setTimeout(() => {
      this.timer = null;
      this.flushNow();
    }, delay);
  }
}
