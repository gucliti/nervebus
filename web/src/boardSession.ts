import { ReviewRecord } from './types';

export interface ReviewRefreshHandle {
  token: string;
  epoch: number;
  seq: number;
  version: number;
}

export interface ReviewOverlayEntry {
  draftId: string;
  record: ReviewRecord | null;
}

const MAX_REVIEW_LOG = 500;

/**
 * BoardSession binds Board state to the current token and orders review refreshes.
 * A token change starts a new epoch; every in-flight fetch from an older epoch or an
 * older request is then rejected by isCurrentRefresh.
 */
export class BoardSession {
  private token = '';
  private epoch = 0;
  private seq = 0;
  private version = 0;
  private log: { version: number; draftId: string; record: ReviewRecord | null }[] = [];

  /** Returns true when the token changed (and state must be reset). */
  syncToken(raw: string): boolean {
    const token = raw.trim();
    if (token === this.token) return false;
    this.token = token;
    this.epoch += 1;
    this.seq += 1;
    this.version = 0;
    this.log = [];
    return true;
  }

  currentEpoch(): number {
    return this.epoch;
  }

  isEpoch(epoch: number): boolean {
    return epoch === this.epoch;
  }

  beginReviewRefresh(token: string): ReviewRefreshHandle | null {
    if (token !== this.token) return null;
    this.seq += 1;
    return { token, epoch: this.epoch, seq: this.seq, version: this.version };
  }

  isCurrentRefresh(handle: ReviewRefreshHandle, token: string): boolean {
    return (
      handle.token === token &&
      token === this.token &&
      handle.epoch === this.epoch &&
      handle.seq === this.seq
    );
  }

  /** Records one review change observed from the mutable BoardStore. */
  recordReviewChange(draftId: string, record: ReviewRecord | null): void {
    this.push(draftId, record);
  }

  private push(draftId: string, record: ReviewRecord | null): void {
    this.version += 1;
    this.log.push({ version: this.version, draftId, record });
    if (this.log.length > MAX_REVIEW_LOG) this.log.splice(0, this.log.length - MAX_REVIEW_LOG);
  }

  /** Review updates recorded after the refresh started; they win over the fetched list. */
  reviewOverlaySince(handle: ReviewRefreshHandle): ReviewOverlayEntry[] {
    if (handle.epoch !== this.epoch) return [];
    return this.log
      .filter((entry) => entry.version > handle.version)
      .map((entry) => ({ draftId: entry.draftId, record: entry.record }));
  }
}
