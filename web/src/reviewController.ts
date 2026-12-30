// Behavior of the L2 review queue, apart from React: who may act on a draft (mirroring the
// bridge's RBAC in cmd/bridge/reviews.go) and the per-draft busy/reject/withdraw rules.
import * as realApi from './api';
import type { WhoAmI } from './api';
import { withBusy, withFeedback, withoutFeedback, type BusySet, type FeedbackMap } from './reviewState';
import type { ReviewRecord } from './types';

export interface ReviewPermissions {
  canApprove: boolean;
  canReject: boolean;
  canWithdraw: boolean;
}

const ALL: ReviewPermissions = { canApprove: true, canReject: true, canWithdraw: true };
const NONE: ReviewPermissions = { canApprove: false, canReject: false, canWithdraw: false };

type Scope = Pick<WhoAmI, 'team' | 'allowed_teams' | 'allowed_workspaces'>;

// Operators: an empty or "*" workspace list is unrestricted; allowed_teams (plus the own team)
// restricts teams only when it is non-empty.
function operatorInScope(who: Scope, team: string, ws: string): boolean {
  const teams = who.allowed_teams ?? [];
  const teamOk = teams.length === 0 || team === who.team || teams.includes(team);
  const wsList = who.allowed_workspaces ?? [];
  const wsOk = wsList.length === 0 || wsList.includes('*') || wsList.includes(ws);
  return teamOk && wsOk;
}

function agentOwnsDraft(who: Scope, team: string, ws: string): boolean {
  const wsList = who.allowed_workspaces ?? [];
  return !!who.team && who.team === team && (wsList.includes('*') || wsList.includes(ws));
}

/** What the current identity may do to a draft. Without a verified identity or auth, all three. */
export function reviewPermissions(identity: WhoAmI | undefined, rec: ReviewRecord): ReviewPermissions {
  if (!identity || !identity.auth_enabled) return ALL;
  const { team = '', ws = '' } = rec.draft;
  if (identity.role === 'operator') return operatorInScope(identity, team, ws) ? ALL : NONE;
  if (identity.role === 'agent') return { ...NONE, canWithdraw: agentOwnsDraft(identity, team, ws) };
  return NONE;
}

export interface ReviewState {
  busy: BusySet;
  rejectDraftId: string | null;
  feedback: FeedbackMap;
}

export type ReviewApi = Pick<typeof realApi, 'approveReview' | 'rejectReview' | 'withdrawReview'>;

export interface ReviewHooks {
  notice: (msg: string) => void;
  changed: () => void;
}

export class ReviewController {
  private state: ReviewState = { busy: new Set(), rejectDraftId: null, feedback: {} };
  private readonly listeners = new Set<() => void>();

  constructor(
    private readonly token: string | undefined,
    private readonly hooks: ReviewHooks,
    private readonly api: ReviewApi = realApi,
  ) {}

  getState = (): ReviewState => this.state;

  subscribe = (fn: () => void): (() => void) => {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  };

  private patch(next: Partial<ReviewState>): void {
    this.state = { ...this.state, ...next };
    this.listeners.forEach((fn) => fn());
  }

  toggleReject(id: string): void {
    this.patch({ rejectDraftId: this.state.rejectDraftId === id ? null : id });
  }

  setFeedback(id: string, text: string): void {
    this.patch({ feedback: withFeedback(this.state.feedback, id, text) });
  }

  // Runs one action with the draft marked busy. A second action on the same draft is dropped
  // while one is in flight. The queue refreshes afterwards even on failure (a 409 means stale).
  private async run(id: string, label: string, act: () => Promise<void>): Promise<void> {
    if (this.state.busy.has(id)) return;
    this.patch({ busy: withBusy(this.state.busy, id, true) });
    try {
      await act();
    } catch (err) {
      this.hooks.notice(`${label} failed: ${(err as Error).message}`);
    } finally {
      this.patch({ busy: withBusy(this.state.busy, id, false) });
      this.hooks.changed();
    }
  }

  private closeReject(id: string): void {
    this.patch({
      feedback: withoutFeedback(this.state.feedback, id),
      rejectDraftId: this.state.rejectDraftId === id ? null : this.state.rejectDraftId,
    });
  }

  approve(rec: ReviewRecord): Promise<void> {
    if (rec.expired) return Promise.resolve();
    return this.run(rec.draftId, 'Approve', async () => {
      const res = await this.api.approveReview(rec.draftId, this.token);
      const to = rec.draft.to_team || rec.draft.to_ws || rec.draft.ws;
      this.hooks.notice(`Approved by ${res.approved_by} & forwarded to ${to}`);
    });
  }

  reject(rec: ReviewRecord): Promise<void> {
    const text = (this.state.feedback[rec.draftId] ?? '').trim();
    if (!text) return Promise.resolve();
    return this.run(rec.draftId, 'Reject', async () => {
      await this.api.rejectReview(rec.draftId, text, this.token);
      this.closeReject(rec.draftId);
      this.hooks.notice(`Rejected draft & notified ${rec.draft.from}`);
    });
  }

  /** Withdraw also clears an expired draft, which can no longer be approved. */
  withdraw(rec: ReviewRecord): Promise<void> {
    return this.run(rec.draftId, 'Withdraw', async () => {
      const res = await this.api.withdrawReview(rec.draftId, this.token);
      this.closeReject(rec.draftId);
      this.hooks.notice(`Withdrawn by ${res.withdrawn_by}`);
    });
  }
}
