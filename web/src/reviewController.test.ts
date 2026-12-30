import { describe, expect, it, vi } from 'vitest';
import type { WhoAmI } from './api';
import { ReviewApi, ReviewController, reviewPermissions } from './reviewController';
import { reviewRec } from './testReview';
import type { ReviewRecord } from './types';

const rec = (extra: Partial<ReviewRecord> = {}) => reviewRec('d1', extra);

const who = (extra: Partial<WhoAmI>): WhoAmI =>
  ({ auth_enabled: true, role: 'operator', name: 'n', team: 'a', allowed_workspaces: ['*'], ...extra }) as WhoAmI;

const ALL = { canApprove: true, canReject: true, canWithdraw: true };
const NONE = { canApprove: false, canReject: false, canWithdraw: false };

describe('reviewPermissions', () => {
  it.each([
    ['no identity', undefined, ALL],
    ['auth disabled', who({ auth_enabled: false, role: 'operator' }), ALL],
    ['unrestricted operator', who({}), ALL],
    ['operator with empty workspace list', who({ allowed_workspaces: [] }), ALL],
    ['operator listing the workspace', who({ allowed_workspaces: ['w1'] }), ALL],
    ['operator without the workspace', who({ allowed_workspaces: ['w2'] }), NONE],
    ['operator allowed_teams includes the draft team', who({ team: 'z', allowed_teams: ['a'] }), ALL],
    ['operator own team is implied by allowed_teams', who({ team: 'a', allowed_teams: ['q'] }), ALL],
    ['operator allowed_teams excludes the draft team', who({ team: 'z', allowed_teams: ['q'] }), NONE],
    ['agent of the same team and workspace', who({ role: 'agent', allowed_workspaces: ['w1'] }), { ...NONE, canWithdraw: true }],
    ['agent with a wildcard workspace', who({ role: 'agent', allowed_workspaces: ['*'] }), { ...NONE, canWithdraw: true }],
    ['agent of another team', who({ role: 'agent', team: 'z', allowed_workspaces: ['w1'] }), NONE],
    ['agent of another workspace', who({ role: 'agent', allowed_workspaces: ['w2'] }), NONE],
    ['agent without a team', who({ role: 'agent', team: '', allowed_workspaces: ['*'] }), NONE],
    ['observer', who({ role: 'observer', allowed_workspaces: ['*'] }), NONE],
    ['admin', who({ role: 'admin', allowed_workspaces: [] }), NONE],
  ])('%s', (_n, identity, want) => {
    expect(reviewPermissions(identity, rec())).toEqual(want);
  });
});

function setup(api: Partial<ReviewApi> = {}) {
  const notices: string[] = [];
  const changed = vi.fn();
  const full: ReviewApi = {
    approveReview: vi.fn(async () => ({ approved_by: 'op' })) as unknown as ReviewApi['approveReview'],
    rejectReview: vi.fn(async () => ({ rejected_by: 'op' })) as unknown as ReviewApi['rejectReview'],
    withdrawReview: vi.fn(async () => ({ withdrawn_by: 'pi_fe' })) as unknown as ReviewApi['withdrawReview'],
    ...api,
  };
  const ctl = new ReviewController('tok', { notice: (m) => notices.push(m), changed }, full);
  return { ctl, notices, changed, api: full };
}

const failing = (msg: string) => vi.fn(async () => { throw new Error(msg); });

describe('ReviewController', () => {
  it('drops a second action on the same draft while one is in flight', async () => {
    let release: (v: unknown) => void = () => {};
    const approveReview = vi.fn(() => new Promise((r) => { release = r; })) as unknown as ReviewApi['approveReview'];
    const { ctl, api } = setup({ approveReview });
    const first = ctl.approve(rec());
    expect(ctl.getState().busy.has('d1')).toBe(true);
    await ctl.approve(rec());
    await ctl.withdraw(rec());
    expect(api.approveReview).toHaveBeenCalledTimes(1);
    expect(api.withdrawReview).not.toHaveBeenCalled();
    release({ approved_by: 'op' });
    await first;
    expect(ctl.getState().busy.has('d1')).toBe(false);
  });

  it('keeps other drafts actionable while one is busy', async () => {
    const { ctl, api } = setup({ approveReview: vi.fn(() => new Promise(() => {})) as unknown as ReviewApi['approveReview'] });
    void ctl.approve(rec());
    await ctl.withdraw(rec({ draftId: 'd2' }));
    expect(api.withdrawReview).toHaveBeenCalledWith('d2', 'tok');
  });

  it('refuses to approve an expired draft without a request', async () => {
    const { ctl, api, changed } = setup();
    await ctl.approve(rec({ expired: true }));
    expect(api.approveReview).not.toHaveBeenCalled();
    expect(changed).not.toHaveBeenCalled();
  });

  it('approves with the token and reports the forward target', async () => {
    const { ctl, api, notices, changed } = setup();
    await ctl.approve(rec());
    expect(api.approveReview).toHaveBeenCalledWith('d1', 'tok');
    expect(notices).toEqual(['Approved by op & forwarded to b']);
    expect(changed).toHaveBeenCalledTimes(1);
  });

  it('ignores blank feedback, then rejects and closes the panel', async () => {
    const { ctl, api, notices } = setup();
    ctl.toggleReject('d1');
    ctl.setFeedback('d1', '   ');
    await ctl.reject(rec());
    expect(api.rejectReview).not.toHaveBeenCalled();
    ctl.setFeedback('d1', ' fix it ');
    await ctl.reject(rec());
    expect(api.rejectReview).toHaveBeenCalledWith('d1', 'fix it', 'tok');
    expect(ctl.getState().rejectDraftId).toBeNull();
    expect(ctl.getState().feedback).toEqual({});
    expect(notices).toEqual(['Rejected draft & notified x']);
  });

  it('keeps the typed feedback and the panel when reject fails', async () => {
    const { ctl, notices, changed } = setup({ rejectReview: failing('HTTP 500') as unknown as ReviewApi['rejectReview'] });
    ctl.toggleReject('d1');
    ctl.setFeedback('d1', 'please fix');
    await ctl.reject(rec());
    expect(ctl.getState().feedback).toEqual({ d1: 'please fix' });
    expect(ctl.getState().rejectDraftId).toBe('d1');
    expect(ctl.getState().busy.has('d1')).toBe(false);
    expect(notices).toEqual(['Reject failed: HTTP 500']);
    expect(changed).toHaveBeenCalledTimes(1);
  });

  it.each([
    ['unexpired', rec()],
    ['expired', rec({ expired: true })],
  ])('withdraws an %s pending draft, closes its reject panel and names the actor', async (_n, r) => {
    const { ctl, api, notices } = setup();
    ctl.toggleReject('d1');
    ctl.setFeedback('d1', 'draft text');
    await ctl.withdraw(r);
    expect(api.withdrawReview).toHaveBeenCalledWith('d1', 'tok');
    expect(ctl.getState().rejectDraftId).toBeNull();
    expect(ctl.getState().feedback).toEqual({});
    expect(notices).toEqual(['Withdrawn by pi_fe']);
  });

  it('refreshes the queue and clears busy after a 409, leaving another draft panel open', async () => {
    const { ctl, notices, changed } = setup({ withdrawReview: failing('review draft was already approved') as unknown as ReviewApi['withdrawReview'] });
    ctl.toggleReject('other');
    await ctl.withdraw(rec());
    expect(notices).toEqual(['Withdraw failed: review draft was already approved']);
    expect(ctl.getState().busy.has('d1')).toBe(false);
    expect(ctl.getState().rejectDraftId).toBe('other');
    expect(changed).toHaveBeenCalledTimes(1);
  });

  it('notifies subscribers on each state change until they unsubscribe', async () => {
    const { ctl } = setup();
    const fn = vi.fn();
    const off = ctl.subscribe(fn);
    ctl.toggleReject('d1');
    expect(fn).toHaveBeenCalledTimes(1);
    off();
    ctl.toggleReject('d1');
    expect(fn).toHaveBeenCalledTimes(1);
  });
});
