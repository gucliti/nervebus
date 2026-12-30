import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import { ReviewQueue } from './ReviewQueue';
import type { WhoAmI } from '../api';
import { reviewRec } from '../testReview';
import type { ReviewRecord } from '../types';

const review = reviewRec;

function render(reviews: ReviewRecord[], identity?: WhoAmI): string {
  return renderToStaticMarkup(
    <ReviewQueue reviews={reviews} identity={identity} onNotice={() => {}} onChanged={() => {}} />,
  );
}

// Opening tag of the button whose label contains `label`.
function buttonTag(html: string, label: string): string {
  const start = html.lastIndexOf('<button', html.indexOf(label));
  return html.slice(start, html.indexOf('>', start) + 1);
}

const DISABLED = / disabled=""/;

describe('ReviewQueue expired drafts', () => {
  it('shows the Expired badge, disables only Approve and points to Reject or Withdraw', () => {
    const html = render([review('d_old', { expired: true })]);
    expect(html).toContain('Expired');
    const approve = buttonTag(html, 'Approve &amp; Forward');
    expect(approve).toMatch(DISABLED);
    expect(approve).toContain('Draft expired: reject or withdraw it to clear');
    expect(buttonTag(html, 'Reject')).not.toMatch(DISABLED);
    expect(buttonTag(html, 'Withdraw')).not.toMatch(DISABLED);
  });

  it('leaves unexpired pending drafts approvable with no badge', () => {
    const html = render([review('d_new')]);
    expect(html).not.toContain('Expired');
    expect(buttonTag(html, 'Approve &amp; Forward')).not.toMatch(DISABLED);
    expect(buttonTag(html, 'Reject')).not.toMatch(DISABLED);
    expect(buttonTag(html, 'Withdraw')).not.toMatch(DISABLED);
  });

  it('ignores a stray expired flag on a decided draft', () => {
    const html = render([review('d_done', { status: 'rejected', expired: true })]);
    expect(html).not.toContain('Expired');
    expect(html).not.toContain('Approve');
  });
});

const withdrawn = review('d_w', { status: 'withdrawn', withdrawnBy: 'pi_fe', withdrawnAt: '2026-01-02T00:00:00Z' });

describe('ReviewQueue decided drafts', () => {
  it.each(['approved', 'rejected'] as const)('offers no action on a %s draft', (status) => {
    const html = render([review('d_x', { status })]);
    expect(html).not.toContain('Withdraw');
    expect(html).not.toContain('Reject');
  });

  it('shows who withdrew a draft and offers no action', () => {
    const html = render([withdrawn]);
    expect(html).toContain('withdrawn by pi_fe at 2026-01-02T00:00:00Z');
    expect(html).not.toContain('<button');
  });
});

const who = (extra: Partial<WhoAmI>): WhoAmI =>
  ({ auth_enabled: true, role: 'operator', name: 'n', team: 'a', allowed_workspaces: ['*'], ...extra }) as WhoAmI;
const hasButton = (html: string, label: string) => html.includes(label);

describe('ReviewQueue role-aware actions', () => {
  const draft = review('d_r');

  it('offers every action to an operator and with no identity', () => {
    for (const identity of [who({}), undefined]) {
      const html = render([draft], identity);
      expect(['Approve', 'Reject', 'Withdraw'].every((l) => hasButton(html, l))).toBe(true);
    }
  });

  it('offers only Withdraw to an agent of the draft team and workspace', () => {
    const html = render([draft], who({ role: 'agent', allowed_workspaces: ['w1'] }));
    expect(hasButton(html, 'Withdraw')).toBe(true);
    expect(hasButton(html, 'Approve')).toBe(false);
    expect(hasButton(html, 'Reject')).toBe(false);
  });

  it.each([
    ['an agent of another team', who({ role: 'agent', team: 'z', allowed_workspaces: ['w1'] })],
    ['an agent of another workspace', who({ role: 'agent', allowed_workspaces: ['w2'] })],
    ['an observer', who({ role: 'observer' })],
    ['an out-of-scope operator', who({ allowed_workspaces: ['w2'] })],
  ])('hides the whole action bar from %s', (_n, identity) => {
    const html = render([draft], identity);
    expect(html).not.toContain('<button');
    expect(html).toContain('pending');
  });
});
