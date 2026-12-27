import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import { ReviewQueue } from './ReviewQueue';
import type { ReviewRecord } from '../types';

function review(id: string, extra: Partial<ReviewRecord> = {}): ReviewRecord {
  return {
    draftId: id,
    status: 'pending',
    draft: { id, ts: '2026-01-01T00:00:00Z', team: 'a', to_team: 'b', from: 'x', kind: 'artifact', summary: id },
    ...extra,
  } as ReviewRecord;
}

function render(reviews: ReviewRecord[]): string {
  return renderToStaticMarkup(
    <ReviewQueue reviews={reviews} onNotice={() => {}} onChanged={() => {}} />,
  );
}

// Opening tag of the button whose label contains `label`.
function buttonTag(html: string, label: string): string {
  const start = html.lastIndexOf('<button', html.indexOf(label));
  return html.slice(start, html.indexOf('>', start) + 1);
}

const DISABLED = / disabled=""/;

describe('ReviewQueue expired drafts', () => {
  it('shows the Expired badge and disables Approve but not Reject', () => {
    const html = render([review('d_old', { expired: true })]);
    expect(html).toContain('Expired');
    expect(buttonTag(html, 'Approve &amp; Forward')).toMatch(DISABLED);
    expect(buttonTag(html, 'Reject')).not.toMatch(DISABLED);
  });

  it('leaves unexpired pending drafts approvable with no badge', () => {
    const html = render([review('d_new')]);
    expect(html).not.toContain('Expired');
    expect(buttonTag(html, 'Approve &amp; Forward')).not.toMatch(DISABLED);
  });

  it('ignores a stray expired flag on a decided draft', () => {
    const html = render([review('d_done', { status: 'rejected', expired: true })]);
    expect(html).not.toContain('Expired');
    expect(html).not.toContain('Approve');
  });
});
