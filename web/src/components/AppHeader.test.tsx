import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import { AppHeader } from './AppHeader';

const props = {
  view: { level: 'global' } as const,
  status: 'open' as const,
  metrics: { online: 1, total: 1, alerts: 0, pendingReviews: 0, pendingCorrs: 0 },
  dropped: 0,
  historyTruncated: false,
  onlyAlerts: false,
  onlyPending: false,
  hideOffline: false,
  teams: ['worker-team'],
  teamFocus: '',
  onGlobal: () => {},
  onToggleAlerts: () => {},
  onTogglePending: () => {},
  onShowReviews: () => {},
  onToggleHideOffline: () => {},
  onTeamChange: () => {},
  onToggleTokenInput: () => {},
};

describe('AppHeader narrow viewport reachability', () => {
  it('scrolls horizontally instead of clipping controls and keeps the right group intact', () => {
    const html = renderToStaticMarkup(<AppHeader {...props} />);
    const header = html.slice(0, html.indexOf('>') + 1);
    expect(header).toContain('overflow-x-auto');
    expect(header).toContain('whitespace-nowrap');
    expect(header).not.toContain('overflow-hidden');
    expect(html).toContain('flex shrink-0 items-center gap-2.5 text-sm');
    expect(html).toContain('title="Optional Operator Bearer Token"');
  });
});
