import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import { AdminConsole, RevealCard } from './AdminConsole';
import type { WhoAmI } from '../api';

const who = (extra: Partial<WhoAmI>): WhoAmI => ({
  auth_enabled: true,
  role: 'admin',
  name: 'root',
  team: '',
  allowed_workspaces: [],
  ...extra,
});

describe('AdminConsole', () => {
  it('on a file-mode bridge shows the hint and no forms (requests are covered in adminController.test.ts)', () => {
    const html = renderToStaticMarkup(<AdminConsole token="t" who={who({ auth_source: 'file' })} onSignOut={() => {}} />);
    expect(html).toContain('-auth-source=kv');
    expect(html).not.toContain('Create entry');
    expect(html).not.toContain('Issue code');
    expect(html).toContain('Sign out');
    expect(html).toContain('root');
  });

  it('on a kv bridge shows both forms; only the entry form offers admin and admin shows no scope fields', () => {
    const html = renderToStaticMarkup(<AdminConsole token="t" who={who({ auth_source: 'kv' })} onSignOut={() => {}} />);
    const enrollForm = html.slice(html.indexOf('aria-label="New enrollment"'));
    expect(html).toContain('Create entry');
    expect(enrollForm).toContain('Issue code');
    expect(enrollForm).not.toContain('<option>admin</option>');
    expect(html.slice(0, html.indexOf('aria-label="New enrollment"'))).toContain('<option>admin</option>');
    expect(html).toContain('aria-label="team"'); // agent is the default role
  });
});

describe('RevealCard', () => {
  it('shows the value once with copy and close controls', () => {
    const html = renderToStaticMarkup(<RevealCard reveal={{ title: 'Token for agent a', label: 'Token', value: 'nb_once' }} onClose={() => {}} />);
    expect(html).toContain('nb_once');
    expect(html).toContain('Copy');
    expect(html).toContain('Close');
    expect(html).toContain('Shown once');
  });
});
