import { describe, expect, it } from 'vitest';
import { EMPTY_FORM, FormRole, PrincipalForm, fieldsFor, rolesFor, splitList, switchRole, validateForm } from './principalForm';

const form = (extra: Partial<PrincipalForm>): PrincipalForm => ({ ...EMPTY_FORM, name: 'x', ...extra });
const errorOf = (form: PrincipalForm, kind: 'entry' | 'enrollment' = 'entry') => {
  const r = validateForm(form, kind);
  return r.ok ? null : r.error;
};

describe('role-specific fields', () => {
  it('shows only what each role takes', () => {
    expect(fieldsFor('agent')).toEqual({ team: true, teams: false, ws: true, targets: true });
    expect(fieldsFor('operator')).toEqual({ team: false, teams: true, ws: true, targets: false });
    expect(fieldsFor('observer')).toEqual({ team: false, teams: true, ws: true, targets: false });
    expect(fieldsFor('admin')).toEqual({ team: false, teams: false, ws: false, targets: false });
  });

  it('never offers admin for an enrollment', () => {
    expect(rolesFor('enrollment')).not.toContain('admin');
    expect(rolesFor('entry')).toContain('admin');
  });

  it('clears the fields a new role hides', () => {
    const next = switchRole(form({ team: 'a', teams: 'b', ws: 'c' }), 'admin');
    expect([next.team, next.teams, next.ws]).toEqual(['', '', '']);
    const obs = switchRole(form({ team: 'a', teams: 'b', ws: 'c' }), 'observer');
    expect([obs.team, obs.teams, obs.ws]).toEqual(['', 'b', 'c']);
    expect(switchRole(form({ targets: 'x' }), 'operator').targets).toBe('');
    expect(switchRole(form({ targets: 'x' }), 'agent').targets).toBe('x');
  });
});

describe('validation mirrors internal/authfile', () => {
  it('accepts a valid form of each role', () => {
    const ok: Array<[FormRole, Partial<PrincipalForm>]> = [
      ['agent', { team: 'team-a', ws: 'ws1,ws2' }],
      ['operator', { teams: 'a,b', ws: 'w' }],
      ['operator', {}],
      ['observer', { teams: '*', ws: '*' }],
      ['admin', {}],
    ];
    for (const [role, extra] of ok) expect(errorOf(form({ role, ...extra })), role).toBeNull();
  });

  it.each([
    ['empty name', { name: '' }],
    ['bad name', { name: 'bad name' }],
    ['human agent', { name: 'human_ops', team: 't', ws: 'w' }],
    ['agent without team', { ws: 'w' }],
    ['agent without workspace', { team: 't' }],
    ['agent with allowed teams', { team: 't', ws: 'w', teams: 'a' }],
  ])('rejects an agent with %s', (_n, extra) => {
    expect(errorOf(form({ role: 'agent', ...extra }))).not.toBeNull();
  });

  it('rejects observers missing scope or carrying a team', () => {
    expect(errorOf(form({ role: 'observer', ws: '*' }))).toMatch(/allowed teams and workspaces/);
    expect(errorOf(form({ role: 'observer', teams: '*' }))).toMatch(/allowed teams and workspaces/);
    expect(errorOf(form({ role: 'observer', teams: '*', ws: '*', team: 't' }))).toMatch(/takes no team/);
    expect(errorOf(form({ role: 'observer', teams: 'bad team', ws: '*' }))).toMatch(/invalid team/);
  });

  it('rejects an operator star team, as the bridge does, but allows a star workspace', () => {
    expect(errorOf(form({ role: 'operator', teams: '*' }))).toMatch(/invalid team/);
    expect(errorOf(form({ role: 'operator', ws: '*' }))).toBeNull();
  });

  it('rejects any scope or a human name on an admin', () => {
    for (const extra of [{ team: 't' }, { teams: 'a' }, { ws: 'w' }, { name: 'human-1' }]) {
      expect(errorOf(form({ role: 'admin', ...extra }))).not.toBeNull();
    }
  });

  it('refuses an admin enrollment and checks the ttl', () => {
    expect(errorOf(form({ role: 'admin' }), 'enrollment')).toMatch(/cannot use role admin/);
    expect(errorOf(form({ role: 'observer', teams: '*', ws: '*', ttl: '0' }), 'enrollment')).toMatch(/ttl/);
    expect(errorOf(form({ role: 'observer', teams: '*', ws: '*', ttl: '2000' }), 'enrollment')).toMatch(/ttl/);
    const r = validateForm(form({ role: 'observer', teams: '*', ws: '*', ttl: '2' }), 'enrollment');
    expect(r.ok && r.ttlSeconds).toBe(120);
  });

  it.each(['inbox', 'bcast', 'direct'])('rejects reserved workspace %s client-side for every role', (ws) => {
    const cases: Array<Partial<PrincipalForm>> = [
      { role: 'agent', team: 't', ws },
      { role: 'operator', ws },
      { role: 'observer', teams: '*', ws },
    ];
    for (const extra of cases) {
      expect(errorOf(form(extra)), `${extra.role}:${ws}`).toMatch(/reserved for mail subjects/);
    }
  });

  it('allows near-miss workspace names next to reserved tokens', () => {
    for (const ws of ['bcast-1', 'direct2', 'Inbox', 'inbox_x']) {
      expect(errorOf(form({ role: 'agent', team: 't', ws })), ws).toBeNull();
    }
  });

  it('builds a request with only the fields that were given', () => {
    const r = validateForm(form({ role: 'agent', team: ' t ', ws: 'a, b' }), 'entry');
    expect(r).toEqual({ ok: true, request: { role: 'agent', name: 'x', team: 't', allowed_workspaces: ['a', 'b'] } });
  });
});

describe('allowed target teams', () => {
  const agent = (targets: string, kind: 'entry' | 'enrollment' = 'entry') => validateForm(form({ role: 'agent', team: 't', ws: 'w', targets }), kind);

  it('sends a trimmed list for an agent, on entries and enrollments', () => {
    for (const kind of ['entry', 'enrollment'] as const) {
      const r = agent(' team-b, Team-B ,team_c', kind);
      expect(r.ok && r.request.allowed_target_teams).toEqual(['team-b', 'Team-B', 'team_c']);
    }
  });

  it('omits the key when blank, never sending an empty list', () => {
    for (const blank of ['', '  ', ' , ,']) {
      const r = agent(blank);
      expect(r.ok && 'allowed_target_teams' in r.request).toBe(false);
    }
  });

  it('rejects star, bad tokens and duplicates (case-sensitive)', () => {
    expect(agent('*').ok).toBe(false);
    expect(errorOf(form({ role: 'agent', team: 't', ws: 'w', targets: 'a,*' }))).toMatch(/blank for no limit/);
    expect(errorOf(form({ role: 'agent', team: 't', ws: 'w', targets: 'bad team' }))).toMatch(/invalid target team/);
    expect(errorOf(form({ role: 'agent', team: 't', ws: 'w', targets: 'a,b,a' }))).toMatch(/duplicate target team "a"/);
  });

  it('refuses a limit on any role but agent', () => {
    for (const role of ['operator', 'observer', 'admin'] as const) {
      expect(errorOf(form({ role, teams: role === 'admin' ? '' : '*', ws: role === 'admin' ? '' : '*', targets: 'a' })), role).toMatch(/takes no allowed target teams|invalid team/);
    }
    expect(errorOf(form({ role: 'admin', targets: 'a' }))).toMatch(/takes no allowed target teams/);
  });
});

it('splits comma lists', () => {
  expect(splitList(' a, b ,,c ')).toEqual(['a', 'b', 'c']);
  expect(splitList('')).toEqual([]);
});
