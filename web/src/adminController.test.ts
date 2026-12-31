import { afterEach, describe, expect, it, vi } from 'vitest';
import { AdminApi, AdminController } from './adminController';
import { AdminError } from './adminApi';
import { EMPTY_FORM, PrincipalForm } from './principalForm';

const kv = { role: 'admin', auth_source: 'kv' } as const;
const agentForm: PrincipalForm = { ...EMPTY_FORM, name: 'bot', team: 'team-a', ws: 'ws1' };

function fakeApi(over: Partial<AdminApi> = {}): { api: AdminApi; calls: string[] } {
  const calls: string[] = [];
  const rec =
    <T,>(name: string, value: T) =>
    async () => {
      calls.push(name);
      return value;
    };
  const api: AdminApi = {
    listEntries: rec('listEntries', []),
    listEnrollments: rec('listEnrollments', []),
    createEntry: rec('createEntry', { id: 'i', role: 'agent', name: 'bot', token: 'nb_once' }),
    createEnrollment: rec('createEnrollment', { id: 'e', role: 'agent', name: 'bot', created_by: 'x', expires_at: 't', code: 'nb_enr_once' }),
    deleteEntry: rec('deleteEntry', undefined),
    deleteEnrollment: rec('deleteEnrollment', undefined),
    ...over,
  };
  return { api, calls };
}

afterEach(() => vi.unstubAllGlobals());

describe('AdminController guards', () => {
  it.each([
    ['file', { role: 'admin', auth_source: 'file' }],
    ['no source', { role: 'admin' }],
    ['not admin', { role: 'operator', auth_source: 'kv' }],
  ] as const)('%s: no request of any kind reaches fetch', async (_n, who) => {
    const fetchSpy = vi.fn();
    vi.stubGlobal('fetch', fetchSpy);
    const c = new AdminController('tok', who); // the real adminApi, so a leak would hit fetch
    expect(c.ready).toBe(false);
    await c.refresh();
    await c.addEntry(agentForm);
    await c.addEnrollment(agentForm);
    await c.removeEntry('id');
    await c.removeEnrollment('id');
    expect(fetchSpy).not.toHaveBeenCalled();
  });

  it('on kv, a refresh lists entries and enrollments with the admin token', async () => {
    const { api, calls } = fakeApi();
    const list = vi.fn(async () => []);
    const c = new AdminController('tok', kv, { ...api, listEntries: list });
    await c.refresh();
    expect(list).toHaveBeenCalledWith('tok');
    expect(calls).toContain('listEnrollments');
  });
});

describe('credentials', () => {
  it('shows a new token once, and dismiss drops it', async () => {
    const c = new AdminController('tok', kv, fakeApi().api);
    await c.addEntry(agentForm);
    expect(c.getState().reveal).toMatchObject({ label: 'Token', value: 'nb_once' });
    c.dismiss();
    expect(c.getState().reveal).toBeNull();
    expect(JSON.stringify(c.getState())).not.toContain('nb_once');
  });

  it('shows an enrollment code once', async () => {
    const c = new AdminController('tok', kv, fakeApi().api);
    await c.addEnrollment(agentForm);
    expect(c.getState().reveal).toMatchObject({ label: 'Code', value: 'nb_enr_once' });
  });

  it('sends allowed_target_teams only when given, and shows the limit beside the credential', async () => {
    const seen: unknown[] = [];
    const { api } = fakeApi({
      createEntry: async (_t, req) => {
        seen.push(req);
        return { id: 'i', role: 'agent', name: 'bot', token: 'nb_once', allowed_target_teams: req.allowed_target_teams };
      },
    });
    const c = new AdminController('tok', kv, api);
    await c.addEntry(agentForm);
    expect(seen[0]).not.toHaveProperty('allowed_target_teams');
    expect(c.getState().reveal?.detail).toBeUndefined();
    await c.addEntry({ ...agentForm, targets: 'team-b, team-c' });
    expect(seen[1]).toMatchObject({ allowed_target_teams: ['team-b', 'team-c'] });
    expect(c.getState().reveal?.detail).toBe('Send limit: own team and team-b, team-c');
  });

  it('refuses an invalid limit before any write', async () => {
    const { api, calls } = fakeApi();
    const c = new AdminController('tok', kv, api);
    expect(await c.addEntry({ ...agentForm, targets: '*' })).toBe(false);
    expect(await c.addEnrollment({ ...agentForm, targets: 'a,a' })).toBe(false);
    expect(calls).not.toContain('createEntry');
    expect(calls).not.toContain('createEnrollment');
  });

  it('dispose (sign-out, token change) drops the credential and ignores later results', async () => {
    let release: () => void = () => {};
    const gate = new Promise<void>((r) => (release = r));
    const { api } = fakeApi({
      createEntry: async () => {
        await gate;
        return { id: 'i', role: 'agent', name: 'bot', token: 'nb_late' };
      },
    });
    const c = new AdminController('tok', kv, api);
    const done = c.addEntry(agentForm);
    c.dispose();
    release();
    await done;
    expect(c.getState().reveal).toBeNull();
    expect(JSON.stringify(c.getState())).not.toContain('nb_late');
  });
});

describe('errors', () => {
  it.each([
    [401, /rejected or revoked/],
    [409, /Conflict: refusing to remove the last admin/],
    [503, /KV\) is unavailable/],
  ])('a %i on delete is shown and survives the reload', async (status, want) => {
    const { api } = fakeApi({
      deleteEntry: async () => {
        throw new AdminError(status, 'refusing to remove the last admin');
      },
    });
    const c = new AdminController('tok', kv, api);
    expect(await c.removeEntry('id')).toBe(false);
    expect(c.getState().error).toMatch(want);
    expect(c.getState().busy).toBe(false);
  });

  it('a form the rules reject never reaches the network and shows why', async () => {
    const { api, calls } = fakeApi();
    const c = new AdminController('tok', kv, api);
    expect(await c.addEntry({ ...agentForm, name: 'human_ops' })).toBe(false);
    expect(await c.addEnrollment({ ...agentForm, role: 'admin', ws: '', team: '' })).toBe(false);
    expect(calls).toEqual([]);
    expect(c.getState().error).toMatch(/cannot use role admin/);
  });
});

describe('dispose and restart', () => {
  it('sends nothing after dispose: no refresh, and no reload when an in-flight write finishes', async () => {
    let release: () => void = () => {};
    const hold = new Promise<void>((r) => (release = r));
    const { api, calls } = fakeApi({
      createEntry: async () => {
        await hold;
        return { id: 'i', role: 'agent', name: 'bot', token: 'nb_late' };
      },
    });
    const c = new AdminController('tok', kv, api);
    const done = c.addEntry(agentForm);
    c.dispose();
    await c.refresh();
    expect(calls).toEqual([]);
    release();
    await done;
    expect(calls).toEqual([]); // no listEntries/listEnrollments after the write returned
    expect(await c.removeEntry('x')).toBe(false);
    expect(calls).toEqual([]);
  });

  it('start works again after dispose (StrictMode setup, cleanup, setup)', async () => {
    const { api, calls } = fakeApi();
    const c = new AdminController('tok', kv, api);
    const first = c.start();
    c.dispose();
    await first;
    const afterFirst = calls.length; // the first run's requests were already sent; its result is dropped
    await c.start();
    expect(calls.length).toBe(afterFirst + 2);
    await c.addEntry(agentForm);
    expect(c.getState().reveal).toMatchObject({ value: 'nb_once' });
  });
});

