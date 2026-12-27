import { describe, expect, it, vi } from 'vitest';
import type { WhoAmI } from './api';
import { GateDeps, IdentityGate, screenFor } from './identityGate';

const who = (role: WhoAmI['role'], extra: Partial<WhoAmI> = {}): WhoAmI => ({
  auth_enabled: true,
  role,
  name: 'n',
  team: '',
  allowed_workspaces: [],
  ...extra,
});

function started(deps: GateDeps): IdentityGate {
  const g = new IdentityGate(deps);
  g.start('');
  return g;
}

// A lookup whose answers the test settles by hand, in any order.
function harness() {
  const pending: Array<{ token: string; ok: (w: WhoAmI) => void; no: (e: Error) => void }> = [];
  const timers: Array<{ fn: () => void; live: boolean }> = [];
  const lookup = vi.fn(
    (token: string) =>
      new Promise<WhoAmI>((ok, no) => {
        pending.push({ token, ok, no });
      }),
  );
  const deps: GateDeps = {
    lookup,
    debounceMs: 300,
    schedule: (fn) => {
      const t = { fn, live: true };
      timers.push(t);
      return () => {
        t.live = false;
      };
    },
  };
  const fire = () => timers.filter((t) => t.live).forEach((t) => ((t.live = false), t.fn()));
  const flush = () => new Promise((r) => setTimeout(r, 0));
  return { deps, lookup, pending, fire, flush };
}

describe('IdentityGate', () => {
  it('shows nothing until whoami answers, then the matching screen', async () => {
    const h = harness();
    const g = started(h.deps);
    expect(screenFor(g.getState())).toBe('login');
    h.pending[0].ok(who('admin'));
    await h.flush();
    expect(screenFor(g.getState())).toBe('admin');
  });

  it('routes every non-admin role to the board, and an empty token only when whoami accepts it', async () => {
    for (const role of ['agent', 'operator', 'observer'] as const) {
      const h = harness();
      const g = started(h.deps);
      h.pending[0].ok(who(role));
      await h.flush();
      expect(screenFor(g.getState())).toBe('board');
    }
    const h = harness();
    const g = started(h.deps);
    expect(h.lookup).toHaveBeenCalledWith('');
    h.pending[0].ok(who('operator', { auth_enabled: false })); // --no-auth bridge
    await h.flush();
    expect(screenFor(g.getState())).toBe('board');
  });

  it.each([
    ['401', new Error('unauthorized')],
    ['5xx', new Error('HTTP 503')],
    ['network', new TypeError('Failed to fetch')],
  ])('fails closed on %s: no identity, login screen, never the board', async (_n, err) => {
    const h = harness();
    const g = started(h.deps);
    h.pending[0].ok(who('operator')); // the initial empty-token check
    await h.flush();
    expect(screenFor(g.getState())).toBe('board');
    g.setToken('nb_typed');
    h.fire();
    h.pending[1].no(err);
    await h.flush();
    const s = g.getState();
    expect(s.ready).toBeNull();
    expect(screenFor(s)).toBe('login');
    expect(s.error).toBe(err.message);
  });

  it('fails closed for an empty token on an auth bridge', async () => {
    const h = harness();
    const g = started(h.deps);
    h.pending[0].no(new Error('unauthorized'));
    await h.flush();
    expect(screenFor(g.getState())).toBe('login');
  });

  it('sign-out drops the identity in the same call, before any answer arrives', async () => {
    const h = harness();
    const g = started(h.deps);
    h.pending[0].ok(who('admin'));
    await h.flush();
    const seen: string[] = [];
    g.subscribe(() => seen.push(screenFor(g.getState())));
    g.signOut();
    expect(g.getState().ready).toBeNull(); // synchronous, no 300ms window
    expect(screenFor(g.getState())).toBe('login');
    expect(seen[0]).toBe('login');
    expect(h.lookup).toHaveBeenLastCalledWith(''); // the old token is never re-checked
  });

  it('sign-out discards a lookup that was already in flight for the old token', async () => {
    const h = harness();
    const g = started(h.deps);
    h.pending[0].ok(who('admin'));
    await h.flush();
    g.setToken('nb_admin2');
    h.fire();
    g.signOut();
    h.pending[1].ok(who('admin')); // late answer for the pre-sign-out token
    await h.flush();
    expect(g.getState().ready).toBeNull();
    h.pending[2].no(new Error('unauthorized'));
    await h.flush();
    expect(screenFor(g.getState())).toBe('login');
  });

  it('keeps only the newest token when answers arrive out of order', async () => {
    const h = harness();
    const g = started(h.deps);
    h.pending[0].ok(who('operator'));
    await h.flush();
    g.setToken('nb_a');
    h.fire();
    g.setToken('nb_b');
    h.fire();
    expect(h.pending.map((p) => p.token)).toEqual(['', 'nb_a', 'nb_b']);
    h.pending[2].ok(who('admin', { name: 'b' }));
    await h.flush();
    h.pending[1].ok(who('agent', { name: 'a' })); // older answer lands last
    await h.flush();
    expect(g.getState().ready).toMatchObject({ token: 'nb_b', who: { name: 'b' } });
  });

  it('debounces typing: only the last token is looked up', () => {
    const h = harness();
    const g = started(h.deps);
    g.setToken('n');
    g.setToken('nb');
    g.setToken('nb_x');
    h.fire();
    expect(h.pending.map((p) => p.token)).toEqual(['', 'nb_x']);
  });

  it('retry clears the error and looks the token up again', async () => {
    const h = harness();
    const g = started(h.deps);
    h.pending[0].no(new Error('HTTP 503'));
    await h.flush();
    g.retry('nb_t');
    expect(screenFor(g.getState())).toBe('login');
    h.pending[1].ok(who('operator'));
    await h.flush();
    expect(screenFor(g.getState())).toBe('board');
  });

  it('ignores an old answer that lands during the debounce of a newer token', async () => {
    const h = harness();
    const g = started(h.deps);
    h.pending[0].ok(who('operator'));
    await h.flush();
    g.setToken('nb_old');
    h.fire(); // old lookup now in flight
    g.setToken('nb_new'); // debounce running
    h.pending[1].ok(who('admin', { name: 'old' })); // old answer returns first
    await h.flush();
    expect(g.getState().ready).toMatchObject({ token: '' }); // not the stale admin
    h.fire();
    h.pending[2].ok(who('agent', { name: 'new' }));
    await h.flush();
    expect(g.getState().ready).toMatchObject({ token: 'nb_new' });
  });

  it('survives a StrictMode start -> stop -> start replay and drops the first lookup', async () => {
    const h = harness();
    const g = new IdentityGate(h.deps);
    expect(h.lookup).not.toHaveBeenCalled(); // construction alone sends nothing
    g.start('');
    g.stop();
    g.start('');
    h.pending[0].ok(who('admin')); // answer of the cancelled first start
    await h.flush();
    expect(g.getState().ready).toBeNull();
    h.pending[1].ok(who('operator'));
    await h.flush();
    expect(screenFor(g.getState())).toBe('board');
  });
});
