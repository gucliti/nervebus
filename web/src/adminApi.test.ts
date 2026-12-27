/// <reference types="vite/client" />
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  AdminError,
  adminReady,
  createEnrollment,
  createEntry,
  deleteEntry,
  describeAdminError,
  listEntries,
} from './adminApi';

function mockFetch(status: number, body?: unknown) {
  const fn = vi.fn(async () => new Response(status === 204 ? null : JSON.stringify(body ?? {}), { status }));
  vi.stubGlobal('fetch', fn);
  return fn;
}

afterEach(() => vi.unstubAllGlobals());

describe('role gating', () => {
  it('needs an admin on a kv bridge before any admin request', () => {
    expect(adminReady({ role: 'admin', auth_source: 'kv' })).toBe(true);
    expect(adminReady({ role: 'admin', auth_source: 'file' })).toBe(false);
    expect(adminReady({ role: 'admin' })).toBe(false);
    expect(adminReady({ role: 'operator', auth_source: 'kv' })).toBe(false);
  });
});

describe('admin requests', () => {
  it('sends a same-origin Bearer request without cookies or caching', async () => {
    const fn = mockFetch(200, { entries: [{ id: 'abc', role: 'agent', name: 'a' }] });
    const entries = await listEntries('tok');
    expect(entries[0].id).toBe('abc');
    const [url, init] = fn.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe('/api/admin/entries'); // relative: same origin
    expect((init.headers as Record<string, string>).Authorization).toBe('Bearer tok');
    expect(init.credentials).toBe('omit');
    expect(init.cache).toBe('no-store');
  });

  it('never puts the token in the URL', async () => {
    const fn = mockFetch(204);
    await deleteEntry('secret-token', 'id/1');
    const [url] = fn.mock.calls[0] as unknown as [string];
    expect(url).toBe('/api/admin/entries/id%2F1');
    expect(url).not.toContain('secret-token');
  });

  it('refuses to issue an admin enrollment without calling the bridge', async () => {
    const fn = mockFetch(201, {});
    await expect(createEnrollment('t', { role: 'admin', name: 'x' })).rejects.toBeInstanceOf(AdminError);
    expect(fn).not.toHaveBeenCalled();
  });

  it('returns the one-time token to the caller', async () => {
    mockFetch(201, { id: 'i', role: 'agent', name: 'n', token: 'nb_once' });
    expect((await createEntry('t', { role: 'agent', name: 'n' })).token).toBe('nb_once');
  });
});

describe('errors', () => {
  it.each([
    [401, /rejected or revoked/],
    [409, /Conflict: refusing to remove the last admin/],
    [503, /KV\) is unavailable/],
    [429, /Too many/],
  ])('describes %i', async (status, want) => {
    mockFetch(status, { error: 'refusing to remove the last admin' });
    const err = await deleteEntry('t', 'x').catch((e: unknown) => e);
    expect(err).toBeInstanceOf(AdminError);
    expect((err as AdminError).status).toBe(status);
    expect(describeAdminError(err)).toMatch(want);
  });

  it('falls back to the HTTP status when the body has no message', async () => {
    mockFetch(500);
    expect(describeAdminError(await listEntries('t').catch((e: unknown) => e))).toBe('HTTP 500');
  });
});

// Source text of every module, read at transform time (no Node typings needed).
const sources = import.meta.glob<string>('./**/*.{ts,tsx}', { query: '?raw', import: 'default', eager: true });

describe('secrets stay in memory', () => {
  const touched = ['./adminApi.ts', './adminController.ts', './identityGate.ts', './principalForm.ts', './components/AdminConsole.tsx', './components/LoginShell.tsx', './App.tsx'];
  it.each(touched)('%s never touches web storage, cookies or the URL', (f) => {
    const src = sources[f];
    expect(src).toBeTruthy();
    for (const banned of ['localStorage', 'sessionStorage', 'document.cookie', 'location.hash', 'location.search', 'history.pushState']) {
      expect(src).not.toContain(banned);
    }
  });

  it('no source file stores a credential', () => {
    const files = Object.entries(sources).filter(([name]) => !name.includes('.test.'));
    expect(files.length).toBeGreaterThan(10);
    for (const [name, src] of files) {
      expect(src, name).not.toMatch(/(local|session)Storage\.setItem\([^)]*(token|code)/i);
    }
  });
});
