// Control-plane client for the Admin Console. Every credential it returns (a new token or an
// enrollment code) is handed straight to the caller; nothing here stores anything.
import type { WhoAmI } from './api';

export interface AdminEntry {
  id: string;
  role: string;
  name: string;
  team?: string;
  allowed_teams?: string[];
  allowed_workspaces?: string[];
  /** Teams an agent may send to besides its own; absent means no limit. */
  allowed_target_teams?: string[];
}

export interface AdminEnrollment {
  id: string;
  role: string;
  name: string;
  team?: string;
  allowed_teams?: string[];
  allowed_workspaces?: string[];
  /** Teams an agent may send to besides its own; absent means no limit. */
  allowed_target_teams?: string[];
  created_by: string;
  expires_at: string;
}

export interface PrincipalRequest {
  role: string;
  name: string;
  team?: string;
  allowed_teams?: string[];
  allowed_workspaces?: string[];
  /** Agents only; omitted (never []) when there is no limit. */
  allowed_target_teams?: string[];
}

export class AdminError extends Error {
  readonly status: number;
  constructor(status: number, message: string) {
    super(message);
    this.name = 'AdminError';
    this.status = status;
  }
}

/** True only for an admin on a bridge whose principals live in the KV. */
export function adminReady(who: Pick<WhoAmI, 'role' | 'auth_source'>): boolean {
  return who.role === 'admin' && who.auth_source === 'kv';
}

async function call<T>(method: string, path: string, token: string, body?: unknown): Promise<T> {
  const headers: Record<string, string> = { Authorization: `Bearer ${token}` };
  if (body !== undefined) headers['Content-Type'] = 'application/json';
  const res = await fetch(path, {
    method,
    headers,
    body: body === undefined ? undefined : JSON.stringify(body),
    cache: 'no-store',
    credentials: 'omit',
  });
  if (!res.ok) {
    const parsed = (await res.json().catch(() => ({}))) as { error?: string };
    throw new AdminError(res.status, parsed.error || `HTTP ${res.status}`);
  }
  if (res.status === 204) return undefined as T;
  return (await res.json()) as T;
}

export async function listEntries(token: string): Promise<AdminEntry[]> {
  return (await call<{ entries: AdminEntry[] }>('GET', '/api/admin/entries', token)).entries ?? [];
}

export function createEntry(token: string, req: PrincipalRequest): Promise<AdminEntry & { token: string }> {
  return call('POST', '/api/admin/entries', token, req);
}

export function deleteEntry(token: string, id: string): Promise<void> {
  return call('DELETE', `/api/admin/entries/${encodeURIComponent(id)}`, token);
}

export async function listEnrollments(token: string): Promise<AdminEnrollment[]> {
  return (await call<{ enrollments: AdminEnrollment[] }>('GET', '/api/admin/enrollments', token)).enrollments ?? [];
}

/** An enrollment can never grant admin; the guard here backs the form's own choice list. */
export function createEnrollment(
  token: string,
  req: PrincipalRequest & { ttl_seconds?: number },
): Promise<AdminEnrollment & { code: string }> {
  if (req.role === 'admin') return Promise.reject(new AdminError(400, 'an enrollment cannot grant the admin role'));
  return call('POST', '/api/admin/enrollments', token, req);
}

export function deleteEnrollment(token: string, id: string): Promise<void> {
  return call('DELETE', `/api/admin/enrollments/${encodeURIComponent(id)}`, token);
}

/** Turns a failure into the sentence the console shows. */
export function describeAdminError(err: unknown): string {
  if (!(err instanceof AdminError)) return err instanceof Error ? err.message : 'request failed';
  switch (err.status) {
    case 401:
      return 'The admin token was rejected or revoked. Sign out and enter a valid admin token.';
    case 403:
      return `Forbidden: ${err.message}`;
    case 409:
      return `Conflict: ${err.message}`;
    case 429:
      return 'Too many requests; wait a moment and retry.';
    case 503:
      return 'The auth store (KV) is unavailable. The data plane keeps running; retry shortly.';
    default:
      return err.message;
  }
}
