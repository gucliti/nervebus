// Client-side mirror of internal/authfile validation, so the console refuses a request the
// bridge would reject. The bridge stays the authority; this only saves a round trip.
import type { PrincipalRequest } from './adminApi';

export type FormRole = 'agent' | 'operator' | 'observer' | 'admin';
export type FormKind = 'entry' | 'enrollment';

export interface PrincipalForm {
  role: FormRole;
  name: string;
  team: string;
  teams: string;
  ws: string;
  targets: string; // allowed_target_teams, agents only
  ttl: string; // minutes, enrollments only
}

export const EMPTY_FORM: PrincipalForm = { role: 'agent', name: '', team: '', teams: '', ws: '', targets: '', ttl: '5' };

export interface FieldSet {
  team: boolean;
  teams: boolean;
  ws: boolean;
  targets: boolean;
}

const SCOPE: Record<FormRole, FieldSet> = {
  agent: { team: true, teams: false, ws: true, targets: true },
  operator: { team: false, teams: true, ws: true, targets: false },
  observer: { team: false, teams: true, ws: true, targets: false },
  admin: { team: false, teams: false, ws: false, targets: false },
};

/** Roles a form may offer: an invitation never grants admin. */
export function rolesFor(kind: FormKind): FormRole[] {
  return kind === 'entry' ? ['agent', 'operator', 'observer', 'admin'] : ['agent', 'operator', 'observer'];
}

export function fieldsFor(role: FormRole): FieldSet {
  return SCOPE[role];
}

/** Switching role drops every field the new role does not take, so nothing hidden is submitted. */
export function switchRole(f: PrincipalForm, role: FormRole): PrincipalForm {
  const keep = SCOPE[role];
  return { ...f, role, team: keep.team ? f.team : '', teams: keep.teams ? f.teams : '', ws: keep.ws ? f.ws : '', targets: keep.targets ? f.targets : '' };
}

export function splitList(raw: string): string[] {
  return raw
    .split(',')
    .map((v) => v.trim())
    .filter((v) => v !== '');
}

const TOKEN_RE = /^[a-zA-Z0-9_-]{1,64}$/;
const isHuman = (n: string) => /^human([_-]|$)/i.test(n);

/** Mirrors internal/bus reserved mail-subject workspace tokens (exact, case-sensitive). */
export const RESERVED_WORKSPACES = ['inbox', 'bcast', 'direct'] as const;
const isReservedWorkspace = (ws: string) => (RESERVED_WORKSPACES as readonly string[]).includes(ws);

function badItems(list: string[], allowStar: boolean): string | null {
  const bad = list.find((v) => !(allowStar && v === '*') && !TOKEN_RE.test(v));
  return bad === undefined ? null : bad;
}

export type FormResult =
  | { ok: true; request: PrincipalRequest; ttlSeconds?: number }
  | { ok: false; error: string };

const fail = (error: string): FormResult => ({ ok: false, error });

function scopeError(f: PrincipalForm, team: string, teams: string[], ws: string[]): string | null {
  const allowed = SCOPE[f.role];
  if (!allowed.team && team) return `${f.role} takes no team`;
  if (!allowed.teams && teams.length) return `${f.role} takes no allowed teams`;
  if (!allowed.ws && ws.length) return `${f.role} takes no workspaces`;
  if (f.role === 'agent') {
    if (!TOKEN_RE.test(team)) return 'agent needs a valid team (letters, digits, _ and -)';
    if (ws.length === 0) return 'agent needs at least one workspace';
  }
  if (f.role === 'observer' && (teams.length === 0 || ws.length === 0)) {
    return 'observer needs allowed teams and workspaces (use * for all)';
  }
  const badTeam = badItems(teams, f.role === 'observer');
  if (badTeam !== null) return `invalid team "${badTeam}"`;
  const badWs = badItems(ws, true);
  if (badWs !== null) return `invalid workspace "${badWs}"`;
  const reservedWs = ws.find(isReservedWorkspace);
  return reservedWs === undefined ? null : `workspace "${reservedWs}" is reserved for mail subjects`;
}

// targetError mirrors the bridge for allowed_target_teams: agents only, no "*" (blank means no
// limit), every item a valid token, no duplicates (exact, case-sensitive).
function targetError(role: FormRole, targets: string[]): string | null {
  if (targets.length === 0) return null;
  if (!SCOPE[role].targets) return `${role} takes no allowed target teams`;
  if (targets.includes('*')) return 'allowed target teams cannot be "*"; leave it blank for no limit';
  const bad = badItems(targets, false);
  if (bad !== null) return `invalid target team "${bad}"`;
  const dup = targets.find((v, i) => targets.indexOf(v) !== i);
  return dup === undefined ? null : `duplicate target team "${dup}"`;
}

function ttlSecondsOf(raw: string): number | null | undefined {
  if (raw.trim() === '') return undefined;
  const minutes = Number(raw);
  if (!Number.isFinite(minutes) || minutes <= 0 || minutes > 24 * 60) return null;
  return Math.round(minutes * 60);
}

export function validateForm(f: PrincipalForm, kind: FormKind): FormResult {
  if (!rolesFor(kind).includes(f.role)) return fail(`an ${kind} cannot use role ${f.role}`);
  const name = f.name.trim();
  if (!TOKEN_RE.test(name)) return fail('name is required (letters, digits, _ and -)');
  if ((f.role === 'agent' || f.role === 'admin') && isHuman(name)) return fail(`name "${name}" is reserved for humans`);
  const team = f.team.trim();
  const teams = splitList(f.teams);
  const ws = splitList(f.ws);
  const targets = splitList(f.targets);
  const bad = scopeError(f, team, teams, ws) ?? targetError(f.role, targets);
  if (bad) return fail(bad);
  const request: PrincipalRequest = { role: f.role, name };
  if (team) request.team = team;
  if (teams.length) request.allowed_teams = teams;
  if (ws.length) request.allowed_workspaces = ws;
  if (targets.length) request.allowed_target_teams = targets;
  if (kind === 'entry') return { ok: true, request };
  const ttlSeconds = ttlSecondsOf(f.ttl);
  if (ttlSeconds === null) return fail('ttl must be between 1 and 1440 minutes');
  return { ok: true, request, ttlSeconds };
}
