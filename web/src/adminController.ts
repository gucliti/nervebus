// Drives the Admin Console: every request, guard and one-time credential lives here, apart
// from React, so the rules are testable. Credentials are held in `reveal` only until dismissed.
import type { WhoAmI } from './api';
import * as realApi from './adminApi';
import { AdminEnrollment, AdminEntry, adminReady, describeAdminError } from './adminApi';
import { PrincipalForm, validateForm } from './principalForm';

export type AdminApi = Pick<
  typeof realApi,
  'listEntries' | 'createEntry' | 'deleteEntry' | 'listEnrollments' | 'createEnrollment' | 'deleteEnrollment'
>;

export interface Reveal {
  title: string;
  label: string;
  value: string;
  /** Scope facts worth confirming next to the credential, such as a send limit. */
  detail?: string;
}

export interface AdminState {
  entries: AdminEntry[];
  enrollments: AdminEnrollment[];
  error: string | null;
  reveal: Reveal | null;
  busy: boolean;
}

/** The send limit shown beside a new credential; empty when the principal has none. */
function limitDetail(made: { allowed_target_teams?: string[] }, asked: string[] | undefined): string | undefined {
  const list = made.allowed_target_teams?.length ? made.allowed_target_teams : asked;
  return list?.length ? `Send limit: own team and ${list.join(', ')}` : undefined;
}

const INITIAL: AdminState = { entries: [], enrollments: [], error: null, reveal: null, busy: false };

export class AdminController {
  private state: AdminState = INITIAL;
  private disposed = false;
  private epoch = 0; // bumped by dispose: results of an older run are dropped
  private readonly listeners = new Set<() => void>();
  readonly ready: boolean;

  constructor(
    private readonly token: string,
    who: Pick<WhoAmI, 'role' | 'auth_source'>,
    private readonly api: AdminApi = realApi,
  ) {
    this.ready = adminReady(who);
  }

  getState = (): AdminState => this.state;

  subscribe = (fn: () => void): (() => void) => {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  };

  private set(patch: Partial<AdminState>): void {
    if (this.disposed) return;
    this.state = { ...this.state, ...patch };
    this.listeners.forEach((fn) => fn());
  }

  /** Drops the shown credential and stops all later requests and updates (sign-out, token change, unmount). */
  dispose(): void {
    this.disposed = true;
    this.epoch++;
    this.state = INITIAL;
    this.listeners.forEach((fn) => fn());
  }

  /** Runs the first load. Safe to call again after dispose() (React StrictMode replays effects). */
  start(): Promise<void> {
    this.disposed = false;
    return this.refresh();
  }

  dismiss(): void {
    this.set({ reveal: null });
  }

  async refresh(clearError = true): Promise<void> {
    if (!this.ready || this.disposed) return;
    const run = this.epoch;
    try {
      const [entries, enrollments] = await Promise.all([this.api.listEntries(this.token), this.api.listEnrollments(this.token)]);
      if (run !== this.epoch) return;
      this.set(clearError ? { entries, enrollments, error: null } : { entries, enrollments });
    } catch (err) {
      if (run === this.epoch) this.set({ error: describeAdminError(err) });
    }
  }

  // Runs one write, then reloads the lists. A rejected form never reaches the network.
  private async act(work: () => Promise<void>): Promise<boolean> {
    if (!this.ready || this.disposed) return false;
    const run = this.epoch;
    this.set({ busy: true, error: null });
    let ok = true;
    try {
      await work();
    } catch (err) {
      ok = false;
      if (run === this.epoch) this.set({ error: describeAdminError(err) });
    }
    if (run !== this.epoch) return ok; // disposed meanwhile: no reload, no state
    await this.refresh(ok); // keep a failed write's message on screen
    if (run === this.epoch) this.set({ busy: false });
    return ok;
  }

  private reject(error: string): false {
    this.set({ error });
    return false;
  }

  async addEntry(form: PrincipalForm): Promise<boolean> {
    if (!this.ready) return false;
    const v = validateForm(form, 'entry');
    if (!v.ok) return this.reject(v.error);
    return this.act(async () => {
      const made = await this.api.createEntry(this.token, v.request);
      this.set({ reveal: { title: `Token for ${made.role} ${made.name}`, label: 'Token', value: made.token, detail: limitDetail(made, v.request.allowed_target_teams) } });
    });
  }

  async addEnrollment(form: PrincipalForm): Promise<boolean> {
    if (!this.ready) return false;
    const v = validateForm(form, 'enrollment');
    if (!v.ok) return this.reject(v.error);
    return this.act(async () => {
      const made = await this.api.createEnrollment(this.token, { ...v.request, ttl_seconds: v.ttlSeconds });
      this.set({ reveal: { title: `Enrollment code for ${made.role} ${made.name}`, label: 'Code', value: made.code, detail: limitDetail(made, v.request.allowed_target_teams) } });
    });
  }

  removeEntry(id: string): Promise<boolean> {
    return this.act(() => this.api.deleteEntry(this.token, id));
  }

  removeEnrollment(id: string): Promise<boolean> {
    return this.act(() => this.api.deleteEnrollment(this.token, id));
  }
}
