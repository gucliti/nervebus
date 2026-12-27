// The identity gate decides which console a token may reach before any data request exists.
// It is a plain object with injected I/O so its ordering rules can be tested without a DOM.
import type { WhoAmI } from './api';

export interface GateState {
  /** Set only for a token whoami accepted; the Board and console read nothing else. */
  ready: { token: string; who: WhoAmI } | null;
  error: string | null;
  pending: boolean;
}

export interface GateDeps {
  lookup: (token: string) => Promise<WhoAmI>;
  /** Runs fn after ms and returns a canceller. */
  schedule: (fn: () => void, ms: number) => () => void;
  debounceMs: number;
}

export type Screen = 'login' | 'admin' | 'board';

/**
 * Maps a state to the one screen allowed to render. Checking and failed checks share the one
 * login screen; only a verified identity reaches a console or the Board.
 */
export function screenFor(s: GateState): Screen {
  if (s.ready) return s.ready.who.role === 'admin' ? 'admin' : 'board';
  return 'login';
}

export class IdentityGate {
  private state: GateState = { ready: null, error: null, pending: true };
  private seq = 0;
  private cancel: (() => void) | null = null;
  private readonly listeners = new Set<() => void>();

  constructor(private readonly deps: GateDeps) {}

  /** Begins the first check. Safe to call again after stop() (React StrictMode replays effects). */
  start(initialToken = ''): void {
    void this.verify(initialToken);
  }

  /** Cancels the pending debounce and discards any lookup in flight. */
  stop(): void {
    this.cancel?.();
    this.cancel = null;
    this.seq++;
  }

  getState = (): GateState => this.state;

  subscribe = (fn: () => void): (() => void) => {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  };

  /** A typed token is verified after the debounce; the current identity stays until the answer. */
  setToken(raw: string): void {
    this.cancel?.();
    this.seq++; // an answer for the previous token must not land during the debounce
    this.cancel = this.deps.schedule(() => void this.verify(raw), this.deps.debounceMs);
  }

  /** Sign-out drops the identity in the same call, so nothing can use it while the check runs. */
  signOut(): void {
    this.cancel?.();
    this.cancel = null;
    this.seq++;
    this.set({ ready: null, error: null, pending: true });
    void this.verify('');
  }

  retry(raw: string): void {
    this.cancel?.();
    this.cancel = null;
    this.set({ ready: null, error: null, pending: true });
    void this.verify(raw);
  }

  private set(next: GateState): void {
    this.state = next;
    this.listeners.forEach((fn) => fn());
  }

  // A newer verify supersedes an older one, whatever order the answers arrive in. A failure
  // clears the identity: an unverified token is never handed on.
  private async verify(raw: string): Promise<void> {
    const mine = ++this.seq;
    const token = raw.trim();
    if (!this.state.ready) this.set({ ready: null, error: null, pending: true });
    try {
      const who = await this.deps.lookup(token);
      if (mine === this.seq) this.set({ ready: { token, who }, error: null, pending: false });
    } catch (err) {
      if (mine !== this.seq) return;
      const message = err instanceof Error && err.message ? err.message : 'identity check failed';
      this.set({ ready: null, error: message, pending: false });
    }
  }
}
