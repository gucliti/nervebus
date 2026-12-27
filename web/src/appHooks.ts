import { useCallback, useEffect, useMemo, useRef, useState, useSyncExternalStore } from 'react';
import { GateState, IdentityGate } from './identityGate';
import { isAgentOnline } from './reducer';
import { BoardSession } from './boardSession';
import { BoardStore } from './boardStore';
import { fetchHistory } from './historyClient';
import { fetchPresence, fetchReviews, fetchWhoAmI, StreamStatus, subscribeStream } from './api';
import { resolveTeamFocus } from './teamFocus';
import { BusState, EdgeFilter } from './types';

export interface BoardMetrics {
  online: number;
  total: number;
  alerts: number;
  pendingReviews: number;
  pendingCorrs: number;
}

export function computeMetrics(busState: BusState, nowMs: number): BoardMetrics {
  const agents = Array.from(busState.agents.values());
  return {
    online: agents.filter((a) => isAgentOnline(a, nowMs)).length,
    total: agents.length,
    alerts: agents.filter((a) => a.state === 'blocked' || a.state === 'error').length,
    pendingReviews: Array.from(busState.reviews.values()).filter((r) => r.status === 'pending').length,
    pendingCorrs: busState.pendingCorrs.size,
  };
}

// Distinct teams observed on the bus, for the default-team view selector.
export function observedTeams(busState: BusState): string[] {
  const owners = [...busState.workspaces.values(), ...busState.agents.values()];
  return Array.from(new Set(owners.map((o) => o.team).filter((t): t is string => Boolean(t)))).sort();
}

function tierFromLocation(): 1 | 2 {
  if (typeof window === 'undefined') return 1;
  return new URLSearchParams(window.location.search).get('tier') === '2' ? 2 : 1;
}

// useBoardStore creates the session and store once for the component's lifetime.
export function useBoardStore(): { session: BoardSession; store: BoardStore } {
  const sessionRef = useRef<BoardSession | null>(null);
  if (!sessionRef.current) sessionRef.current = new BoardSession();
  const session = sessionRef.current;
  const storeRef = useRef<BoardStore | null>(null);
  if (!storeRef.current) {
    storeRef.current = new BoardStore({
      tier: tierFromLocation(),
      onReviewChange: (draftId, record) => session.recordReviewChange(draftId, record),
    });
  }
  return { session, store: storeRef.current };
}

// useReviewRefresh reloads the authoritative review queue from JetStream. Results from a
// stale token or an older request are dropped; SSE review updates that landed meanwhile are
// replayed from the session overlay before the fetched list is adopted.
export function useReviewRefresh(session: BoardSession, store: BoardStore, onNotice: (msg: string) => void) {
  return useCallback(
    (tok: string | undefined) => {
      const tokenKey = (tok ?? '').trim();
      const handle = session.beginReviewRefresh(tokenKey);
      if (!handle) return;
      fetchReviews(tok)
        .then((items) => {
          if (!session.isCurrentRefresh(handle, tokenKey)) return;
          store.replaceReviews(items, session.reviewOverlaySince(handle));
        })
        .catch((err: Error) => {
          if (!session.isCurrentRefresh(handle, tokenKey)) return;
          onNotice(`Review queue load failed: ${err.message}`);
        });
    },
    [session, store, onNotice],
  );
}

interface FeedDeps {
  token: string;
  session: BoardSession;
  store: BoardStore;
  refreshReviews: (tok: string | undefined) => void;
  onStatus: (s: StreamStatus) => void;
  onNotice: (msg: string) => void;
}

// useBoardFeed subscribes to SSE, loads the newest history page, then progressively backfills
// graph state from the 50k server window. History and live SSE dedupe by seq/id in BoardStore.
export function useBoardFeed({ token, session, store, refreshReviews, onStatus, onNotice }: FeedDeps) {
  useEffect(() => {
    const trimmed = token.trim() || undefined;
    // A new token owns a clean Board: nothing from the previous token may survive.
    if (session.syncToken(token)) store.reset();
    const epoch = session.currentEpoch();
    const current = () => session.isEpoch(epoch);
    refreshReviews(trimmed);
    const loadHistory = () => {
      void fetchHistory({ limit: 200 }, trimmed)
        .then((page) => {
          if (!current()) return;
          store.applyHistoryPage(page, true);
          void store.backfill(trimmed, { isCurrent: current });
        })
        .catch((err: Error) => {
          if (current()) onNotice(`History load failed: ${err.message}`);
        });
    };
    loadHistory();
    return subscribeStream({
      token: trimmed,
      onStatus: (next) => {
        if (current()) onStatus(next);
      },
      onMessage: (env, seq) => {
        if (current()) store.ingest(env, seq);
      },
      onReset: (info) => {
        if (!current()) return;
        onNotice(`Stream ${info.reason}: replayed from seq ${info.first_seq} (after ${info.requested_since}); refreshed reviews & presence`);
        refreshReviews(trimmed);
        loadHistory();
        void fetchPresence(trimmed).then((res) => {
          if (res.ok) store.applyPresence(res.snapshot, Date.now());
        });
      },
    });
  }, [token, refreshReviews, session, store, onStatus, onNotice]);
}

// Polls the review queue every 15s unless the stream reported an auth failure.
export function useReviewPolling(token: string, status: StreamStatus, refreshReviews: (tok: string | undefined) => void) {
  useEffect(() => {
    if (status === 'auth_error') return;
    const trimmed = token.trim() || undefined;
    const id = window.setInterval(() => refreshReviews(trimmed), 15_000);
    return () => window.clearInterval(id);
  }, [token, status, refreshReviews]);
}

export function usePresencePolling(token: string, session: BoardSession, store: BoardStore) {
  useEffect(() => {
    const trimmed = token.trim() || undefined;
    const epoch = session.currentEpoch();
    let stopped = false;
    let timer: number | undefined;
    const poll = () => {
      void fetchPresence(trimmed).then((res) => {
        if (stopped) return;
        if (res.ok) {
          if (session.isEpoch(epoch)) store.applyPresence(res.snapshot, Date.now());
        } else if (res.stop) {
          stopped = true;
          if (timer !== undefined) window.clearInterval(timer);
        }
        // Transient errors hold last-known liveness until TTL expires.
      });
    };
    poll();
    timer = window.setInterval(poll, 12_000);
    return () => {
      stopped = true;
      window.clearInterval(timer);
    };
  }, [token, session, store]);
}

// useIdentityGate owns the one IdentityGate of the page; screens render from its state only.
export function useIdentityGate(): { gate: IdentityGate; state: GateState } {
  const [gate] = useState(
    () =>
      new IdentityGate({
        lookup: (token) => fetchWhoAmI(token || undefined),
        schedule: (fn, ms) => {
          const id = window.setTimeout(fn, ms);
          return () => window.clearTimeout(id);
        },
        debounceMs: 300,
      }),
  );
  const state = useSyncExternalStore(gate.subscribe, gate.getState);
  // The check starts in the effect, not the render, so a StrictMode replay start->stop->start
  // and a discarded render never leave a lookup behind.
  useEffect(() => {
    gate.start('');
    return () => gate.stop();
  }, [gate]);
  return { gate, state };
}

// useTeamFocus defaults the Board to the token's own team while the operator has not chosen
// a team manually.
export function useTeamFocus(token: string) {
  const [teamFocus, setTeamFocus] = useState('');
  const manualRef = useRef(false);
  useEffect(() => {
    let alive = true;
    manualRef.current = false;
    fetchWhoAmI(token.trim() || undefined)
      .then((who) => {
        if (!alive) return;
        const next = resolveTeamFocus(who.team, manualRef.current);
        if (next !== null) setTeamFocus(next);
      })
      .catch((err) => console.warn('msgbus: whoami lookup failed; keeping current team focus', err));
    return () => {
      alive = false;
    };
  }, [token]);
  const chooseTeam = useCallback((team: string) => {
    manualRef.current = true;
    setTeamFocus(team);
  }, []);
  return { teamFocus, chooseTeam };
}

// 1s tick keeps 3s edge animations and 180s presence TTL fresh.
export function useNowTick(): number {
  const [nowMs, setNowMs] = useState(() => Date.now());
  useEffect(() => {
    const id = window.setInterval(() => setNowMs(Date.now()), 1000);
    return () => window.clearInterval(id);
  }, []);
  return nowMs;
}

// useNotice holds a transient toast that dismisses itself after 4s.
export function useNotice(): [string | null, (msg: string | null) => void] {
  const [notice, setNotice] = useState<string | null>(null);
  useEffect(() => {
    if (!notice) return;
    const id = window.setTimeout(() => setNotice(null), 4000);
    return () => window.clearTimeout(id);
  }, [notice]);
  return [notice, setNotice];
}

export interface SharedFilters {
  agentFilter: string | null;
  edgeFilter: EdgeFilter | null;
  traceFilter: string;
  onlyPending: boolean;
  onlyAlerts: boolean;
  drawerTab: 'events' | 'reviews';
}

const NO_FILTERS: SharedFilters = {
  agentFilter: null,
  edgeFilter: null,
  traceFilter: '',
  onlyPending: false,
  onlyAlerts: false,
  drawerTab: 'events',
};

// useSharedFilters owns the filters the canvas, header and drawer share.
export function useSharedFilters() {
  const [f, setF] = useState<SharedFilters>(NO_FILTERS);
  const patch = useCallback((p: Partial<SharedFilters>) => setF((prev) => ({ ...prev, ...p })), []);
  const actions = useMemo(
    () => ({
      setAgentFilter: (agentFilter: string | null) => patch({ agentFilter }),
      setEdgeFilter: (edgeFilter: EdgeFilter | null) => patch({ edgeFilter }),
      setTraceFilter: (traceFilter: string) => patch({ traceFilter }),
      setDrawerTab: (drawerTab: 'events' | 'reviews') => patch({ drawerTab }),
      toggleOnlyPending: () => setF((p) => ({ ...p, onlyPending: !p.onlyPending })),
      toggleOnlyAlerts: () => setF((p) => ({ ...p, onlyAlerts: !p.onlyAlerts })),
      clearAll: () => setF((p) => ({ ...NO_FILTERS, drawerTab: p.drawerTab })),
      // Selecting an edge toggles it, clears the agent filter and shows the event list.
      selectEdge: (filter: EdgeFilter) =>
        setF((p) => ({
          ...p,
          agentFilter: null,
          drawerTab: 'events',
          edgeFilter: p.edgeFilter && p.edgeFilter.kind === filter.kind && p.edgeFilter.label === filter.label ? null : filter,
        })),
      selectAgent: (agentFilter: string) => patch({ edgeFilter: null, agentFilter, drawerTab: 'events' }),
      selectWorkspace: () => patch({ agentFilter: null, edgeFilter: null }),
      // The header pills are exclusive: turning one on turns the other off.
      pillAlerts: () => setF((p) => ({ ...p, drawerTab: 'events', onlyAlerts: !p.onlyAlerts, onlyPending: false })),
      pillPending: () => setF((p) => ({ ...p, drawerTab: 'events', onlyPending: !p.onlyPending, onlyAlerts: false })),
    }),
    [patch],
  );
  return { filters: f, ...actions };
}
