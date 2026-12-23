import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  Activity,
  AlertTriangle,
  ArrowLeft,
  Clock,
  Eye,
  EyeOff,
  KeyRound,
  Radio,
  ShieldAlert,
} from 'lucide-react';
import {
  applyEnvelope,
  createInitialBusState,
  isAgentOnline,
  mergePresence,
  mergeReviews,
} from './reducer';
import {
  fetchPresence,
  fetchReviews,
  fetchWhoAmI,
  StreamStatus,
  subscribeStream,
} from './api';
import { buildTraceHighlight } from './filters';
import { EdgeFilter, ViewMode } from './types';
import { TopologyCanvas } from './components/TopologyCanvas';
import { InspectorDrawer } from './components/InspectorDrawer';

const HeaderTogglePill: React.FC<{
  active: boolean;
  hasCount: boolean;
  tone: 'amber' | 'sky';
  title: string;
  onClick: () => void;
  children: React.ReactNode;
}> = ({ active, hasCount, tone, title, onClick, children }) => {
  const toneCls =
    tone === 'amber'
      ? active
        ? 'border-amber-500 bg-amber-100 text-amber-900 ring-2 ring-amber-400/30'
        : hasCount
          ? 'border-amber-300 bg-amber-50 text-amber-800 hover:bg-amber-100'
          : 'border-slate-200 bg-slate-50 text-slate-400 hover:bg-slate-100'
      : active
        ? 'border-sky-500 bg-sky-100 text-sky-900 ring-2 ring-sky-400/30'
        : hasCount
          ? 'border-sky-300 bg-sky-50 text-sky-800 hover:bg-sky-100'
          : 'border-slate-200 bg-slate-50 text-slate-400 hover:bg-slate-100';
  return (
    <button
      type="button"
      onClick={onClick}
      title={title}
      className={`flex items-center gap-1 rounded-full border px-3 py-1 font-medium transition ${toneCls}`}
    >
      {children}
    </button>
  );
};

const HideOfflineToggle: React.FC<{ active: boolean; onToggle: () => void }> = ({
  active,
  onToggle,
}) => (
  <button
    type="button"
    onClick={onToggle}
    className={`flex items-center gap-1 rounded-full border px-3 py-1 font-medium transition ${
      active
        ? 'border-slate-400 bg-slate-200 text-slate-800'
        : 'border-slate-200 bg-slate-50 text-slate-500 hover:bg-slate-100'
    }`}
    title="Toggle hiding offline agents and empty offline workspaces"
  >
    {active ? <EyeOff className="h-3.5 w-3.5" /> : <Eye className="h-3.5 w-3.5" />}
    {active ? 'Offline hidden' : 'Hide offline'}
  </button>
);

const StreamStatusBadge: React.FC<{ status: StreamStatus }> = ({ status }) => {
  const styles =
    status === 'open'
      ? { pill: 'border-emerald-200 bg-emerald-50 text-emerald-700', dot: 'bg-emerald-500', text: status }
      : status === 'auth_error'
        ? { pill: 'border-rose-200 bg-rose-50 text-rose-700', dot: 'bg-rose-500', text: 'auth failed' }
        : { pill: 'border-amber-200 bg-amber-50 text-amber-700', dot: 'bg-amber-500 animate-pulse', text: status };
  return (
    <span className={`flex items-center gap-1.5 rounded-full border px-3 py-1 text-xs font-medium ${styles.pill}`}>
      <span className={`h-2 w-2 rounded-full ${styles.dot}`} />
      {styles.text}
    </span>
  );
};

function usePresencePolling(
  token: string,
  onSnapshot: (snap: Parameters<typeof mergePresence>[1]) => void,
) {
  useEffect(() => {
    const trimmed = token.trim() || undefined;
    let stopped = false;
    let timer: number | undefined;
    const poll = () => {
      void fetchPresence(trimmed).then((res) => {
        if (stopped) return;
        if (res.ok) {
          onSnapshot(res.snapshot);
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
  }, [token, onSnapshot]);
}

export const App: React.FC = () => {
  const [busState, setBusState] = useState(createInitialBusState);
  const [status, setStatus] = useState<StreamStatus>('connecting');
  const [view, setView] = useState<ViewMode>({ level: 'global' });
  const [agentFilter, setAgentFilter] = useState<string | null>(null);
  const [edgeFilter, setEdgeFilter] = useState<EdgeFilter | null>(null);
  const [traceFilter, setTraceFilter] = useState('');
  const [onlyPending, setOnlyPending] = useState(false);
  const [onlyAlerts, setOnlyAlerts] = useState(false);
  const [drawerTab, setDrawerTab] = useState<'events' | 'reviews'>('events');
  const [nowMs, setNowMs] = useState(() => Date.now());
  const [notice, setNotice] = useState<string | null>(null);
  const [token, setToken] = useState<string>('');
  const [showTokenInput, setShowTokenInput] = useState(false);
  const [hideOffline, setHideOffline] = useState(false);
  const [teamFocus, setTeamFocus] = useState<string>('');
  // Tracks whether the operator picked a team manually; if so, /api/whoami must not override it.
  const teamFocusManualRef = useRef(false);

  // Reload the authoritative review queue from JetStream; surface failures instead of an empty panel.
  const refreshReviews = useCallback(
    (tok: string | undefined) => {
      fetchReviews(tok)
        .then((items) => setBusState((prev) => mergeReviews(prev, items)))
        .catch((err: Error) => setNotice(`Review queue load failed: ${err.message}`));
    },
    [],
  );

  // Subscribe to SSE stream and hydrate full L2 review queue from JetStream
  useEffect(() => {
    const trimmed = token.trim() || undefined;
    refreshReviews(trimmed);
    const unsub = subscribeStream({
      token: trimmed,
      onStatus: setStatus,
      onMessage: (env, seq) => {
        setBusState((prev) => applyEnvelope(prev, env, seq, Date.now()));
      },
      onReset: (info) => {
        setNotice(`Stream ${info.reason}: replayed from seq ${info.first_seq} (after ${info.requested_since}); refreshed reviews & presence`);
        refreshReviews(trimmed);
        void fetchPresence(trimmed).then((res) => {
          if (res.ok) setBusState((prev) => mergePresence(prev, res.snapshot, Date.now()));
        });
      },
    });
    return unsub;
  }, [token, refreshReviews]);

  const handlePresenceSnapshot = useCallback(
    (snap: Parameters<typeof mergePresence>[1]) => {
      setBusState((prev) => mergePresence(prev, snap, Date.now()));
    },
    [],
  );
  usePresencePolling(token, handlePresenceSnapshot);

  // Default the Board to the token's own team.
  // Only applies while the operator has not chosen a team manually.
  useEffect(() => {
    let alive = true;
    teamFocusManualRef.current = false;
    fetchWhoAmI(token.trim() || undefined)
      .then((who) => {
        if (alive && !teamFocusManualRef.current && who.team) setTeamFocus(who.team);
      })
      .catch(() => {});
    return () => {
      alive = false;
    };
  }, [token]);

  // 1s tick keeps 3s edge animations and 180s presence TTL fresh
  useEffect(() => {
    const id = window.setInterval(() => setNowMs(Date.now()), 1000);
    return () => window.clearInterval(id);
  }, []);

  // Auto-dismiss transient toast notices
  useEffect(() => {
    if (!notice) return;
    const id = window.setTimeout(() => setNotice(null), 4000);
    return () => window.clearTimeout(id);
  }, [notice]);

  const metrics = useMemo(() => {
    const agents = Array.from(busState.agents.values());
    const online = agents.filter((a) => isAgentOnline(a, nowMs)).length;
    const alerts = agents.filter(
      (a) => a.state === 'blocked' || a.state === 'error',
    ).length;
    const pendingReviews = Array.from(busState.reviews.values()).filter(
      (r) => r.status === 'pending',
    ).length;
    return {
      online,
      total: agents.length,
      alerts,
      pendingReviews,
      pendingCorrs: busState.pendingCorrs.size,
    };
  }, [busState, nowMs]);

  // Distinct teams observed on the bus, for the default-team view selector.
  const teams = useMemo(() => {
    const set = new Set<string>();
    for (const entry of busState.workspaces.values()) {
      if (entry.team) set.add(entry.team);
    }
    for (const a of busState.agents.values()) {
      if (a.team) set.add(a.team);
    }
    return Array.from(set).sort();
  }, [busState]);

  const traceHighlight = useMemo(
    () => buildTraceHighlight(busState, traceFilter),
    [busState, traceFilter],
  );

  const handleSelectEdge = useCallback((filter: EdgeFilter) => {
    setAgentFilter(null);
    setEdgeFilter((prev) =>
      prev &&
      prev.kind === filter.kind &&
      prev.label === filter.label
        ? null
        : filter,
    );
    setDrawerTab('events');
  }, []);

  const handleClearSharedFilters = useCallback(() => {
    setAgentFilter(null);
    setEdgeFilter(null);
    setTraceFilter('');
    setOnlyPending(false);
    setOnlyAlerts(false);
  }, []);

  const handleToggleAlerts = useCallback(() => {
    setDrawerTab('events');
    setOnlyAlerts((v) => !v);
    setOnlyPending(false);
  }, []);

  const handleTogglePending = useCallback(() => {
    setDrawerTab('events');
    setOnlyPending((v) => !v);
    setOnlyAlerts(false);
  }, []);

  return (
    <div className="flex h-screen w-screen flex-col bg-slate-50 text-slate-900">
      {/* Header */}
      <header className="flex h-14 shrink-0 items-center justify-between border-b border-slate-200 bg-white px-4 shadow-xs">
        <div className="flex items-center gap-3">
          <div className="flex items-center gap-2 font-mono text-base font-bold tracking-tight text-slate-900">
            <Radio className="h-4 w-4 text-sky-600" />
            Nervebus
          </div>

          {view.level === 'workspace' ? (
            <button
              onClick={() => {
                setView({ level: 'global' });
                setAgentFilter(null);
              }}
              className="flex items-center gap-1 rounded-lg border border-slate-300 bg-slate-50 px-3 py-1.5 text-sm font-medium text-slate-700 hover:bg-slate-100"
            >
              <ArrowLeft className="h-4 w-4" />
              Global Topology
            </button>
          ) : (
            <span className="text-sm font-medium text-slate-500">Global Topology</span>
          )}

          {view.level === 'workspace' && (
            <span className="font-mono text-sm font-semibold text-indigo-600">
              / {view.ws}
            </span>
          )}
        </div>

        <div className="flex items-center gap-2.5 text-sm">
          <span className="flex items-center gap-1.5 rounded-full border border-slate-200 bg-slate-50 px-3 py-1 font-medium text-slate-700">
            <Activity className="h-3.5 w-3.5 text-emerald-600" />
            {metrics.online}/{metrics.total} online
          </span>

          <HeaderTogglePill
            active={onlyAlerts}
            hasCount={metrics.alerts > 0}
            tone="amber"
            title="Filter blocked/error events"
            onClick={handleToggleAlerts}
          >
            <AlertTriangle className="h-3.5 w-3.5" />
            {metrics.alerts} blocked/err
          </HeaderTogglePill>

          <button
            onClick={() => setDrawerTab('reviews')}
            className={`flex items-center gap-1 rounded-full border px-3 py-1 font-medium transition ${
              metrics.pendingReviews > 0
                ? 'border-purple-300 bg-purple-50 text-purple-800 hover:bg-purple-100'
                : 'border-slate-200 bg-slate-50 text-slate-500 hover:bg-slate-100'
            }`}
          >
            <ShieldAlert className="h-3.5 w-3.5" />
            {metrics.pendingReviews} review
          </button>

          <HeaderTogglePill
            active={onlyPending}
            hasCount={metrics.pendingCorrs > 0}
            tone="sky"
            title="Filter unacknowledged requests & cross-team artifacts"
            onClick={handleTogglePending}
          >
            <Clock className="h-3.5 w-3.5" />
            {metrics.pendingCorrs} pending
          </HeaderTogglePill>

          <HideOfflineToggle active={hideOffline} onToggle={() => setHideOffline((v) => !v)} />

          {(teams.length > 1 || Boolean(teamFocus)) && (
            <select
              value={teamFocus}
              onChange={(e) => {
                teamFocusManualRef.current = true;
                setTeamFocus(e.target.value);
                setView({ level: 'global' });
              }}
              title="Team filter: scopes the canvas, Event Stream and Reviews"
              className="rounded-lg border border-slate-200 bg-white px-2 py-1 text-xs font-medium text-slate-700 focus:border-sky-500 focus:outline-none"
            >
              <option value="">All teams</option>
              {(teamFocus && !teams.includes(teamFocus) ? [teamFocus, ...teams] : teams).map((team) => (
                <option key={team} value={team}>
                  {team}
                </option>
              ))}
            </select>
          )}

          <button
            onClick={() => setShowTokenInput((v) => !v)}
            className="rounded-lg border border-slate-200 bg-white p-2 text-slate-500 hover:bg-slate-100 hover:text-slate-800"
            title="Optional Operator Bearer Token"
          >
            <KeyRound className="h-4 w-4" />
          </button>

          <StreamStatusBadge status={status} />
        </div>
      </header>

      {showTokenInput && (
        <div className="flex items-center gap-2 border-b border-slate-200 bg-slate-100/80 px-4 py-2 text-xs">
          <span className="font-medium text-slate-600">Operator Bearer Token (optional):</span>
          <input
            type="password"
            value={token}
            onChange={(e) => setToken(e.target.value)}
            placeholder="Leave empty for local --no-auth mode"
            className="w-72 rounded border border-slate-300 bg-white px-2.5 py-1 text-xs text-slate-900 focus:border-sky-500 focus:outline-none"
          />
        </div>
      )}

      {notice && (
        <div className="border-b border-emerald-200 bg-emerald-50 px-4 py-1.5 text-xs font-medium text-emerald-800">
          {notice}
        </div>
      )}

      {/* Main Content */}
      <main className="flex min-h-0 flex-1">
        <div className="min-w-0 flex-1">
          <TopologyCanvas
            busState={busState}
            view={view}
            nowMs={nowMs}
            hideOffline={hideOffline}
            teamFocus={teamFocus || undefined}
            selectedEdge={edgeFilter}
            traceHighlight={traceHighlight}
            onSelectWorkspace={(ws) => {
              setView({ level: 'workspace', ws });
              setAgentFilter(null);
              setEdgeFilter(null);
            }}
            onSelectAgent={(agentKey) => {
              setEdgeFilter(null);
              setAgentFilter(agentKey);
              setDrawerTab('events');
            }}
            onSelectEdge={handleSelectEdge}
          />
        </div>

        <InspectorDrawer
          busState={busState}
          agentFilter={agentFilter}
          onClearAgentFilter={() => setAgentFilter(null)}
          edgeFilter={edgeFilter}
          onClearEdgeFilter={() => setEdgeFilter(null)}
          traceFilter={traceFilter}
          onTraceFilterChange={setTraceFilter}
          onlyPending={onlyPending}
          onTogglePending={() => setOnlyPending((v) => !v)}
          onlyAlerts={onlyAlerts}
          onToggleAlerts={() => setOnlyAlerts((v) => !v)}
          onClearAllFilters={handleClearSharedFilters}
          activeTab={drawerTab}
          onTabChange={setDrawerTab}
          teamFocus={teamFocus || undefined}
          operatorToken={token.trim() || undefined}
          onNotice={setNotice}
          onReviewsChanged={() => refreshReviews(token.trim() || undefined)}
        />
      </main>
    </div>
  );
};
