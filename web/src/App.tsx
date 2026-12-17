import React, { useCallback, useEffect, useMemo, useState } from 'react';
import {
  Activity,
  AlertTriangle,
  ArrowLeft,
  Clock,
  KeyRound,
  Radio,
  ShieldAlert,
} from 'lucide-react';
import {
  applyEnvelope,
  createInitialBusState,
  isAgentOnline,
  mergeReviews,
} from './reducer';
import { fetchReviews, StreamStatus, subscribeStream } from './api';
import { ViewMode } from './types';
import { TopologyCanvas } from './components/TopologyCanvas';
import { InspectorDrawer } from './components/InspectorDrawer';

export const App: React.FC = () => {
  const [busState, setBusState] = useState(createInitialBusState);
  const [status, setStatus] = useState<StreamStatus>('connecting');
  const [view, setView] = useState<ViewMode>({ level: 'global' });
  const [agentFilter, setAgentFilter] = useState<string | null>(null);
  const [drawerTab, setDrawerTab] = useState<'events' | 'reviews'>('events');
  const [nowMs, setNowMs] = useState(() => Date.now());
  const [notice, setNotice] = useState<string | null>(null);
  const [token, setToken] = useState<string>('');
  const [showTokenInput, setShowTokenInput] = useState(false);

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
    });
    return unsub;
  }, [token, refreshReviews]);

  // 1s tick keeps 3s edge animations and 120s presence TTL fresh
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

          <span
            className={`flex items-center gap-1 rounded-full border px-3 py-1 font-medium transition ${
              metrics.alerts > 0
                ? 'border-amber-300 bg-amber-50 text-amber-800'
                : 'border-slate-200 bg-slate-50 text-slate-400'
            }`}
          >
            <AlertTriangle className="h-3.5 w-3.5" />
            {metrics.alerts} blocked/err
          </span>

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

          <span
            className={`flex items-center gap-1 rounded-full border px-3 py-1 font-medium transition ${
              metrics.pendingCorrs > 0
                ? 'border-sky-300 bg-sky-50 text-sky-800'
                : 'border-slate-200 bg-slate-50 text-slate-400'
            }`}
          >
            <Clock className="h-3.5 w-3.5" />
            {metrics.pendingCorrs} pending
          </span>

          <button
            onClick={() => setShowTokenInput((v) => !v)}
            className="rounded-lg border border-slate-200 bg-white p-2 text-slate-500 hover:bg-slate-100 hover:text-slate-800"
            title="Optional Operator Bearer Token"
          >
            <KeyRound className="h-4 w-4" />
          </button>

          <span
            className={`flex items-center gap-1.5 rounded-full border px-3 py-1 text-xs font-medium ${
              status === 'open'
                ? 'border-emerald-200 bg-emerald-50 text-emerald-700'
                : 'border-amber-200 bg-amber-50 text-amber-700'
            }`}
          >
            <span
              className={`h-2 w-2 rounded-full ${
                status === 'open' ? 'bg-emerald-500' : 'bg-amber-500 animate-pulse'
              }`}
            />
            {status}
          </span>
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
            onSelectWorkspace={(ws) => {
              setView({ level: 'workspace', ws });
              setAgentFilter(null);
            }}
            onSelectAgent={(agentKey) => {
              setAgentFilter(agentKey);
              setDrawerTab('events');
            }}
          />
        </div>

        <InspectorDrawer
          busState={busState}
          agentFilter={agentFilter}
          onClearAgentFilter={() => setAgentFilter(null)}
          activeTab={drawerTab}
          onTabChange={setDrawerTab}
          operatorToken={token.trim() || undefined}
          onNotice={setNotice}
          onReviewsChanged={() => refreshReviews(token.trim() || undefined)}
        />
      </main>
    </div>
  );
};
