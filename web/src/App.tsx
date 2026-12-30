import React, { useCallback, useMemo, useState, useSyncExternalStore } from 'react';
import { StreamStatus, type WhoAmI } from './api';
import {
  computeMetrics,
  observedTeams,
  useBoardFeed,
  useBoardStore,
  useNotice,
  useNowTick,
  usePresencePolling,
  useReviewPolling,
  useReviewRefresh,
  useSharedFilters,
  useTeamFocus,
  useIdentityGate,
} from './appHooks';
import { buildTraceHighlight } from './filters';
import { screenFor } from './identityGate';
import { ViewMode } from './types';
import { AppHeader } from './components/AppHeader';
import { TopologyCanvas } from './components/TopologyCanvas';
import { ErrorBoundary } from './components/ErrorBoundary';
import { InspectorDrawer } from './components/InspectorDrawer';
import { AdminConsole } from './components/AdminConsole';
import { LoginShell, TokenInput } from './components/LoginShell';

// App decides which console the token belongs to before any data request is made: an admin
// token opens the control-plane console and never touches the Board's data routes, and every
// other token gets the Board, which never calls /api/admin.
export const App: React.FC = () => {
  const [draft, setDraft] = useState('');
  const { gate, state } = useIdentityGate();
  const typeToken = (t: string) => {
    setDraft(t);
    gate.setToken(t);
  };
  const signOut = () => {
    setDraft('');
    gate.signOut(); // drops the verified identity synchronously
  };
  const screen = screenFor(state);
  if (screen === 'login' || !state.ready) {
    return <LoginShell state={state} draft={draft} onDraft={typeToken} onRetry={() => gate.retry(draft)} />;
  }
  if (screen === 'admin') {
    return <AdminConsole key={state.ready.token} token={state.ready.token} who={state.ready.who} onSignOut={signOut} />;
  }
  const deliveryEnabled = state.ready.who.capabilities?.includes('delivery_v1') ?? false;
  return <Board token={state.ready.token} identity={state.ready.who} draftToken={draft} onDraftToken={typeToken} deliveryEnabled={deliveryEnabled} />;
};

const Board: React.FC<{ token: string; identity: WhoAmI; draftToken: string; onDraftToken: (t: string) => void; deliveryEnabled: boolean }> = ({
  token,
  identity,
  draftToken,
  onDraftToken,
  deliveryEnabled,
}) => {
  const [status, setStatus] = useState<StreamStatus>('connecting');
  const [view, setView] = useState<ViewMode>({ level: 'global' });
  const [showTokenInput, setShowTokenInput] = useState(false);
  const [hideOffline, setHideOffline] = useState(false);
  const [notice, setNotice] = useNotice();
  const nowMs = useNowTick();
  const { teamFocus, chooseTeam } = useTeamFocus(token);
  const { filters, ...fx } = useSharedFilters();

  const { session, store } = useBoardStore();
  const snapshot = useSyncExternalStore(store.subscribe, store.getSnapshot);
  const busState = snapshot.state;
  const operatorToken = token.trim() || undefined;

  const refreshReviews = useReviewRefresh(session, store, setNotice);
  useBoardFeed({ token, session, store, refreshReviews, onStatus: setStatus, onNotice: setNotice });
  useReviewPolling(token, status, refreshReviews);
  usePresencePolling(token, session, store);

  const metrics = useMemo(() => computeMetrics(busState, nowMs), [busState, nowMs]);
  const teams = useMemo(() => observedTeams(busState), [busState]);
  const traceHighlight = useMemo(() => buildTraceHighlight(busState, filters.traceFilter), [busState, filters.traceFilter]);

  const { setAgentFilter } = fx;
  const showGlobal = useCallback(() => {
    setView({ level: 'global' });
    setAgentFilter(null);
  }, [setAgentFilter]);
  const changeTeam = useCallback(
    (team: string) => {
      chooseTeam(team);
      setView({ level: 'global' });
    },
    [chooseTeam],
  );

  return (
    <div className="flex h-screen w-screen flex-col bg-slate-50 text-slate-900">
      <AppHeader
        view={view}
        status={status}
        metrics={metrics}
        dropped={snapshot.dropped}
        historyTruncated={snapshot.historyTruncated}
        onlyAlerts={filters.onlyAlerts}
        onlyPending={filters.onlyPending}
        hideOffline={hideOffline}
        teams={teams}
        teamFocus={teamFocus}
        onGlobal={showGlobal}
        onToggleAlerts={fx.pillAlerts}
        onTogglePending={fx.pillPending}
        onShowReviews={() => fx.setDrawerTab('reviews')}
        onToggleHideOffline={() => setHideOffline((v) => !v)}
        onTeamChange={changeTeam}
        onToggleTokenInput={() => setShowTokenInput((v) => !v)}
      />

      {showTokenInput && <TokenInput token={draftToken} onChange={onDraftToken} />}

      {notice && (
        <div className="border-b border-emerald-200 bg-emerald-50 px-4 py-1.5 text-xs font-medium text-emerald-800">
          {notice}
        </div>
      )}

      <main className="flex min-h-0 flex-1">
        <div className="min-w-0 flex-1">
          <TopologyCanvas
            busState={busState}
            version={snapshot.version}
            view={view}
            nowMs={nowMs}
            hideOffline={hideOffline}
            teamFocus={teamFocus || undefined}
            selectedEdge={filters.edgeFilter}
            traceHighlight={traceHighlight}
            onSelectWorkspace={(ws) => {
              setView({ level: 'workspace', ws });
              fx.selectWorkspace();
            }}
            onSelectAgent={fx.selectAgent}
            onSelectEdge={fx.selectEdge}
          />
        </div>

        <ErrorBoundary label="Inspector">
          <InspectorDrawer
            busState={busState}
            agentFilter={filters.agentFilter}
            onClearAgentFilter={() => fx.setAgentFilter(null)}
            edgeFilter={filters.edgeFilter}
            onClearEdgeFilter={() => fx.setEdgeFilter(null)}
            traceFilter={filters.traceFilter}
            onTraceFilterChange={fx.setTraceFilter}
            onlyPending={filters.onlyPending}
            onTogglePending={fx.toggleOnlyPending}
            onlyAlerts={filters.onlyAlerts}
            onToggleAlerts={fx.toggleOnlyAlerts}
            onClearAllFilters={fx.clearAll}
            activeTab={filters.drawerTab}
            onTabChange={fx.setDrawerTab}
            teamFocus={teamFocus || undefined}
            nowMs={nowMs}
            operatorToken={operatorToken}
            identity={identity}
            deliveryEnabled={deliveryEnabled}
            onNotice={setNotice}
            onReviewsChanged={() => refreshReviews(operatorToken)}
            onLoadOlder={() => {
              void store.loadOlder(operatorToken);
            }}
            hasOlder={snapshot.hasOlder}
            dropped={snapshot.dropped}
            historyTruncated={snapshot.historyTruncated}
          />
        </ErrorBoundary>
      </main>
    </div>
  );
};
