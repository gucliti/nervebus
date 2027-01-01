import React from 'react';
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
import { StreamStatus } from '../api';
import { ViewMode } from '../types';
import type { BoardMetrics } from '../appHooks';

const PillButton: React.FC<{
  tone: string;
  title?: string;
  onClick: () => void;
  children: React.ReactNode;
}> = ({ tone, title, onClick, children }) => (
  <button
    type="button"
    onClick={onClick}
    title={title}
    className={`flex shrink-0 items-center gap-1 rounded-full border px-3 py-1 font-medium transition ${tone}`}
  >
    {children}
  </button>
);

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
    <PillButton tone={toneCls} title={title} onClick={onClick}>
      {children}
    </PillButton>
  );
};

const HideOfflineToggle: React.FC<{ active: boolean; onToggle: () => void }> = ({
  active,
  onToggle,
}) => (
  <PillButton
    tone={
      active
        ? 'border-slate-400 bg-slate-200 text-slate-800'
        : 'border-slate-200 bg-slate-50 text-slate-500 hover:bg-slate-100'
    }
    title="Toggle hiding offline agents and empty offline workspaces"
    onClick={onToggle}
  >
    {active ? <EyeOff className="h-3.5 w-3.5" /> : <Eye className="h-3.5 w-3.5" />}
    {active ? 'Offline hidden' : 'Hide offline'}
  </PillButton>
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

const ViewCrumb: React.FC<{ view: ViewMode; onGlobal: () => void }> = ({ view, onGlobal }) => {
  if (view.level !== 'workspace') {
    return <span className="text-sm font-medium text-slate-500">Global Topology</span>;
  }
  return (
    <>
      <button
        onClick={onGlobal}
        className="flex items-center gap-1 rounded-lg border border-slate-300 bg-slate-50 px-3 py-1.5 text-sm font-medium text-slate-700 hover:bg-slate-100"
      >
        <ArrowLeft className="h-4 w-4" />
        Global Topology
      </button>
      <span className="font-mono text-sm font-semibold text-indigo-600">/ {view.ws}</span>
    </>
  );
};

const GapBadge: React.FC<{ dropped: number; historyTruncated: boolean }> = ({ dropped, historyTruncated }) => {
  if (dropped <= 0 && !historyTruncated) return null;
  return (
    <span
      className="flex items-center gap-1.5 rounded-full border border-amber-300 bg-amber-50 px-3 py-1 text-xs font-medium text-amber-800"
      title="The Board dropped oldest live frames from its 20k backlog or history was clamped to the 50k window"
    >
      <AlertTriangle className="h-3.5 w-3.5" />
      {dropped > 0 ? `gap: ${dropped} dropped` : 'history truncated'}
    </span>
  );
};

const ReviewPill: React.FC<{ count: number; onClick: () => void }> = ({ count, onClick }) => (
  <PillButton
    tone={
      count > 0
        ? 'border-purple-300 bg-purple-50 text-purple-800 hover:bg-purple-100'
        : 'border-slate-200 bg-slate-50 text-slate-500 hover:bg-slate-100'
    }
    onClick={onClick}
  >
    <ShieldAlert className="h-3.5 w-3.5" />
    {count} review
  </PillButton>
);

const TeamSelect: React.FC<{
  teams: string[];
  teamFocus: string;
  onChange: (team: string) => void;
}> = ({ teams, teamFocus, onChange }) => {
  if (teams.length <= 1 && !teamFocus) return null;
  const options = teamFocus && !teams.includes(teamFocus) ? [teamFocus, ...teams] : teams;
  return (
    <select
      value={teamFocus}
      onChange={(e) => onChange(e.target.value)}
      title="Team filter: scopes the canvas, Event Stream and Reviews"
      className="rounded-lg border border-slate-200 bg-white px-2 py-1 text-xs font-medium text-slate-700 focus:border-sky-500 focus:outline-none"
    >
      <option value="">All teams</option>
      {options.map((team) => (
        <option key={team} value={team}>
          {team}
        </option>
      ))}
    </select>
  );
};

export interface AppHeaderProps {
  view: ViewMode;
  status: StreamStatus;
  metrics: BoardMetrics;
  dropped: number;
  historyTruncated: boolean;
  onlyAlerts: boolean;
  onlyPending: boolean;
  hideOffline: boolean;
  teams: string[];
  teamFocus: string;
  onGlobal: () => void;
  onToggleAlerts: () => void;
  onTogglePending: () => void;
  onShowReviews: () => void;
  onToggleHideOffline: () => void;
  onTeamChange: (team: string) => void;
  onToggleTokenInput: () => void;
}

export const AppHeader: React.FC<AppHeaderProps> = (p) => (
  <header className="flex h-14 shrink-0 items-center justify-between gap-3 overflow-x-auto whitespace-nowrap border-b border-slate-200 bg-white px-4 shadow-xs">
    <div className="flex shrink-0 items-center gap-3">
      <div className="flex items-center gap-2 font-mono text-base font-bold tracking-tight text-slate-900">
        <Radio className="h-4 w-4 text-sky-600" />
        Nervebus
      </div>
      <ViewCrumb view={p.view} onGlobal={p.onGlobal} />
    </div>

    <div className="flex shrink-0 items-center gap-2.5 text-sm">
      <span className="flex items-center gap-1.5 rounded-full border border-slate-200 bg-slate-50 px-3 py-1 font-medium text-slate-700">
        <Activity className="h-3.5 w-3.5 text-emerald-600" />
        {p.metrics.online}/{p.metrics.total} online
      </span>
      <GapBadge dropped={p.dropped} historyTruncated={p.historyTruncated} />
      <HeaderTogglePill
        active={p.onlyAlerts}
        hasCount={p.metrics.alerts > 0}
        tone="amber"
        title="Filter blocked/error events"
        onClick={p.onToggleAlerts}
      >
        <AlertTriangle className="h-3.5 w-3.5" />
        {p.metrics.alerts} blocked/err
      </HeaderTogglePill>
      <ReviewPill count={p.metrics.pendingReviews} onClick={p.onShowReviews} />
      <HeaderTogglePill
        active={p.onlyPending}
        hasCount={p.metrics.pendingCorrs > 0}
        tone="sky"
        title="Filter unacknowledged requests & cross-team artifacts"
        onClick={p.onTogglePending}
      >
        <Clock className="h-3.5 w-3.5" />
        {p.metrics.pendingCorrs} pending
      </HeaderTogglePill>
      <HideOfflineToggle active={p.hideOffline} onToggle={p.onToggleHideOffline} />
      <TeamSelect teams={p.teams} teamFocus={p.teamFocus} onChange={p.onTeamChange} />
      <button
        onClick={p.onToggleTokenInput}
        className="rounded-lg border border-slate-200 bg-white p-2 text-slate-500 hover:bg-slate-100 hover:text-slate-800"
        title="Optional Operator Bearer Token"
      >
        <KeyRound className="h-4 w-4" />
      </button>
      <StreamStatusBadge status={p.status} />
    </div>
  </header>
);
