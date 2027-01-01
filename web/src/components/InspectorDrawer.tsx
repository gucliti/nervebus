import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  AlertTriangle,
  Clock,
  ExternalLink,
  Filter,
  Send,
  ShieldAlert,
  X,
} from 'lucide-react';
import { BusState, EdgeFilter, Envelope, EnvelopeKind } from '../types';
import { matchesEventFilter, pendingCorrKey } from '../filters';
import { postEvent, type WhoAmI } from '../api';
import { buildL1Reply, l1ReplyTarget } from '../reply';
import { EventBadges } from './EventBadges';
import { ReviewQueue } from './ReviewQueue';
import { safeHref } from '../safeUrl';
import { safeFormatJSON } from '../safeJson';
import { ErrorBoundary } from './ErrorBoundary';
import { DeliveryRow } from './DeliveryRow';

const DRAWER_WIDTH_KEY = 'msgbus_drawer_width_v1';
const DEFAULT_DRAWER_WIDTH = 460;
const MIN_DRAWER_WIDTH = 320;
const DEFAULT_DETAIL_HEIGHT = 280;
const MIN_DETAIL_HEIGHT = 160;


function saveDrawerWidth(width: number): void {
  try {
    window.localStorage.setItem(DRAWER_WIDTH_KEY, String(Math.round(width)));
  } catch (err) {
    console.warn('msgbus: failed to persist drawer width', err);
  }
}

function loadDrawerWidth(): number {
  try {
    const raw = window.localStorage.getItem(DRAWER_WIDTH_KEY);
    const n = raw ? Number(raw) : NaN;
    if (!Number.isNaN(n) && n >= MIN_DRAWER_WIDTH) {
      return Math.min(n, Math.max(MIN_DRAWER_WIDTH, window.innerWidth - 280));
    }
  } catch (err) {
    console.warn('msgbus: failed to load drawer width', err);
  }
  return DEFAULT_DRAWER_WIDTH;
}

function beginPointerResize(opts: {
  axis: 'x' | 'y';
  startCoord: number;
  startSize: number;
  min: number;
  max: () => number;
  setActive: (active: boolean) => void;
  setSize: (size: number) => void;
  onFinish?: () => void;
}) {
  const { axis, startCoord, startSize, min, max, setActive, setSize, onFinish } = opts;
  setActive(true);
  document.body.style.userSelect = 'none';
  document.body.style.cursor = axis === 'x' ? 'col-resize' : 'row-resize';

  const onMove = (ev: PointerEvent) => {
    const coord = axis === 'x' ? ev.clientX : ev.clientY;
    const next = Math.min(max(), Math.max(min, startSize + (startCoord - coord)));
    setSize(next);
  };

  const onUp = () => {
    setActive(false);
    document.body.style.userSelect = '';
    document.body.style.cursor = '';
    onFinish?.();
    window.removeEventListener('pointermove', onMove);
    window.removeEventListener('pointerup', onUp);
  };

  window.addEventListener('pointermove', onMove);
  window.addEventListener('pointerup', onUp);
}

const KIND_CHIPS: Array<'all' | EnvelopeKind> = ['all', 'request', 'response', 'artifact', 'event'];


interface EventListItemProps {
  env: Envelope;
  isSelected: boolean;
  isPendingCorr: boolean;
  nowMs: number;
  onSelect: (id: string) => void;
  onSelectTrace: (traceId: string) => void;
}

const EventListItem = React.memo(({
  env,
  isSelected,
  isPendingCorr,
  nowMs,
  onSelect,
  onSelectTrace,
}: EventListItemProps) => (
  <div
    onClick={() => onSelect(env.id)}
    className={`cursor-pointer p-3.5 text-sm transition ${
      isSelected ? 'bg-sky-50/90' : 'hover:bg-slate-50'
    }`}
  >
    <div className="flex items-center justify-between gap-2">
      <EventBadges env={env} isPendingCorr={isPendingCorr} nowMs={nowMs} />
      <span className="shrink-0 font-mono text-xs text-slate-500">
        {env.ts.slice(11, 19)}
      </span>
    </div>

    <div className="mt-1.5 truncate font-mono text-sm font-semibold text-slate-900">
      {env.from} <span className="text-xs font-normal text-slate-500">({env.ws})</span>
      {env.to ? <> → {env.to}{env.to_ws ? <span className="text-xs font-normal text-slate-500"> ({env.to_ws})</span> : null}</> : null}
    </div>

    {env.summary && (
      <div className="mt-1 line-clamp-2 text-sm leading-snug text-slate-700">
        {env.summary}
      </div>
    )}

    {env.trace_id && (
      <button
        onClick={(e) => {
          e.stopPropagation();
          onSelectTrace(env.trace_id || '');
        }}
        className="mt-1.5 font-mono text-xs font-medium text-sky-600 hover:underline"
      >
        trace:{env.trace_id}
      </button>
    )}
  </div>
));

interface EventDetailPaneProps {
  event: Envelope;
  height: number;
  resizingV: boolean;
  onStartResizeV: (e: React.PointerEvent) => void;
  onClose: () => void;
  operatorToken?: string;
  identity?: WhoAmI;
  deliveryEnabled?: boolean;
  onNotice: (msg: string) => void;
}

export const EventDetailPane: React.FC<EventDetailPaneProps> = ({
  event,
  height,
  resizingV,
  onStartResizeV,
  onClose,
  operatorToken,
  identity,
  deliveryEnabled,
  onNotice,
}) => {
  const [replyText, setReplyText] = useState('');
  const [sending, setSending] = useState(false);

  const built = buildL1Reply(event, replyText.trim());

  const handleSendReply = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!replyText.trim() || !built.ok) return;
    setSending(true);
    try {
      const target = l1ReplyTarget(event);
      await postEvent(built.envelope, operatorToken);
      setReplyText('');
      onNotice(`Sent L1 human reply to ${target.team}/${target.ws}/${target.agent}`);
    } catch (err) {
      onNotice(`Reply failed: ${(err as Error).message}`);
    } finally {
      setSending(false);
    }
  };

  return (
    <div
      style={{ height }}
      className="relative flex shrink-0 flex-col border-t border-slate-200 bg-slate-50 p-3.5 text-sm"
    >
      <div
        role="separator"
        aria-orientation="horizontal"
        title="Drag to resize detail pane"
        onPointerDown={onStartResizeV}
        className={`absolute inset-x-0 -top-1 z-20 flex h-2.5 cursor-row-resize items-center justify-center ${
          resizingV ? 'bg-sky-500/20' : 'hover:bg-sky-500/10'
        }`}
      >
        <div
          className={`h-1 w-10 rounded-full transition ${
            resizingV ? 'bg-sky-500' : 'bg-slate-300 hover:bg-sky-500'
          }`}
        />
      </div>

      <div className="flex shrink-0 items-center justify-between">
        <span className="font-mono text-xs font-semibold text-sky-700">{event.id}</span>
        <button onClick={onClose} className="text-slate-400 hover:text-slate-700">
          <X className="h-4 w-4" />
        </button>
      </div>

      <DeliveryRow event={event} token={operatorToken} enabled={!!deliveryEnabled} />

      {event.refs && event.refs.length > 0 && (
        <div className="mt-2 shrink-0 space-y-1">
          {event.refs.map((r, i) => {
            const href = safeHref(r.uri);
            return href ? (
              <a
                key={i}
                href={href}
                target="_blank"
                rel="noopener noreferrer"
                className="flex items-center gap-1.5 text-xs font-medium text-sky-700 hover:underline"
              >
                <ExternalLink className="h-3.5 w-3.5" />
                {r.title || r.uri}
              </a>
            ) : (
              <div
                key={i}
                title={r.uri}
                className="flex items-center gap-1.5 text-xs font-medium text-slate-600"
              >
                <ExternalLink className="h-3.5 w-3.5" />
                {r.title || r.uri}
              </div>
            );
          })}
        </div>
      )}

      <pre className="mt-2 min-h-0 flex-1 overflow-auto rounded-lg border border-slate-200 bg-white p-2.5 font-mono text-xs leading-relaxed text-slate-800">
        {safeFormatJSON(event)}
      </pre>

      {identity?.role === 'observer' ? (
        <div className="mt-2.5 shrink-0 rounded-lg border border-slate-200 bg-white px-3 py-2 text-xs text-slate-500">
          Read-only observer: L1 Reply / Unblock is disabled.
        </div>
      ) : (
        <form onSubmit={handleSendReply} className="mt-2.5 shrink-0">
          <div className="mb-1.5 text-xs text-slate-600">
            L1 Reply / Unblock as <span className="font-semibold text-sky-700">human</span> →{' '}
            <span className="font-mono font-semibold text-slate-900">
              {event.ws}/{event.from}
            </span>
          </div>
          <div className="flex gap-2">
            <input
              value={replyText}
              onChange={(e) => setReplyText(e.target.value)}
              placeholder="Type decision or reply..."
              className="flex-1 rounded-lg border border-slate-300 bg-white px-3 py-1.5 text-sm text-slate-900 placeholder:text-slate-400 focus:border-sky-500 focus:outline-none"
            />
            <button
              type="submit"
              disabled={sending || !replyText.trim() || !built.ok}
              title={built.ok ? undefined : built.reason}
              className="flex items-center gap-1.5 rounded-lg bg-sky-600 px-3.5 py-1.5 text-sm font-medium text-white hover:bg-sky-700 disabled:opacity-50"
            >
              <Send className="h-3.5 w-3.5" />
              Reply
            </button>
          </div>
          {!built.ok && <div className="mt-1 text-xs text-rose-600">Cannot reply: {built.reason}</div>}
        </form>
      )}
    </div>
  );
};

interface EventFilterBarProps {
  searchQuery: string;
  onSearchChange: (q: string) => void;
  kindFilter: 'all' | EnvelopeKind;
  onKindChange: (k: 'all' | EnvelopeKind) => void;
  onlyPending: boolean;
  onTogglePending: () => void;
  pendingCount: number;
  onlyAlerts: boolean;
  onToggleAlerts: () => void;
  hideHeartbeats: boolean;
  onToggleHeartbeats: () => void;
  traceFilter: string;
  onClearTrace: () => void;
  agentFilter: string | null;
  onClearAgent: () => void;
  edgeFilter: EdgeFilter | null;
  onClearEdge: () => void;
  hasActiveFilters: boolean;
  onResetFilters: () => void;
}

const EventFilterBar: React.FC<EventFilterBarProps> = (p) => (
  <div className="space-y-2 border-b border-slate-200 bg-slate-50/50 p-3 text-sm">
    <div className="flex items-center gap-2">
      <div className="flex flex-1 items-center gap-2 rounded-lg border border-slate-300 bg-white px-2.5 py-1.5">
        <Filter className="h-3.5 w-3.5 text-slate-400" />
        <input
          value={p.searchQuery}
          onChange={(e) => p.onSearchChange(e.target.value)}
          placeholder="Search summary, from, corr, trace..."
          className="w-full bg-transparent text-xs text-slate-800 placeholder:text-slate-400 focus:outline-none"
        />
        {p.searchQuery && (
          <button type="button" onClick={() => p.onSearchChange('')}>
            <X className="h-3.5 w-3.5 text-slate-500" />
          </button>
        )}
      </div>
      <button
        type="button"
        onClick={p.onTogglePending}
        className={`flex items-center gap-1 rounded-lg border px-2 py-1.5 text-xs font-medium ${
          p.onlyPending
            ? 'border-sky-400 bg-sky-50 text-sky-800'
            : 'border-slate-300 bg-white text-slate-600 hover:bg-slate-100'
        }`}
        title="Show unacknowledged requests & cross-team artifacts"
      >
        <Clock className="h-3.5 w-3.5" />
        {p.pendingCount}
      </button>
      <button
        type="button"
        onClick={p.onToggleAlerts}
        className={`flex items-center gap-1 rounded-lg border px-2 py-1.5 text-xs font-medium ${
          p.onlyAlerts
            ? 'border-amber-400 bg-amber-50 text-amber-800'
            : 'border-slate-300 bg-white text-slate-600 hover:bg-slate-100'
        }`}
        title="Show blocked & error events"
      >
        <AlertTriangle className="h-3.5 w-3.5" />
      </button>
    </div>

    <div className="flex flex-wrap items-center gap-1.5">
      {KIND_CHIPS.map((k) => (
        <button
          key={k}
          type="button"
          onClick={() => p.onKindChange(k)}
          className={`rounded-md border px-2 py-0.5 text-[11px] font-medium capitalize transition ${
            p.kindFilter === k
              ? 'border-slate-700 bg-slate-800 text-white'
              : 'border-slate-200 bg-white text-slate-600 hover:bg-slate-100'
          }`}
        >
          {k}
        </button>
      ))}
      <button
        type="button"
        onClick={p.onToggleHeartbeats}
        className={`ml-auto rounded-md border px-2 py-0.5 text-[11px] font-medium transition ${
          p.hideHeartbeats
            ? 'border-emerald-300 bg-emerald-50 text-emerald-800'
            : 'border-slate-200 bg-white text-slate-500 hover:bg-slate-100'
        }`}
        title="Hide legacy periodic heartbeat events from older bridges (current heartbeats use /api/presence)"
      >
        {p.hideHeartbeats ? 'Legacy heartbeats hidden' : 'Hide legacy heartbeats'}
      </button>
    </div>

    {(p.traceFilter || p.agentFilter || p.edgeFilter || p.hasActiveFilters) && (
      <div className="flex flex-wrap items-center gap-1.5">
        {p.traceFilter && (
          <button
            type="button"
            onClick={p.onClearTrace}
            className="flex items-center gap-1 rounded-lg border border-indigo-200 bg-indigo-50 px-2 py-0.5 font-mono text-[11px] font-medium text-indigo-700"
          >
            trace:{p.traceFilter}
            <X className="h-3 w-3" />
          </button>
        )}
        {p.agentFilter && (
          <button
            type="button"
            onClick={p.onClearAgent}
            className="flex items-center gap-1 rounded-lg border border-sky-200 bg-sky-50 px-2 py-0.5 text-[11px] font-medium text-sky-700"
          >
            {p.agentFilter}
            <X className="h-3 w-3" />
          </button>
        )}
        {p.edgeFilter && (
          <button
            type="button"
            onClick={p.onClearEdge}
            className="flex items-center gap-1 rounded-lg border border-purple-200 bg-purple-50 px-2 py-0.5 font-mono text-[11px] font-medium text-purple-700"
          >
            {p.edgeFilter.label}
            <X className="h-3 w-3" />
          </button>
        )}
        {p.hasActiveFilters && (
          <button
            type="button"
            onClick={p.onResetFilters}
            className="ml-auto rounded-lg border border-slate-300 bg-white px-2 py-0.5 text-[11px] font-medium text-slate-700 hover:bg-slate-100"
          >
            Show all
          </button>
        )}
      </div>
    )}
  </div>
);

interface Props {
  busState: BusState;
  agentFilter: string | null;
  onClearAgentFilter: () => void;
  edgeFilter: EdgeFilter | null;
  onClearEdgeFilter: () => void;
  traceFilter: string;
  onTraceFilterChange: (traceId: string) => void;
  onlyPending: boolean;
  onTogglePending: () => void;
  onlyAlerts: boolean;
  onToggleAlerts: () => void;
  onClearAllFilters: () => void;
  activeTab: 'events' | 'reviews';
  onTabChange: (tab: 'events' | 'reviews') => void;
  teamFocus?: string;
  nowMs: number;
  operatorToken?: string;
  identity?: WhoAmI;
  deliveryEnabled?: boolean;
  onNotice: (msg: string) => void;
  onReviewsChanged: () => void;
  onLoadOlder?: () => void;
  hasOlder?: boolean;
  dropped?: number;
  historyTruncated?: boolean;
}

interface DrawerLayout {
  drawerWidth: number;
  resizingH: boolean;
  detailHeight: number;
  resizingV: boolean;
  startResizeHorizontal: (e: React.PointerEvent) => void;
  startResizeVertical: (e: React.PointerEvent) => void;
  resetWidth: () => void;
}

// useDrawerLayout owns the drawer width (persisted) and the detail pane height.
function useDrawerLayout(): DrawerLayout {
  const [drawerWidth, setDrawerWidth] = useState<number>(() => loadDrawerWidth());
  const [resizingH, setResizingH] = useState(false);
  const [detailHeight, setDetailHeight] = useState<number>(DEFAULT_DETAIL_HEIGHT);
  const [resizingV, setResizingV] = useState(false);
  const drawerWidthRef = useRef(drawerWidth);
  drawerWidthRef.current = drawerWidth;

  const startResizeHorizontal = useCallback((e: React.PointerEvent) => {
    e.preventDefault();
    beginPointerResize({
      axis: 'x',
      startCoord: e.clientX,
      startSize: drawerWidthRef.current,
      min: MIN_DRAWER_WIDTH,
      max: () => Math.max(MIN_DRAWER_WIDTH, window.innerWidth - 280),
      setActive: setResizingH,
      setSize: setDrawerWidth,
      onFinish: () => saveDrawerWidth(drawerWidthRef.current),
    });
  }, []);

  const startResizeVertical = useCallback(
    (e: React.PointerEvent) => {
      e.preventDefault();
      beginPointerResize({
        axis: 'y',
        startCoord: e.clientY,
        startSize: detailHeight,
        min: MIN_DETAIL_HEIGHT,
        max: () => Math.max(MIN_DETAIL_HEIGHT, Math.floor(window.innerHeight * 0.65)),
        setActive: setResizingV,
        setSize: setDetailHeight,
      });
    },
    [detailHeight],
  );

  useEffect(() => {
    const onResize = () => {
      const maxW = Math.max(MIN_DRAWER_WIDTH, window.innerWidth - 280);
      setDrawerWidth((w) => Math.min(w, maxW));
    };
    window.addEventListener('resize', onResize);
    return () => window.removeEventListener('resize', onResize);
  }, []);

  const resetWidth = useCallback(() => {
    setDrawerWidth(DEFAULT_DRAWER_WIDTH);
    saveDrawerWidth(DEFAULT_DRAWER_WIDTH);
  }, []);

  return { drawerWidth, resizingH, detailHeight, resizingV, startResizeHorizontal, startResizeVertical, resetWidth };
}

const WidthHandle: React.FC<{ resizing: boolean; onStart: (e: React.PointerEvent) => void; onReset: () => void }> = ({
  resizing,
  onStart,
  onReset,
}) => (
  <div
    role="separator"
    aria-orientation="vertical"
    title="Drag to resize panel (double-click to reset)"
    onPointerDown={onStart}
    onDoubleClick={onReset}
    className={`group absolute inset-y-0 -left-1 z-20 flex w-2.5 cursor-col-resize items-center justify-center ${
      resizing ? 'bg-sky-500/20' : 'hover:bg-sky-500/10'
    }`}
  >
    <div
      className={`h-10 w-1 rounded-full transition ${
        resizing ? 'bg-sky-500' : 'bg-slate-300 group-hover:bg-sky-500'
      }`}
    />
  </div>
);

const DrawerTabs: React.FC<{
  activeTab: 'events' | 'reviews';
  onTabChange: (tab: 'events' | 'reviews') => void;
  eventCount: number;
  pendingReviews: number;
}> = ({ activeTab, onTabChange, eventCount, pendingReviews }) => (
  <div className="flex border-b border-slate-200 bg-slate-50/70 text-sm font-medium">
    <button
      onClick={() => onTabChange('events')}
      className={`flex-1 py-3 text-center transition ${
        activeTab === 'events'
          ? 'border-b-2 border-sky-600 bg-white text-sky-700'
          : 'text-slate-500 hover:text-slate-800'
      }`}
    >
      Event Stream ({eventCount})
    </button>
    <button
      onClick={() => onTabChange('reviews')}
      className={`flex flex-1 items-center justify-center gap-1.5 py-3 text-center transition ${
        activeTab === 'reviews'
          ? 'border-b-2 border-purple-600 bg-white text-purple-700'
          : 'text-slate-500 hover:text-slate-800'
      }`}
    >
      <ShieldAlert className="h-4 w-4" />
      L2 Review Gate
      {pendingReviews > 0 && (
        <span className="rounded-full bg-purple-600 px-2 py-0.5 text-xs font-bold text-white">{pendingReviews}</span>
      )}
    </button>
  </div>
);

const HistoryFooter: React.FC<{
  hasOlder?: boolean;
  dropped?: number;
  historyTruncated?: boolean;
  onLoadOlder?: () => void;
}> = ({ hasOlder, dropped, historyTruncated, onLoadOlder }) => {
  if (!hasOlder && !dropped && !historyTruncated) return null;
  return (
    <div className="flex flex-wrap items-center gap-2 px-3 py-2 text-[11px] text-slate-500">
      {Boolean(dropped) && <span className="text-amber-700">{dropped} live frames dropped (gap)</span>}
      {historyTruncated && <span className="text-amber-700">history clamped to 50k window</span>}
      {hasOlder && onLoadOlder && (
        <button
          type="button"
          onClick={onLoadOlder}
          className="rounded-lg border border-slate-300 bg-white px-2 py-0.5 font-medium text-slate-700 hover:bg-slate-100"
        >
          Load older history
        </button>
      )}
    </div>
  );
};

const EventList: React.FC<{
  events: Envelope[];
  busState: BusState;
  selectedId: string | null;
  nowMs: number;
  hasActiveFilters: boolean;
  onSelect: (id: string) => void;
  onSelectTrace: (trace: string) => void;
  onResetFilters: () => void;
  footer: React.ReactNode;
}> = ({ events, busState, selectedId, nowMs, hasActiveFilters, onSelect, onSelectTrace, onResetFilters, footer }) => (
  <div className="flex-1 divide-y divide-slate-200/80 overflow-y-auto bg-white">
    {events.map((env) => {
      const pKey = pendingCorrKey(env);
      return (
        <EventListItem
          key={env.id}
          env={env}
          isSelected={selectedId === env.id}
          isPendingCorr={Boolean(pKey && busState.pendingCorrs.get(pKey)?.id === env.id)}
          nowMs={nowMs}
          onSelect={onSelect}
          onSelectTrace={onSelectTrace}
        />
      );
    })}
    {events.length === 0 && (
      <div className="space-y-2 p-6 text-center text-sm text-slate-400">
        <div>No matching events in stream.</div>
        {hasActiveFilters && (
          <button
            type="button"
            onClick={onResetFilters}
            className="rounded-lg border border-slate-300 bg-white px-3 py-1 text-xs font-medium text-slate-700 hover:bg-slate-100"
          >
            Show all events
          </button>
        )}
      </div>
    )}
    {footer}
  </div>
);

interface VisibleEventQuery {
  filter: Parameters<typeof matchesEventFilter>[1];
  teamFocus?: string;
  includeOlder: boolean;
}

// selectVisibleEvents walks the event ring newest-first and returns the matching events:
// the newest 200, or all of them once older history was requested.
function selectVisibleEvents(busState: BusState, q: VisibleEventQuery): Envelope[] {
  const out: Envelope[] = [];
  const limit = q.includeOlder ? busState.eventOrder.length : 200;
  for (let i = busState.eventOrder.length - 1; i >= 0 && out.length < limit; i--) {
    const env = busState.events.get(busState.eventOrder[i]);
    if (!env) continue;
    if (q.teamFocus && env.team !== q.teamFocus && env.to_team !== q.teamFocus) continue;
    if (matchesEventFilter(env, q.filter, busState.pendingCorrs)) out.push(env);
  }
  return out;
}

function countPendingCorrs(busState: BusState, teamFocus?: string): number {
  if (!teamFocus) return busState.pendingCorrs.size;
  let n = 0;
  for (const env of busState.pendingCorrs.values()) {
    if (env.team === teamFocus || env.to_team === teamFocus) n++;
  }
  return n;
}

export const InspectorDrawer: React.FC<Props> = (props) => {
  const {
    busState, agentFilter, edgeFilter, traceFilter, onlyPending, onlyAlerts, teamFocus, nowMs,
    operatorToken, onNotice, activeTab,
  } = props;
  const [searchQuery, setSearchQuery] = useState('');
  const [kindFilter, setKindFilter] = useState<'all' | EnvelopeKind>('all');
  const [hideHeartbeats, setHideHeartbeats] = useState(true);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [includeOlder, setIncludeOlder] = useState(false);
  const layout = useDrawerLayout();

  const visibleReviews = useMemo(
    () =>
      Array.from(busState.reviews.values()).filter(
        (r) => !teamFocus || r.draft.team === teamFocus || r.draft.to_team === teamFocus,
      ),
    [busState.reviews, teamFocus],
  );
  const pendingReviews = useMemo(() => visibleReviews.filter((r) => r.status === 'pending').length, [visibleReviews]);
  const pendingCorrs = useMemo(() => countPendingCorrs(busState, teamFocus), [busState, teamFocus]);

  const visibleEvents = useMemo(
    () =>
      selectVisibleEvents(busState, {
        filter: { traceFilter, searchQuery, kindFilter, onlyPending, onlyAlerts, hideHeartbeats, agentFilter, edgeFilter },
        teamFocus,
        includeOlder,
      }),
    [busState, traceFilter, searchQuery, kindFilter, onlyPending, onlyAlerts, hideHeartbeats, agentFilter, edgeFilter, teamFocus, includeOlder],
  );

  const hasActiveFilters = Boolean(
    traceFilter || agentFilter || edgeFilter || searchQuery || kindFilter !== 'all' || onlyPending || onlyAlerts,
  );
  const { onClearAllFilters } = props;
  const resetAllFilters = useCallback(() => {
    setSearchQuery('');
    setKindFilter('all');
    onClearAllFilters();
  }, [onClearAllFilters]);

  const { onLoadOlder } = props;
  const loadOlder = onLoadOlder
    ? () => {
        setIncludeOlder(true);
        onLoadOlder();
      }
    : undefined;
  const selectedEvent = selectedId ? busState.events.get(selectedId) ?? null : null;

  return (
    <aside
      style={{ width: layout.drawerWidth }}
      className="relative flex h-full shrink-0 flex-col border-l border-slate-200 bg-white"
    >
      <WidthHandle resizing={layout.resizingH} onStart={layout.startResizeHorizontal} onReset={layout.resetWidth} />
      <DrawerTabs
        activeTab={activeTab}
        onTabChange={props.onTabChange}
        eventCount={busState.events.size}
        pendingReviews={pendingReviews}
      />

      {activeTab === 'reviews' ? (
        <div className="flex-1 overflow-y-auto bg-white">
          <ErrorBoundary label="Review queue">
            <ReviewQueue
              reviews={visibleReviews}
              operatorToken={operatorToken}
              identity={props.identity}
              onNotice={onNotice}
              onChanged={props.onReviewsChanged}
            />
          </ErrorBoundary>
        </div>
      ) : (
        <>
          <EventFilterBar
            searchQuery={searchQuery}
            onSearchChange={setSearchQuery}
            kindFilter={kindFilter}
            onKindChange={setKindFilter}
            onlyPending={onlyPending}
            onTogglePending={props.onTogglePending}
            pendingCount={pendingCorrs}
            onlyAlerts={onlyAlerts}
            onToggleAlerts={props.onToggleAlerts}
            hideHeartbeats={hideHeartbeats}
            onToggleHeartbeats={() => setHideHeartbeats((v) => !v)}
            traceFilter={traceFilter}
            onClearTrace={() => props.onTraceFilterChange('')}
            agentFilter={agentFilter}
            onClearAgent={props.onClearAgentFilter}
            edgeFilter={edgeFilter}
            onClearEdge={props.onClearEdgeFilter}
            hasActiveFilters={hasActiveFilters}
            onResetFilters={resetAllFilters}
          />
          <EventList
            events={visibleEvents}
            busState={busState}
            selectedId={selectedId}
            nowMs={nowMs}
            hasActiveFilters={hasActiveFilters}
            onSelect={setSelectedId}
            onSelectTrace={props.onTraceFilterChange}
            onResetFilters={resetAllFilters}
            footer={
              <HistoryFooter
                hasOlder={props.hasOlder}
                dropped={props.dropped}
                historyTruncated={props.historyTruncated}
                onLoadOlder={loadOlder}
              />
            }
          />
          {selectedEvent && (
            <EventDetailPane
              event={selectedEvent}
              height={layout.detailHeight}
              resizingV={layout.resizingV}
              onStartResizeV={layout.startResizeVertical}
              onClose={() => setSelectedId(null)}
              operatorToken={operatorToken}
              identity={props.identity}
              deliveryEnabled={props.deliveryEnabled}
              onNotice={onNotice}
            />
          )}
        </>
      )}
    </aside>
  );
};
