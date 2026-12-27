import React from 'react';
import { Envelope } from '../types';
import { isExpiredAt, isHopLimitEvent } from '../filters';

const KIND_BADGE: Record<string, string> = {
  request: 'bg-sky-50 text-sky-700 border border-sky-200',
  response: 'bg-emerald-50 text-emerald-700 border border-emerald-200',
  event: 'bg-slate-100 text-slate-700 border border-slate-200',
  artifact: 'bg-purple-50 text-purple-700 border border-purple-200',
};

export const EventBadges: React.FC<{ env: Envelope; isPendingCorr: boolean; nowMs: number }> = ({ env, isPendingCorr, nowMs }) => (
  <div className="flex flex-wrap items-center gap-1.5 min-w-0">
    <span
      className={`rounded px-2 py-0.5 text-xs font-semibold uppercase ${
        KIND_BADGE[env.kind] || 'bg-slate-100 text-slate-700'
      }`}
    >
      {env.kind}
    </span>
    {env.state && (
      <span
        className={`rounded border px-2 py-0.5 text-xs font-medium ${
          env.state === 'error'
            ? 'border-rose-200 bg-rose-50 text-rose-700'
            : 'border-amber-200 bg-amber-50 text-amber-800'
        }`}
      >
        {env.state}
      </span>
    )}
    {isHopLimitEvent(env) && (
      <span className="rounded border border-rose-300 bg-rose-100 px-2 py-0.5 text-xs font-semibold text-rose-800">
        hop limit
      </span>
    )}
    {isExpiredAt(env.expires_at, nowMs) && (
      <span
        title={`expires_at ${env.expires_at}`}
        className="rounded border border-slate-300 bg-slate-100 px-2 py-0.5 text-xs font-semibold text-slate-600 line-through"
      >
        expired
      </span>
    )}
    {(env.hop !== undefined || env.max_hops !== undefined) && (
      <span className="rounded border border-slate-200 bg-slate-50 px-1.5 py-0.5 font-mono text-[11px] text-slate-600">
        hop {env.hop ?? 0}
        {env.max_hops ? `/${env.max_hops}` : ''}
      </span>
    )}
    {env.reply_to?.team && (
      <span
        className="rounded border border-indigo-200 bg-indigo-50 px-1.5 py-0.5 font-mono text-[11px] text-indigo-700"
        title={`Direct reply target: ${env.reply_to.team}`}
      >
        ↪ {env.reply_to.team}
      </span>
    )}
    {env.to_team && env.to_team !== env.team && (
      <span className="rounded border border-purple-200 bg-purple-50 px-2 py-0.5 text-xs font-medium text-purple-700">
        → {env.to_team}
      </span>
    )}
    {isPendingCorr && (
      <span className="rounded border border-amber-300 bg-amber-100 px-2 py-0.5 text-xs font-medium text-amber-900">
        pending
      </span>
    )}
  </div>
);
