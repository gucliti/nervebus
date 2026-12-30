import React, { useMemo, useRef, useSyncExternalStore } from 'react';
import {
  CheckCircle2,
  ExternalLink,
  ShieldAlert,
  Undo2,
  XCircle,
} from 'lucide-react';
import { ReviewRecord } from '../types';
import type { WhoAmI } from '../api';
import { safeHref } from '../safeUrl';
import { safeFormatJSON } from '../safeJson';
import { ReviewController, reviewPermissions, type ReviewPermissions, type ReviewState } from '../reviewController';

interface Props {
  reviews: ReviewRecord[];
  operatorToken?: string;
  /** Verified identity; without it every action is offered, as in --no-auth mode. */
  identity?: WhoAmI;
  onNotice: (msg: string) => void;
  onChanged: () => void;
}

function useReviewController(props: Props): [ReviewController, ReviewState] {
  const hooks = useRef({ notice: props.onNotice, changed: props.onChanged });
  hooks.current = { notice: props.onNotice, changed: props.onChanged };
  const ctl = useMemo(
    () => new ReviewController(props.operatorToken, { notice: (m) => hooks.current.notice(m), changed: () => hooks.current.changed() }),
    [props.operatorToken],
  );
  return [ctl, useSyncExternalStore(ctl.subscribe, ctl.getState, ctl.getState)];
}

function sortReviews(reviews: ReviewRecord[]): ReviewRecord[] {
  return [...reviews].sort((a, b) => {
    if (a.status === 'pending' && b.status !== 'pending') return -1;
    if (a.status !== 'pending' && b.status === 'pending') return 1;
    return b.draft.ts.localeCompare(a.draft.ts);
  });
}

interface ActionsProps {
  rec: ReviewRecord;
  perms: ReviewPermissions;
  ctl: ReviewController;
  st: ReviewState;
}

const ReviewActions: React.FC<ActionsProps> = ({ rec, perms, ctl, st }) => {
  const id = rec.draftId;
  const busy = st.busy.has(id);
  const expired = rec.expired === true;
  if (!perms.canApprove && !perms.canReject && !perms.canWithdraw) return null;
  return (
    <div className="mt-3 space-y-2">
      <div className="flex gap-2">
        {perms.canApprove && (
          <button
            disabled={busy || expired}
            title={expired ? 'Draft expired: reject or withdraw it to clear' : undefined}
            onClick={() => ctl.approve(rec)}
            className="flex flex-1 items-center justify-center gap-1.5 rounded-lg bg-emerald-600 px-3.5 py-2 text-sm font-medium text-white hover:bg-emerald-700 disabled:opacity-50"
          >
            <CheckCircle2 className="h-4 w-4" />
            Approve & Forward
          </button>
        )}
        {perms.canReject && (
          <button
            disabled={busy}
            onClick={() => ctl.toggleReject(id)}
            className="flex items-center justify-center gap-1.5 rounded-lg border border-rose-300 bg-rose-50 px-3.5 py-2 text-sm font-medium text-rose-700 hover:bg-rose-100"
          >
            <XCircle className="h-4 w-4" />
            Reject
          </button>
        )}
        {perms.canWithdraw && (
          <button
            disabled={busy}
            title="Withdraw this draft without notifying anyone"
            onClick={() => ctl.withdraw(rec)}
            className="flex items-center justify-center gap-1.5 rounded-lg border border-slate-300 bg-slate-50 px-3.5 py-2 text-sm font-medium text-slate-700 hover:bg-slate-100 disabled:opacity-50"
          >
            <Undo2 className="h-4 w-4" />
            Withdraw
          </button>
        )}
      </div>
      {perms.canReject && st.rejectDraftId === id && <RejectForm rec={rec} ctl={ctl} st={st} />}
    </div>
  );
};

const RejectForm: React.FC<Omit<ActionsProps, 'perms'>> = ({ rec, ctl, st }) => {
  const id = rec.draftId;
  const text = st.feedback[id] ?? '';
  return (
    <div className="flex gap-2">
      <input
        value={text}
        onChange={(e) => ctl.setFeedback(id, e.target.value)}
        placeholder="Revision feedback for local agent..."
        className="flex-1 rounded-lg border border-slate-300 bg-white px-3 py-1.5 text-sm text-slate-900 focus:border-rose-500 focus:outline-none"
      />
      <button
        disabled={!text.trim() || st.busy.has(id)}
        onClick={() => ctl.reject(rec)}
        className="rounded-lg bg-rose-600 px-3.5 py-1.5 text-sm font-medium text-white hover:bg-rose-700 disabled:opacity-50"
      >
        Send
      </button>
    </div>
  );
};

export const ReviewQueue: React.FC<Props> = (props) => {
  const [ctl, st] = useReviewController(props);
  const sorted = sortReviews(props.reviews);

  if (sorted.length === 0) {
    return (
      <div className="p-6 text-center text-sm text-slate-500">
        No L2 outbound review drafts retained on the bus.
      </div>
    );
  }

  return (
    <div className="divide-y divide-slate-200">
      {sorted.map((rec) => {
        const d = rec.draft;
        const isPending = rec.status === 'pending';
        const isExpired = isPending && rec.expired === true;
        return (
          <div key={rec.draftId} className="p-4 text-sm">
            <div className="flex items-center justify-between gap-2">
              <div className="flex items-center gap-1.5 font-mono text-sm text-slate-800">
                <ShieldAlert className="h-4 w-4 text-purple-600" />
                <span>{d.team || d.ws}</span>
                <span className="text-slate-400">→</span>
                <span className="font-semibold text-purple-700">{d.to_team || d.to_ws}</span>
              </div>
              <div className="flex items-center gap-1.5">
              <span
                className={`rounded-full border px-2.5 py-0.5 text-xs font-semibold uppercase ${
                  rec.status === 'pending'
                    ? 'border-purple-200 bg-purple-50 text-purple-700'
                    : rec.status === 'approved'
                    ? 'border-emerald-200 bg-emerald-50 text-emerald-700'
                    : rec.status === 'withdrawn'
                    ? 'border-slate-200 bg-slate-50 text-slate-600'
                    : 'border-rose-200 bg-rose-50 text-rose-700'
                }`}
              >
                {rec.status}
              </span>
              {isExpired && (
                <span className="rounded-full border border-amber-200 bg-amber-50 px-2.5 py-0.5 text-xs font-semibold uppercase text-amber-700">
                  Expired
                </span>
              )}
              </div>
            </div>

            <div className="mt-2 font-semibold leading-snug text-slate-900">
              {d.summary || '(no summary)'}
            </div>
            <div className="mt-1.5 flex flex-wrap gap-2.5 text-xs text-slate-600">
              <span>from: {d.from}</span>
              {d.artifact_type && <span>type: {d.artifact_type}</span>}
              {d.trace_id && <span>trace: {d.trace_id}</span>}
            </div>

            {d.refs && d.refs.length > 0 && (
              <div className="mt-2.5 space-y-1.5">
                {d.refs.map((ref, idx) => {
                  const href = safeHref(ref.uri);
                  const content = (
                    <>
                      <ExternalLink className="h-3.5 w-3.5 shrink-0" />
                      <span className="truncate">{ref.title || ref.uri}</span>
                      {ref.sha256 && (
                        <span className="ml-auto font-mono text-xs text-slate-500">
                          {ref.sha256.slice(0, 8)}
                        </span>
                      )}
                    </>
                  );
                  return href ? (
                    <a
                      key={idx}
                      href={href}
                      target="_blank"
                      rel="noopener noreferrer"
                      className="flex items-center gap-2 rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-1.5 text-xs font-medium text-sky-700 hover:bg-sky-50"
                    >
                      {content}
                    </a>
                  ) : (
                    <div
                      key={idx}
                      title={ref.uri}
                      className="flex items-center gap-2 rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-1.5 text-xs font-medium text-slate-600"
                    >
                      {content}
                    </div>
                  );
                })}
              </div>
            )}

            {d.payload !== undefined && (
              <pre className="mt-2.5 max-h-36 overflow-auto rounded-lg border border-slate-200 bg-slate-50 p-2.5 font-mono text-xs leading-relaxed text-slate-800">
                {safeFormatJSON(d.payload)}
              </pre>
            )}

            {rec.status === 'withdrawn' && (
              <div className="mt-2 text-xs text-slate-500">
                withdrawn{rec.withdrawnBy ? ` by ${rec.withdrawnBy}` : ''}
                {rec.withdrawnAt ? ` at ${rec.withdrawnAt}` : ''}
              </div>
            )}

            {isPending && (
              <ReviewActions
                rec={rec}
                perms={reviewPermissions(props.identity, rec)}
                ctl={ctl}
                st={st}
              />
            )}
          </div>
        );
      })}
    </div>
  );
};
