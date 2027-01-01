import React, { useEffect, useMemo, useState, useSyncExternalStore } from 'react';
import { KeyRound, LogOut, RefreshCw, ShieldCheck } from 'lucide-react';
import type { WhoAmI } from '../api';
import type { AdminEnrollment, AdminEntry } from '../adminApi';
import { AdminController, Reveal } from '../adminController';
import { describeScope } from '../scope';
import {
  EMPTY_FORM,
  FormKind,
  FormRole,
  PrincipalForm,
  fieldsFor,
  rolesFor,
  switchRole,
} from '../principalForm';

// RevealCard shows a credential once. It lives only in the controller state; closing it, signing
// out or leaving the console drops the value.
export const RevealCard: React.FC<{ reveal: Reveal; onClose: () => void }> = ({ reveal, onClose }) => {
  const [copied, setCopied] = useState(false);
  const copy = () => {
    void navigator.clipboard?.writeText(reveal.value).then(() => setCopied(true));
  };
  return (
    <div role="dialog" aria-label={reveal.title} className="mx-4 my-3 rounded border border-amber-300 bg-amber-50 p-3 text-xs">
      <div className="font-semibold text-amber-900">{reveal.title}</div>
      <div className="mt-1 text-amber-800">Shown once. It cannot be retrieved again; copy it now.</div>
      {reveal.detail && <div className="mt-1 text-amber-800">{reveal.detail}</div>}
      <div className="mt-2 flex items-center gap-2">
        <span className="font-medium">{reveal.label}</span>
        <code className="select-all break-all rounded bg-white px-2 py-1 font-mono">{reveal.value}</code>
        <button type="button" onClick={copy} className="rounded border border-amber-400 px-2 py-1 font-medium hover:bg-amber-100">
          {copied ? 'Copied' : 'Copy'}
        </button>
        <button type="button" onClick={onClose} className="rounded border border-slate-300 px-2 py-1 font-medium hover:bg-slate-100">
          Close
        </button>
      </div>
    </div>
  );
};

export const NeedsKVNotice: React.FC<{ source?: string }> = ({ source }) => (
  <div role="alert" className="m-4 rounded border border-amber-300 bg-amber-50 p-3 text-xs text-amber-900">
    The admin API needs a bridge started with <code>-auth-source=kv</code> (this bridge reports <code>{source ?? 'unknown'}</code>). No
    admin request is sent.
  </div>
);

const INPUT = 'rounded border border-slate-300 bg-white px-2 py-1 text-xs';

// PrincipalFormView shows only the fields the chosen role takes; the controller validates.
const PrincipalFormView: React.FC<{
  kind: FormKind;
  title: string;
  submitLabel: string;
  busy: boolean;
  onSubmit: (f: PrincipalForm) => void;
}> = ({ kind, title, submitLabel, busy, onSubmit }) => {
  const [f, setF] = useState<PrincipalForm>(EMPTY_FORM);
  const show = fieldsFor(f.role);
  const set = (k: 'name' | 'team' | 'teams' | 'ws' | 'targets' | 'ttl') => (e: React.ChangeEvent<HTMLInputElement>) =>
    setF((p) => ({ ...p, [k]: e.target.value }));
  return (
    <form
      aria-label={title}
      className="flex flex-wrap items-end gap-2 border-b border-slate-200 px-4 py-2 text-xs"
      onSubmit={(e) => {
        e.preventDefault();
        onSubmit(f);
      }}
    >
      <select value={f.role} onChange={(e) => setF((p) => switchRole(p, e.target.value as FormRole))} className={INPUT} aria-label="role">
        {rolesFor(kind).map((r) => (
          <option key={r}>{r}</option>
        ))}
      </select>
      <input value={f.name} onChange={set('name')} placeholder="name" className={INPUT} aria-label="name" required />
      {show.team && <input value={f.team} onChange={set('team')} placeholder="team" className={INPUT} aria-label="team" />}
      {show.teams && (
        <input value={f.teams} onChange={set('teams')} placeholder="allowed teams, comma separated" className={INPUT} aria-label="allowed teams" />
      )}
      {show.ws && <input value={f.ws} onChange={set('ws')} placeholder="workspaces, comma separated" className={INPUT} aria-label="workspaces" />}
      {show.targets && (
        <input
          value={f.targets}
          onChange={set('targets')}
          placeholder="target teams (optional, blank = no limit)"
          title="Optional: comma-separated teams this agent may send to besides its own; leave blank for no limit"
          className={`${INPUT} w-64`}
          aria-label="allowed target teams"
        />
      )}
      {kind === 'enrollment' && <input value={f.ttl} onChange={set('ttl')} placeholder="ttl minutes" className={`${INPUT} w-24`} aria-label="ttl minutes" />}
      <button type="submit" disabled={busy} className="rounded bg-sky-600 px-3 py-1 font-medium text-white hover:bg-sky-700 disabled:opacity-50">
        {submitLabel}
      </button>
    </form>
  );
};

export const EntryDeleteButton: React.FC<{ entry: AdminEntry; busy: boolean; onDelete: (id: string) => void }> = ({
  entry,
  busy,
  onDelete,
}) => (
  <button
    type="button"
    disabled={busy}
    aria-label={`Delete ${entry.name}`}
    onClick={() => onDelete(entry.id)}
    className="rounded border border-rose-300 px-2 py-0.5 text-rose-700 hover:bg-rose-50"
  >
    Delete
  </button>
);

export const EnrollmentRevokeButton: React.FC<{
  enrollment: AdminEnrollment;
  busy: boolean;
  onRevoke: (id: string) => void;
}> = ({ enrollment, busy, onRevoke }) => (
  <button
    type="button"
    disabled={busy}
    aria-label={`Revoke ${enrollment.id}`}
    onClick={() => onRevoke(enrollment.id)}
    className="rounded border border-slate-300 px-2 py-0.5 hover:bg-slate-100"
  >
    Revoke
  </button>
);

const Row: React.FC<{ cells: string[]; action: React.ReactNode }> = ({ cells, action }) => (
  <tr className="border-t border-slate-100">
    {cells.map((c, i) => (
      <td key={i} className="px-4 py-1.5">
        {c}
      </td>
    ))}
    <td className="px-4 py-1.5 text-right">{action}</td>
  </tr>
);

export const AdminConsole: React.FC<{ token: string; who: WhoAmI; onSignOut: () => void }> = ({ token, who, onSignOut }) => {
  const ctl = useMemo(() => new AdminController(token, who), [token, who]);
  const s = useSyncExternalStore(ctl.subscribe, ctl.getState, ctl.getState);
  useEffect(() => {
    void ctl.start();
    return () => ctl.dispose(); // sign-out, token change or unmount drops any shown credential
  }, [ctl]);

  return (
    <div className="flex h-screen w-screen flex-col bg-slate-50 text-slate-900">
      <header className="flex items-center gap-3 border-b border-slate-200 bg-white px-4 py-2 text-sm">
        <ShieldCheck className="h-4 w-4 text-sky-600" />
        <span className="font-semibold">Admin Console</span>
        <span className="text-xs text-slate-500">
          {who.name} (admin){who.auth_source ? ` · auth source ${who.auth_source}` : ''}
        </span>
        <div className="ml-auto flex items-center gap-2 text-xs">
          {ctl.ready && (
            <button type="button" onClick={() => void ctl.refresh()} className="flex items-center gap-1 rounded border border-slate-300 px-2 py-1 hover:bg-slate-100">
              <RefreshCw className="h-3 w-3" /> Refresh
            </button>
          )}
          <button type="button" onClick={onSignOut} className="flex items-center gap-1 rounded border border-slate-300 px-2 py-1 hover:bg-slate-100">
            <LogOut className="h-3 w-3" /> Sign out
          </button>
        </div>
      </header>

      {!ctl.ready ? (
        <NeedsKVNotice source={who.auth_source} />
      ) : (
        <main className="min-h-0 flex-1 overflow-auto">
          {s.error && (
            <div role="alert" className="border-b border-rose-200 bg-rose-50 px-4 py-2 text-xs font-medium text-rose-800">
              {s.error}
            </div>
          )}
          {s.reveal && <RevealCard reveal={s.reveal} onClose={() => ctl.dismiss()} />}

          <h2 className="flex items-center gap-1 px-4 pt-3 text-xs font-semibold uppercase text-slate-500">
            <KeyRound className="h-3 w-3" /> Entries
          </h2>
          <PrincipalFormView kind="entry" title="New entry" submitLabel="Create entry" busy={s.busy} onSubmit={(f) => void ctl.addEntry(f)} />
          <table className="w-full text-left text-xs">
            <tbody>
              {s.entries.map((e) => (
                <Row
                  key={e.id}
                  cells={[e.role, e.name, describeScope(e), e.id]}
                  action={
                    <EntryDeleteButton entry={e} busy={s.busy} onDelete={(id) => void ctl.removeEntry(id)} />
                  }
                />
              ))}
            </tbody>
          </table>

          <h2 className="px-4 pt-4 text-xs font-semibold uppercase text-slate-500">Enrollments</h2>
          <PrincipalFormView kind="enrollment" title="New enrollment" submitLabel="Issue code" busy={s.busy} onSubmit={(f) => void ctl.addEnrollment(f)} />
          <table className="w-full text-left text-xs">
            <tbody>
              {s.enrollments.map((e) => (
                <Row
                  key={e.id}
                  cells={[e.role, e.name, describeScope(e), `expires ${e.expires_at}`]}
                  action={
                    <EnrollmentRevokeButton enrollment={e} busy={s.busy} onRevoke={(id) => void ctl.removeEnrollment(id)} />
                  }
                />
              ))}
            </tbody>
          </table>
        </main>
      )}
    </div>
  );
};
