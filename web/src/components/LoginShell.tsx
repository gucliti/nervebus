import React from 'react';
import type { GateState } from '../identityGate';

export const TokenInput: React.FC<{ token: string; onChange: (t: string) => void }> = ({ token, onChange }) => (
  <div className="flex items-center gap-2 border-b border-slate-200 bg-slate-100/80 px-4 py-2 text-xs">
    <label htmlFor="nervebus-token-input" className="font-medium text-slate-600">Operator Bearer Token (optional):</label>
    <input
      id="nervebus-token-input"
      type="password"
      value={token}
      onChange={(e) => onChange(e.target.value)}
      placeholder="Leave empty for local --no-auth mode"
      className="w-72 rounded border border-slate-300 bg-white px-2.5 py-1 text-xs text-slate-900 focus:border-sky-500 focus:outline-none"
    />
  </div>
);

// IdentityStatus is the inline line under the token box: a polite status while the token is
// being checked, or an alert with Retry when the check failed. It is a sibling of the input,
// so the input is never replaced.
export const IdentityStatus: React.FC<{ state: GateState; onRetry: () => void }> = ({ state, onRetry }) => {
  if (state.error === null) {
    return (
      <div role="status" aria-live="polite" className="m-4 text-sm text-slate-500">
        Checking identity…
      </div>
    );
  }
  return (
    <div role="alert" className="m-4 rounded border border-rose-200 bg-rose-50 p-3 text-xs text-rose-800">
      Identity check failed: {state.error}. Enter a valid token, or retry.
      <button type="button" onClick={onRetry} className="ml-3 rounded border border-rose-300 px-2 py-0.5 font-medium hover:bg-rose-100">
        Retry
      </button>
    </div>
  );
};

// LoginShell is the one screen shown until whoami accepts a token (checking, typing and failed
// checks alike). TokenInput keeps the same position, type and key in every state, so the draft
// and focus survive. No Board or console is mounted here: a token whoami has not accepted
// never reaches a data route.
export const LoginShell: React.FC<{
  state: GateState;
  draft: string;
  onDraft: (t: string) => void;
  onRetry: () => void;
}> = ({ state, draft, onDraft, onRetry }) => (
  <div className="flex h-screen w-screen flex-col bg-slate-50 text-slate-900">
    <TokenInput token={draft} onChange={onDraft} />
    <IdentityStatus state={state} onRetry={onRetry} />
  </div>
);
