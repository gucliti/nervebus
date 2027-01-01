import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import type { GateState } from '../identityGate';
import { screenFor } from '../identityGate';
import { IdentityStatus, LoginShell, TokenInput } from './LoginShell';

const pending: GateState = { ready: null, error: null, pending: true };
const failed: GateState = { ready: null, error: 'HTTP 503', pending: false };
const noop = () => {};

// LoginShell is a plain function component, so its element tree can be read without a DOM.
const treeOf = (state: GateState) =>
  (LoginShell({ state, draft: 'nb_draft', onDraft: noop, onRetry: noop }) as React.ReactElement<{ children: React.ReactElement[] }>).props;

describe('LoginShell element tree', () => {
  it('keeps TokenInput in the same slot, type and key through pending, error and retry', () => {
    const seen = [pending, failed, pending, failed].map((s) => treeOf(s).children);
    for (const kids of seen) {
      expect(kids[0].type).toBe(TokenInput);
      expect(kids[0].key).toBeNull();
      expect(kids[0].props).toMatchObject({ token: 'nb_draft' });
      expect(kids[1].type).toBe(IdentityStatus);
      expect(kids).toHaveLength(2); // nothing else is mounted: no Board, no console
    }
  });

  it('is the only screen without a verified identity, so nothing reaches a data route', () => {
    expect(screenFor(pending)).toBe('login');
    expect(screenFor(failed)).toBe('login');
    const ready = { token: 't', who: { auth_enabled: true, role: 'operator', name: 'n', team: '', allowed_workspaces: [] } } as GateState['ready'];
    expect(screenFor({ ready, error: null, pending: false })).toBe('board');
  });
});

describe('TokenInput accessible label', () => {
  it('uses label htmlFor linked to input id', () => {
    const html = renderToStaticMarkup(<TokenInput token="" onChange={noop} />);
    expect(html).toContain('<label');
    expect(html).toContain('for="nervebus-token-input"');
    expect(html).toContain('id="nervebus-token-input"');
    expect(html).not.toContain('<span class="font-medium text-slate-600">Operator Bearer Token');
  });
});

describe('IdentityStatus', () => {
  it('shows a polite status while checking and no Retry', () => {
    const html = renderToStaticMarkup(<IdentityStatus state={pending} onRetry={noop} />);
    expect(html).toContain('role="status"');
    expect(html).toContain('aria-live="polite"');
    expect(html).toContain('Checking identity');
    expect(html).not.toContain('Retry');
  });

  it('shows the error as an alert with Retry', () => {
    const html = renderToStaticMarkup(<IdentityStatus state={failed} onRetry={noop} />);
    expect(html).toContain('role="alert"');
    expect(html).toContain('HTTP 503');
    expect(html).toContain('Retry');
  });
});
