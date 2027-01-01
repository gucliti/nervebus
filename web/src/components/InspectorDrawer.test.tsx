import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import { createInitialBusState } from '../reducer';
import type { Envelope } from '../types';
import { EventDetailPane, InspectorDrawer } from './InspectorDrawer';
import type { WhoAmI } from '../api';

function makeEnv(overrides: Partial<Envelope>): Envelope {
  return {
    id: 'evt_1',
    ts: '2026-12-16T12:00:00.000Z',
    ws: 'tester-ws',
    from: 'tester-agy',
    kind: 'request',
    to: 'reviewer',
    to_ws: 'review-ws',
    ...overrides,
  } as Envelope;
}

describe('InspectorDrawer EventListItem workspace labels', () => {
  it('renders sender workspace next to sender, and recipient workspace next to recipient', () => {
    const busState = createInitialBusState();
    const env = makeEnv({ ws: 'tester-ws', from: 'tester-agy', to: 'reviewer', to_ws: 'review-ws' });
    busState.events.set(env.id, env);
    busState.eventOrder.push(env.id);

    const html = renderToStaticMarkup(
      <InspectorDrawer
        busState={busState}
        agentFilter={null}
        onClearAgentFilter={() => {}}
        edgeFilter={null}
        onClearEdgeFilter={() => {}}
        traceFilter=""
        onTraceFilterChange={() => {}}
        onlyPending={false}
        onTogglePending={() => {}}
        onlyAlerts={false}
        onToggleAlerts={() => {}}
        onClearAllFilters={() => {}}
        activeTab="events"
        onTabChange={() => {}}
        nowMs={Date.now()}
        onNotice={() => {}}
        onReviewsChanged={() => {}}
      />,
    );

    // Sender's workspace must be next to sender: "tester-agy (tester-ws)"
    expect(html).toContain('tester-agy');
    expect(html).toContain('(tester-ws)');
    // Recipient's workspace must be next to recipient: "reviewer (review-ws)"
    expect(html).toContain('reviewer');
    expect(html).toContain('(review-ws)');
    // Must NOT show the old misleading pattern: "tester-agy → reviewer (tester-ws)"
    // The old code put sender's ws next to recipient; new code puts each ws next to its agent.
    const senderWsNearRecipient = html.indexOf('reviewer (tester-ws)');
    expect(senderWsNearRecipient).toBe(-1);
  });

  it('renders without recipient workspace when to_ws is absent', () => {
    const busState = createInitialBusState();
    const env = makeEnv({ ws: 'ws_a', from: 'agent_a', to: 'agent_b', to_ws: undefined });
    busState.events.set(env.id, env);
    busState.eventOrder.push(env.id);

    const html = renderToStaticMarkup(
      <InspectorDrawer
        busState={busState}
        agentFilter={null}
        onClearAgentFilter={() => {}}
        edgeFilter={null}
        onClearEdgeFilter={() => {}}
        traceFilter=""
        onTraceFilterChange={() => {}}
        onlyPending={false}
        onTogglePending={() => {}}
        onlyAlerts={false}
        onToggleAlerts={() => {}}
        onClearAllFilters={() => {}}
        activeTab="events"
        onTabChange={() => {}}
        nowMs={Date.now()}
        onNotice={() => {}}
        onReviewsChanged={() => {}}
      />,
    );

    expect(html).toContain('agent_a');
    expect(html).toContain('(ws_a)');
    expect(html).toContain('agent_b');
    // No recipient workspace shown when to_ws is absent
    expect(html).not.toContain('(undefined)');
  });
});

describe('EventDetailPane observer read-only reply', () => {
  const who = (role: WhoAmI['role']): WhoAmI =>
    ({ auth_enabled: true, role, name: 'n', team: '', allowed_workspaces: ['worker-ws'] }) as WhoAmI;
  const render = (identity?: WhoAmI) =>
    renderToStaticMarkup(
      <EventDetailPane
        event={makeEnv({})}
        height={280}
        resizingV={false}
        onStartResizeV={() => {}}
        onClose={() => {}}
        operatorToken="tok"
        identity={identity}
        deliveryEnabled={false}
        onNotice={() => {}}
      />,
    );

  it('hides the L1 Reply/Unblock form and shows a quiet note for observers', () => {
    const html = render(who('observer'));
    expect(html).toContain('Read-only observer: L1 Reply / Unblock is disabled.');
    expect(html).not.toContain('Type decision or reply...');
    expect(html).not.toContain('type="submit"');
  });

  it('keeps the L1 Reply/Unblock form for operators', () => {
    const html = render(who('operator'));
    expect(html).toContain('Type decision or reply...');
    expect(html).toContain('Reply</button>');
    expect(html).toContain('L1 Reply / Unblock as');
    expect(html).not.toContain('Read-only observer');
  });
});
