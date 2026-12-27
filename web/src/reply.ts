import type { Envelope } from './types';

export interface L1Target {
  team: string;
  ws: string;
  agent: string;
}

// l1ReplyTarget picks the agent an L1 human reply goes to. Replying to a human message
// answers its addressee; replying to anything else answers its sender. The target is
// team+ws+agent because agent inboxes are team-scoped.
export function l1ReplyTarget(event: Envelope): L1Target {
  if (event.from === 'human' && event.to) {
    return {
      team: event.to_team || event.team || event.ws,
      ws: event.to_ws || event.ws,
      agent: event.to,
    };
  }
  return { team: event.team || event.ws, ws: event.ws, agent: event.from };
}

// Mirrors bus.DefaultMaxHops; the bridge treats an omitted max_hops as this budget.
export const DEFAULT_MAX_HOPS = 8;

export type L1Reply = { ok: true; envelope: Partial<Envelope> } | { ok: false; reason: string };

// buildL1Reply builds the direct L1 human reply to event. The reply is a relay step: it names
// the event as parent_id and carries hop = event.hop+1 with the event's max_hops, because the
// bridge rejects any envelope whose hop reaches max_hops. corr_id keeps the thread's id, preferring
// the originator's reply_to.corr_id. When the budget is already spent it returns a reason
// instead of an envelope so the UI can explain rather than hit a 400.
export function buildL1Reply(event: Envelope, text: string): L1Reply {
  const maxHops = event.max_hops || DEFAULT_MAX_HOPS;
  const hop = (event.hop ?? 0) + 1;
  if (hop >= maxHops) {
    return { ok: false, reason: `hop budget exhausted (hop ${hop} >= max_hops ${maxHops})` };
  }
  const target = l1ReplyTarget(event);
  return {
    ok: true,
    envelope: {
      trace_id: event.trace_id,
      corr_id: event.reply_to?.corr_id || event.corr_id || event.id,
      parent_id: event.id,
      hop,
      max_hops: maxHops,
      team: target.team,
      ws: event.ws,
      from: 'human',
      // L1 human replies are direct to one agent, identified by team+ws+agent.
      delivery: 'direct',
      to_team: target.team,
      to_ws: target.ws,
      to: target.agent,
      kind: 'response',
      summary: text,
      payload: { reply_to: event.id, message: text },
    },
  };
}
