import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import type { Envelope } from '../types';
import { DeliveryRow } from './DeliveryRow';

const event = (extra: Partial<Envelope>) => ({ id: 'evt_1', kind: 'request', delivery: 'queue', ...extra }) as Envelope;
const html = (e: Envelope, enabled = true) => renderToStaticMarkup(<DeliveryRow event={e} token="t" enabled={enabled} lookup={() => new Promise(() => {})} />);

describe('DeliveryRow', () => {
  it('renders nothing for heartbeats, review drafts and bridges without delivery_v1', () => {
    expect(html(event({ kind: 'event' }))).toBe('');
    expect(html(event({ kind: 'artifact', state: 'pending_review' }))).toBe('');
    expect(html(event({}), false)).toBe('');
  });
  it('shows a broadcast as no ack without a Refresh button', () => {
    const h = html(event({ delivery: 'broadcast' }));
    expect(h).toContain('no ack');
    expect(h).not.toContain('Refresh');
  });
  it('shows a checking line with Refresh for routed mail', () => {
    const h = html(event({}));
    expect(h).toContain('Checking delivery');
    expect(h).toContain('Refresh');
  });
});
