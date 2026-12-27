import { describe, expect, it } from 'vitest';
import { withBusy, withFeedback, withoutFeedback } from './reviewState';

describe('review queue per-draft state', () => {
  it('busy flags are independent per draft', () => {
    let busy = withBusy(new Set(), 'd1', true);
    busy = withBusy(busy, 'd2', true);
    expect(busy.has('d1') && busy.has('d2')).toBe(true);
    busy = withBusy(busy, 'd1', false);
    expect(busy.has('d1')).toBe(false);
    expect(busy.has('d2')).toBe(true);
  });

  it('feedback typed for one draft does not leak into another', () => {
    let fb = withFeedback({}, 'd1', 'fix the title');
    fb = withFeedback(fb, 'd2', 'add tests');
    expect(fb).toEqual({ d1: 'fix the title', d2: 'add tests' });
    fb = withoutFeedback(fb, 'd1');
    expect(fb).toEqual({ d2: 'add tests' });
  });

  it('does not mutate its input', () => {
    const busy = new Set(['d1']);
    withBusy(busy, 'd2', true);
    expect([...busy]).toEqual(['d1']);
    const fb = { d1: 'x' };
    withoutFeedback(fb, 'd1');
    expect(fb).toEqual({ d1: 'x' });
  });
});
