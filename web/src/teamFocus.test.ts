import { describe, expect, it } from 'vitest';
import { resolveTeamFocus } from './teamFocus';

describe('resolveTeamFocus', () => {
  it('defaults to the token team when present', () => {
    expect(resolveTeamFocus('frontend-squad', false)).toBe('frontend-squad');
  });

  it('clears a stale default when the token has no team', () => {
    expect(resolveTeamFocus(undefined, false)).toBe('');
    expect(resolveTeamFocus('', false)).toBe('');
  });

  it('never overrides a manual selection', () => {
    expect(resolveTeamFocus('frontend-squad', true)).toBeNull();
    expect(resolveTeamFocus(undefined, true)).toBeNull();
  });
});
