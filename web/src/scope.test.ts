import { describe, expect, it } from 'vitest';
import { describeScope } from './scope';

describe('describeScope', () => {
  it('shows a send limit so a restricted agent does not look unscoped', () => {
    const base = { team: 'team-a', allowed_workspaces: ['ws'] };
    expect(describeScope(base)).toBe('team team-a; ws ws');
    expect(describeScope({ ...base, allowed_target_teams: ['team-b', 'team-c'] })).toBe('team team-a; targets team-b,team-c; ws ws');
    expect(describeScope({ allowed_teams: ['*'], allowed_workspaces: ['*'] })).toBe('teams *; ws *');
    expect(describeScope({})).toBe('-');
  });
});
