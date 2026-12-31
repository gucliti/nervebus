// One-line description of what a principal may reach, shown in the Admin Console lists.
export interface ScopeView {
  team?: string;
  allowed_teams?: string[];
  allowed_workspaces?: string[];
  allowed_target_teams?: string[];
}

/** A send limit (allowed_target_teams) is shown so a restricted agent never looks unscoped. */
export const describeScope = (e: ScopeView): string =>
  [
    e.team && `team ${e.team}`,
    e.allowed_teams?.length && `teams ${e.allowed_teams.join(',')}`,
    e.allowed_target_teams?.length && `targets ${e.allowed_target_teams.join(',')}`,
    e.allowed_workspaces?.length && `ws ${e.allowed_workspaces.join(',')}`,
  ]
    .filter(Boolean)
    .join('; ') || '-';
