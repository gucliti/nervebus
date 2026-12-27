// Resolves the team filter default for a freshly fetched /api/whoami identity.
// Returns null when a manual operator selection must not be overridden.
// Returns the team name, or '' to clear a stale default when the token has no team.
export function resolveTeamFocus(whoTeam: string | undefined, manualSelection: boolean): string | null {
  if (manualSelection) return null;
  return whoTeam ?? '';
}
