package authfile

import "testing"

// No principal can be minted for a workspace that collides with the mail subject namespace,
// whatever its role; near misses stay valid.
func TestReservedWorkspaceRefused(t *testing.T) {
	t.Parallel()
	for _, ws := range []string{"inbox", "bcast", "direct"} {
		entries := map[string]Entry{
			"agent":    agent("tok-a", "team-a", "a0", "w1", ws),
			"operator": {Token: "tok-o", Name: "op", Role: RoleOperator, AllowedWorkspaces: []string{ws}},
			"observer": {Token: "tok-b", Name: "ob", Role: RoleObserver, AllowedTeams: []string{"*"}, AllowedWorkspaces: []string{ws}},
		}
		for role, e := range entries {
			if err := e.Validate(); err == nil {
				t.Errorf("%s with workspace %q must be refused", role, ws)
			}
		}
	}
	ok := agent("tok-a", "team-a", "a0", "bcast-1", "direct2", "inbox_x")
	if err := ok.Validate(); err != nil {
		t.Errorf("near-miss workspaces must be valid: %v", err)
	}
}
