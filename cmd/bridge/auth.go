package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/gucliti/nervebus/internal/bus"
)

const (
	RoleAgent    = "agent"
	RoleOperator = "operator"
)

type Principal struct {
	Token             string   `json:"token"`
	Name              string   `json:"name,omitempty"`
	Team              string   `json:"team"`
	AllowedTeams      []string `json:"allowed_teams,omitempty"`
	AllowedWorkspaces []string `json:"allowed_workspaces"`
	Role              string   `json:"role"` // "agent" | "operator"
}

func (p *Principal) OperatorName() string {
	if p != nil && p.Name != "" && bus.IsValidToken(p.Name) {
		return p.Name
	}
	return "human"
}

type AuthStore struct {
	enabled bool
	tokens  atomic.Pointer[map[string]Principal]
}

func newAuthStore(tokens map[string]Principal) *AuthStore {
	a := &AuthStore{enabled: true}
	a.tokens.Store(&tokens)
	return a
}

func NewDisabledAuth() *AuthStore {
	return &AuthStore{enabled: false}
}

func (p *Principal) validate() error {
	switch {
	case p.Token == "":
		return fmt.Errorf("missing token")
	case p.Role != RoleAgent && p.Role != RoleOperator:
		return fmt.Errorf("invalid role %q", p.Role)
	case p.Role == RoleAgent && p.Team == "":
		return fmt.Errorf("agent requires team")
	case p.Role == RoleOperator && p.Name == "":
		return fmt.Errorf("operator requires name for audit identity")
	case p.Name != "" && !bus.IsValidToken(p.Name):
		return fmt.Errorf("invalid name token %q", p.Name)
	case p.Role == RoleAgent && len(p.AllowedTeams) > 0:
		return fmt.Errorf("allowed_teams is only valid for role=operator (agents are always scoped to their own team)")
	default:
		for _, t := range p.AllowedTeams {
			if !bus.IsValidToken(t) {
				return fmt.Errorf("invalid allowed_teams entry %q", t)
			}
		}
		return nil
	}
}

func parseAuthFile(path string) (map[string]Principal, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read auth file: %w", err)
	}
	var list []Principal
	if err := json.Unmarshal(data, &list); err != nil {
		return nil, fmt.Errorf("parse auth file: %w", err)
	}
	m := make(map[string]Principal, len(list))
	for i, p := range list {
		if err := p.validate(); err != nil {
			return nil, fmt.Errorf("auth entry %d: %w", i, err)
		}
		if _, dup := m[p.Token]; dup {
			return nil, fmt.Errorf("auth entry %d: duplicate token", i)
		}
		m[p.Token] = p
	}
	return m, nil
}

func LoadAuthFile(path string) (*AuthStore, error) {
	m, err := parseAuthFile(path)
	if err != nil {
		return nil, err
	}
	return newAuthStore(m), nil
}

// Reload atomically replaces the active token map from path.
// On any error, the previous valid snapshot stays active (ADR-0014 S1.5).
func (a *AuthStore) Reload(path string) error {
	if !a.Enabled() {
		return fmt.Errorf("cannot reload disabled auth store")
	}
	m, err := parseAuthFile(path)
	if err != nil {
		return err
	}
	a.tokens.Store(&m)
	return nil
}

func (a *AuthStore) Enabled() bool {
	return a != nil && a.enabled
}

// extractToken reads only Authorization: Bearer tokens (no cookie fallback to prevent CSRF).
func extractToken(r *http.Request) string {
	if hdr := r.Header.Get("Authorization"); hdr != "" {
		if strings.HasPrefix(hdr, "Bearer ") {
			return strings.TrimSpace(strings.TrimPrefix(hdr, "Bearer "))
		}
	}
	return ""
}

func (p *Principal) DefaultWorkspace() string {
	if p == nil || len(p.AllowedWorkspaces) != 1 {
		return ""
	}
	ws := p.AllowedWorkspaces[0]
	if ws == "*" || ws == bus.ReservedInboxToken || !bus.IsValidToken(ws) {
		return ""
	}
	return ws
}

func (a *AuthStore) Authenticate(r *http.Request) (*Principal, bool) {
	if !a.Enabled() {
		return &Principal{Name: "human", AllowedWorkspaces: []string{"*"}, Role: RoleOperator}, true
	}
	tok := extractToken(r)
	if tok == "" {
		return nil, false
	}
	snap := a.tokens.Load()
	if snap == nil {
		return nil, false
	}
	p, ok := (*snap)[tok]
	if !ok {
		return nil, false
	}
	return &p, true
}

func (p *Principal) allowsWorkspace(ws string) bool {
	if p.Role == RoleOperator {
		return true
	}
	return slices.Contains(p.AllowedWorkspaces, "*") || slices.Contains(p.AllowedWorkspaces, ws)
}

// operatorAllowsWorkspace reports whether an operator's allowed_workspaces permits
// accessing ws. An empty list or "*" means unrestricted.
func (p *Principal) operatorAllowsWorkspace(ws string) bool {
	if len(p.AllowedWorkspaces) == 0 {
		return true
	}
	return slices.Contains(p.AllowedWorkspaces, "*") || slices.Contains(p.AllowedWorkspaces, ws)
}

func isReservedHumanSender(from string) bool {
	lower := strings.ToLower(from)
	return lower == "human" || strings.HasPrefix(lower, "human_") || strings.HasPrefix(lower, "human-")
}

func (a *AuthStore) AuthorizePublish(p *Principal, env *bus.Envelope) error {
	// Review decision fields are exclusive to /api/reviews/{draftId}/approve|reject
	// in both authenticated and --no-auth modes (single authoritative review path).
	if env.ApprovedBy != "" || env.RejectedBy != "" || env.DraftID != "" || env.State == bus.StateRejected {
		return fmt.Errorf("forbidden: review decisions must use /api/reviews/{draftId}/approve or /reject")
	}
	if !a.Enabled() || p.Role == RoleOperator {
		if env.Team == "" && !env.IsCrossTeam() {
			env.Team = env.WS
		}
		// Operators with allowed_teams may only publish as their allowed teams.
		if a.Enabled() && len(p.AllowedTeams) > 0 && env.Team != "" && !teamAllowed(a.StreamTeamFilterSet(p), env.Team) {
			return fmt.Errorf("forbidden: operator allowed_teams does not include team %q", env.Team)
		}
		return nil
	}
	return authorizeAgentPublish(p, env)
}

func authorizeAgentPublish(p *Principal, env *bus.Envelope) error {
	if env.Team == "" {
		env.Team = p.Team
	}
	if env.Team != p.Team {
		return fmt.Errorf("forbidden: token team %q cannot publish as team %q", p.Team, env.Team)
	}
	if !p.allowsWorkspace(env.WS) {
		return fmt.Errorf("forbidden: token cannot publish from workspace %q", env.WS)
	}
	if isReservedHumanSender(env.From) {
		return fmt.Errorf("forbidden: agent tokens cannot spoof human sender %q", env.From)
	}
	// Review fields (approved_by, rejected_by, draft_id, state=rejected) are already
	// blocked for all callers in AuthorizePublish above.
	// Server-enforced L2 outbound gate: agent cross-team artifacts must enter pending_review.
	// Cross-team requests and responses remain allowed for autonomous agent coordination.
	if env.IsCrossTeam() && env.Kind == bus.KindArtifact && env.State != bus.StatePendingReview {
		return fmt.Errorf("forbidden: cross-team artifacts from agents must use state=%q for L2 approval", bus.StatePendingReview)
	}
	if !env.IsCrossTeam() && env.ToWS != "" && !p.allowsWorkspace(env.ToWS) {
		return fmt.Errorf("forbidden: token cannot target workspace %q", env.ToWS)
	}
	return nil
}

func (a *AuthStore) AuthorizeOperator(p *Principal) error {
	if !a.Enabled() || p.Role == RoleOperator {
		return nil
	}
	return fmt.Errorf("forbidden: operator role required")
}

func (a *AuthStore) AuthorizeInbox(p *Principal, team, ws string) error {
	if !a.Enabled() {
		return nil
	}
	if p.Role == RoleOperator {
		if team != "" && !teamAllowed(a.StreamTeamFilterSet(p), team) {
			return fmt.Errorf("forbidden: operator allowed_teams does not include team %q", team)
		}
		if ws != "" && !p.operatorAllowsWorkspace(ws) {
			return fmt.Errorf("forbidden: operator allowed_workspaces does not include workspace %q", ws)
		}
		return nil
	}
	if team != "" {
		if team != p.Team {
			return fmt.Errorf("forbidden: token team %q cannot read inbox for team %q", p.Team, team)
		}
		return nil
	}
	if ws != "" {
		if !p.allowsWorkspace(ws) {
			return fmt.Errorf("forbidden: token cannot read agent inbox in workspace %q", ws)
		}
		return nil
	}
	return fmt.Errorf("forbidden: missing team or ws")
}

// StreamTeamFilterSet returns the set of teams a viewer may observe across the
// SSE stream, presence snapshot, and review queue (multi-team operator scope).
// An empty set means unscoped (no auth, or operator without allowed_teams).
// An agent is always scoped to its own team; an operator with allowed_teams is
// scoped to the union of its own team and the listed teams.
func (a *AuthStore) StreamTeamFilterSet(p *Principal) map[string]bool {
	if !a.Enabled() || p.Role == RoleOperator {
		if len(p.AllowedTeams) == 0 {
			return nil
		}
		set := make(map[string]bool, len(p.AllowedTeams)+1)
		if p.Team != "" {
			set[p.Team] = true
		}
		for _, t := range p.AllowedTeams {
			set[t] = true
		}
		return set
	}
	return map[string]bool{p.Team: true}
}

// teamAllowed reports whether team passes the viewer's observation scope.
// A nil set is unscoped (allow all).
func teamAllowed(set map[string]bool, team string) bool {
	return set == nil || set[team]
}
