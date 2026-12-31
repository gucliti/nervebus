package main

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/gucliti/nervebus/internal/authfile"
	"github.com/gucliti/nervebus/internal/bus"
)

const (
	RoleAgent    = authfile.RoleAgent
	RoleOperator = authfile.RoleOperator
	RoleObserver = authfile.RoleObserver
	RoleAdmin    = authfile.RoleAdmin
)

// Where the active auth entries come from, as reported by /healthz and /api/whoami.
const (
	authSourceFile = "file"
	authSourceKV   = "kv"
	authSourceNone = "none"
)

// Principal is one auth entry. Its fields and validation live in internal/authfile, the
// single definition the CLI shares; the methods below are the bridge's authorization view.
type Principal authfile.Entry

func (p *Principal) OperatorName() string {
	if p != nil && p.Name != "" && bus.IsValidToken(p.Name) {
		return p.Name
	}
	return "human"
}

type AuthStore struct {
	enabled bool
	source  string // authSourceFile (default) or authSourceKV
	tokens  atomic.Pointer[map[string]Principal]

	reloadMu sync.Mutex
	hash     string           // content hash of the active snapshot ("" for in-memory stores)
	entries  []authfile.Entry // the active snapshot, kept to describe a reload's changes

	reloads [len(authReloadSeries)][2]atomic.Uint64 // [series][0 failure, 1 success]
}

// authReloadSeries lists every {source, trigger} pair a reload can come from; each is
// exported from the first scrape. Admin changes only ever succeed here: a refused admin
// request is an HTTP outcome, not a reload failure.
var authReloadSeries = [...][2]string{
	{authSourceFile, "poll"}, {authSourceFile, "sighup"},
	{authSourceKV, "watch"}, {authSourceKV, "resync"}, {authSourceKV, "sighup"}, {authSourceKV, "admin"},
}

// countReload counts one reload attempt. Only an applied change is a success; startup and a
// reload that found nothing new are not counted. Nil-safe; unknown pairs are ignored.
func (a *AuthStore) countReload(source, trigger string, ok bool) {
	if a == nil {
		return
	}
	for i, s := range authReloadSeries {
		if s[0] == source && s[1] == trigger {
			idx := 0
			if ok {
				idx = 1
			}
			a.reloads[i][idx].Add(1)
		}
	}
}

func newAuthStore(tokens map[string]Principal) *AuthStore {
	a := &AuthStore{enabled: true}
	a.tokens.Store(&tokens)
	return a
}

func NewDisabledAuth() *AuthStore {
	return &AuthStore{enabled: false}
}

// authSource names where the auth entries come from: one file, a directory of *.json
// files, or both.
type authSource struct{ file, dir string }

func (s authSource) empty() bool { return s.file == "" && s.dir == "" }

func (s authSource) String() string {
	switch {
	case s.file != "" && s.dir != "":
		return s.file + " + " + s.dir
	case s.dir != "":
		return s.dir
	}
	return s.file
}

func principalMap(snap *authfile.Snapshot) map[string]Principal {
	m := make(map[string]Principal, len(snap.Entries))
	for _, e := range snap.Entries {
		m[e.Token] = Principal(e)
	}
	return m
}

// LoadAuthSources loads and validates all sources as one batch.
func LoadAuthSources(src authSource) (*AuthStore, error) {
	snap, err := authfile.Load(src.file, src.dir)
	if err != nil {
		return nil, err
	}
	a := newAuthStore(principalMap(snap))
	a.hash = snap.Hash
	a.entries = snap.Entries
	return a, nil
}

// LoadAuthFile loads a single auth file.
func LoadAuthFile(path string) (*AuthStore, error) {
	return LoadAuthSources(authSource{file: path})
}

// Reload atomically replaces the active token map from src. On any error the previous
// valid snapshot stays active. The returned diff names identities, never tokens;
// unchanged reports that the sources hold the same bytes as the active snapshot.
func (a *AuthStore) Reload(src authSource) (diff authfile.Diff, unchanged bool, err error) {
	if !a.Enabled() {
		return diff, false, fmt.Errorf("cannot reload disabled auth store")
	}
	snap, err := authfile.Load(src.file, src.dir)
	if err != nil {
		return diff, false, err
	}
	a.reloadMu.Lock()
	defer a.reloadMu.Unlock()
	if snap.Hash == a.hash {
		return diff, true, nil
	}
	return a.swapLocked(snap.Entries, snap.Hash), false, nil
}

// swapLocked makes entries the active snapshot and returns what changed. The caller holds reloadMu.
func (a *AuthStore) swapLocked(entries []authfile.Entry, hash string) authfile.Diff {
	diff := authfile.Compare(a.entries, entries)
	m := principalMap(&authfile.Snapshot{Entries: entries})
	a.tokens.Store(&m)
	a.hash, a.entries = hash, entries
	return diff
}

// ReplaceEntries swaps in entries that were already validated (the KV document path).
// unchanged reports that they hash to the active snapshot.
func (a *AuthStore) ReplaceEntries(entries []authfile.Entry) (diff authfile.Diff, unchanged bool) {
	hash := authfile.EntriesHash(entries)
	a.reloadMu.Lock()
	defer a.reloadMu.Unlock()
	if hash == a.hash {
		return diff, true
	}
	return a.swapLocked(entries, hash), false
}

// Source names where the entries come from: file, kv or none (auth disabled).
func (a *AuthStore) Source() string {
	switch {
	case !a.Enabled():
		return authSourceNone
	case a.source == "":
		return authSourceFile
	}
	return a.source
}

// tokenCount is the number of active tokens.
func (a *AuthStore) tokenCount() int {
	if snap := a.tokens.Load(); snap != nil {
		return len(*snap)
	}
	return 0
}

func (a *AuthStore) Enabled() bool {
	return a != nil && a.enabled
}

// extractToken reads only Authorization: Bearer tokens (no cookie fallback to prevent CSRF).
func extractToken(r *http.Request) string {
	const prefix = "Bearer "
	hdr := r.Header.Get("Authorization")
	if len(hdr) > len(prefix) && strings.EqualFold(hdr[:len(prefix)], prefix) {
		return strings.TrimSpace(hdr[len(prefix):])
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
	if tok == "" || strings.HasPrefix(tok, authfile.EnrollPrefix) {
		return nil, false // an enrollment code is never a credential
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
	switch p.Role {
	case RoleOperator:
		return true
	case RoleAgent:
	default:
		return false // an observer or unknown role has no write scope at all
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

// isReservedHumanSender reports names reserved for human principals/operators.
func isReservedHumanSender(from string) bool { return authfile.IsReservedHumanSender(from) }

func (a *AuthStore) authorizeOperatorPublish(p *Principal, env *bus.Envelope) error {
	if env.Team == "" && !env.IsCrossTeam() {
		env.Team = env.WS
	}
	if !a.Enabled() {
		return nil
	}
	if len(p.AllowedTeams) > 0 && env.Team != "" && !teamAllowed(a.StreamTeamFilterSet(p), env.Team) {
		return fmt.Errorf("forbidden: operator allowed_teams does not include team %q", env.Team)
	}
	if !p.operatorAllowsWorkspace(env.WS) {
		return fmt.Errorf("forbidden: operator allowed_workspaces does not include workspace %q", env.WS)
	}
	if !env.IsCrossTeam() && env.ToWS != "" && !p.operatorAllowsWorkspace(env.ToWS) {
		return fmt.Errorf("forbidden: operator allowed_workspaces does not include workspace %q", env.ToWS)
	}
	return nil
}

func (a *AuthStore) AuthorizePublish(p *Principal, env *bus.Envelope) error {
	// Review decision fields are exclusive to /api/reviews/{draftId}/approve|reject
	// in both authenticated and --no-auth modes (single authoritative review path).
	if env.ApprovedBy != "" || env.RejectedBy != "" || env.DraftID != "" || env.State == bus.StateRejected || env.State == "withdrawn" {
		return fmt.Errorf("forbidden: review decisions must use /api/reviews/{draftId}/approve, /reject or DELETE")
	}
	switch {
	case !a.Enabled() || p.Role == RoleOperator:
		return a.authorizeOperatorPublish(p, env)
	case p.Role == RoleAgent:
		return authorizeAgentPublish(p, env)
	}
	// Default deny: observers are read-only and an unknown role is never a writer.
	return fmt.Errorf("forbidden: role %q cannot publish", p.Role)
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
	// An agent's sender identity is its token name: no other from is accepted.
	// human* is reserved (defense in depth for principals built outside parseAuthFile).
	if p.Name == "" || env.From != p.Name {
		return fmt.Errorf("forbidden: agent token %q cannot publish as from %q", p.Name, env.From)
	}
	if isReservedHumanSender(env.From) {
		return fmt.Errorf("forbidden: agent tokens cannot use reserved human sender %q", env.From)
	}
	if err := p.authorizeTargetTeams(env); err != nil {
		return err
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

// authorizeTargetTeams enforces an agent's allowed_target_teams on every kind of event: the
// teams it addresses (to_team) and the team its answer is routed to (reply_to.team, or a
// relay could launder a message through an allowed team). The gate keys on the list being
// present, never on its length. The agent's own team is always allowed. The error echoes the
// team the caller sent and nothing of the allowlist.
func (p *Principal) authorizeTargetTeams(env *bus.Envelope) error {
	if p.AllowedTargetTeams == nil {
		return nil
	}
	if !p.targetTeamAllowed(env.ToTeam) {
		return fmt.Errorf("forbidden: token cannot target team %q", env.ToTeam)
	}
	if env.ReplyTo != nil && !p.targetTeamAllowed(env.ReplyTo.Team) {
		return fmt.Errorf("forbidden: token cannot target team %q as reply_to", env.ReplyTo.Team)
	}
	return nil
}

// targetTeamAllowed reports whether an agent with an allowed_target_teams list may address
// team. No team named (an intra-team message) and its own team always pass; the match is exact.
func (p *Principal) targetTeamAllowed(team string) bool {
	return team == "" || team == p.Team || slices.Contains(p.AllowedTargetTeams, team)
}

func (a *AuthStore) AuthorizeOperator(p *Principal) error {
	if !a.Enabled() || p.Role == RoleOperator {
		return nil
	}
	return fmt.Errorf("forbidden: operator role required")
}

// AuthorizeRead admits every authenticated role to a read-only route.
func (a *AuthStore) AuthorizeRead(p *Principal) error {
	switch p.Role {
	case RoleAgent, RoleOperator, RoleObserver:
		return nil
	case RoleAdmin:
		return fmt.Errorf("forbidden: admin tokens only reach /api/admin, /api/whoami and /healthz")
	}
	return fmt.Errorf("forbidden: unknown role %q", p.Role)
}

// AuthorizeMetrics admits operators and observers to /metrics.
func (a *AuthStore) AuthorizeMetrics(p *Principal) error {
	if p.Role == RoleObserver {
		return nil
	}
	return a.AuthorizeOperator(p)
}

// StreamTeamFilterSet returns the set of teams a viewer may observe across the
// SSE stream, presence snapshot, and review queue (multi-team operator scope).
// An empty set means unscoped (no auth, or operator without allowed_teams).
// An agent is always scoped to its own team; an operator with allowed_teams is
// scoped to the union of its own team and the listed teams.
func (a *AuthStore) StreamTeamFilterSet(p *Principal) map[string]bool {
	if a.Enabled() && p.Role == RoleObserver {
		// An observer sees exactly its allowed_teams ("*" = every team); its own team is not implied.
		if slices.Contains(p.AllowedTeams, "*") {
			return nil
		}
		set := make(map[string]bool, len(p.AllowedTeams))
		for _, t := range p.AllowedTeams {
			set[t] = true
		}
		return set
	}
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

// StreamWSFilterSet returns the set of workspaces a principal may observe across
// /api/presence, /api/stream, and /api/reviews. Returns nil when unrestricted
// (no auth, or operator with empty/"*" allowed_workspaces). An agent is always
// scoped: empty allowed_workspaces yields an empty set (sees nothing), never nil.
func (a *AuthStore) StreamWSFilterSet(p *Principal) map[string]bool {
	if !a.Enabled() || p == nil {
		return nil
	}
	if p.Role != RoleOperator { // agents, observers and unknown roles: an empty list sees nothing
		if slices.Contains(p.AllowedWorkspaces, "*") {
			return nil
		}
		set := make(map[string]bool, len(p.AllowedWorkspaces))
		for _, ws := range p.AllowedWorkspaces {
			set[ws] = true
		}
		return set
	}
	if len(p.AllowedWorkspaces) == 0 || slices.Contains(p.AllowedWorkspaces, "*") {
		return nil
	}
	set := make(map[string]bool, len(p.AllowedWorkspaces))
	for _, ws := range p.AllowedWorkspaces {
		set[ws] = true
	}
	return set
}

// teamAllowed reports whether team passes the viewer's observation scope.
// A nil set is unscoped (allow all).
func teamAllowed(set map[string]bool, team string) bool {
	return set == nil || set[team]
}

// wsAllowed reports whether ws passes an allowed_workspaces scope.
// A nil set is unscoped (allow all).
func wsAllowed(set map[string]bool, ws string) bool {
	return set == nil || set[ws]
}
