// Package authfile is the single source of truth for the bridge auth file format. The
// bridge loads it and the nervebus CLI edits it, both through the same validation, so a
// file the CLI writes is always a file the bridge accepts.
package authfile

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/gucliti/nervebus/internal/bus"
)

const (
	RoleAgent    = "agent"
	RoleOperator = "operator"
	// RoleObserver is a separate read-only role. It is deliberately not a flag on operator, so
	// a missing or misread flag can never turn a read-only token into a writer.
	RoleObserver = "observer"
	// RoleAdmin manages principals through the admin API and nothing else: it carries no team
	// or workspace scope and every data-plane route refuses it.
	RoleAdmin = "admin"
)

// Entry is one token and the identity and scope it grants.
type Entry struct {
	Token             string   `json:"token"`
	Name              string   `json:"name,omitempty"`
	Team              string   `json:"team"`
	AllowedTeams      []string `json:"allowed_teams,omitempty"`
	AllowedWorkspaces []string `json:"allowed_workspaces"`
	Role              string   `json:"role"` // "agent" | "operator" | "observer" | "admin"
	// AllowedTargetTeams limits the teams an agent may address (to_team and reply_to.team)
	// besides its own, which is always allowed. Absent (nil) means no limit. An explicit empty
	// list and "*" are refused everywhere: the field is omitempty, so an empty list would be
	// dropped by the next copy or write and silently become "no limit".
	AllowedTargetTeams []string `json:"allowed_target_teams,omitempty"`
}

// ErrEmpty means the sources define no tokens at all. An empty set is never a valid
// auth configuration, so a reload that yields it is refused.
var ErrEmpty = errors.New("auth sources define no tokens")

// IsReservedHumanSender reports names reserved for human principals/operators.
func IsReservedHumanSender(from string) bool {
	lower := strings.ToLower(from)
	return lower == "human" || strings.HasPrefix(lower, "human_") || strings.HasPrefix(lower, "human-")
}

// Validate checks one entry on its own.
func (p *Entry) Validate() error {
	if p.Token == "" {
		return fmt.Errorf("missing token")
	}
	if strings.HasPrefix(p.Token, EnrollPrefix) {
		return fmt.Errorf("token must not use the reserved %q prefix", EnrollPrefix)
	}
	if p.Name != "" && !bus.IsValidToken(p.Name) {
		return fmt.Errorf("invalid name token %q", p.Name)
	}
	for _, ws := range p.AllowedWorkspaces {
		if bus.IsReservedWorkspace(ws) {
			return fmt.Errorf("allowed_workspaces entry %q is reserved for mail subjects", ws)
		}
	}
	if p.Role != RoleAgent && p.AllowedTargetTeams != nil {
		return fmt.Errorf("allowed_target_teams is only valid for role=agent")
	}
	switch p.Role {
	case RoleAgent:
		return p.validateAgent()
	case RoleOperator:
		return p.validateOperator()
	case RoleObserver:
		return p.validateObserver()
	case RoleAdmin:
		return p.validateAdmin()
	}
	return fmt.Errorf("invalid role %q", p.Role)
}

func (p *Entry) validateAgent() error {
	switch {
	case p.Team == "":
		return fmt.Errorf("agent requires team")
	case p.Name == "":
		return fmt.Errorf("agent requires name (it is the sender identity)")
	case IsReservedHumanSender(p.Name):
		return fmt.Errorf("agent name %q is reserved for humans", p.Name)
	case len(p.AllowedWorkspaces) == 0:
		return fmt.Errorf("agent requires at least one allowed_workspaces entry")
	case len(p.AllowedTeams) > 0:
		return fmt.Errorf("allowed_teams is only valid for role=operator or role=observer (agents are always scoped to their own team; to limit where an agent may send, use allowed_target_teams)")
	}
	return validateTargetTeams(p.AllowedTargetTeams)
}

// validateTargetTeams checks an allowed_target_teams list. Absent (nil) is valid and means no
// limit; every other shape must be an explicit, exact list of distinct team tokens.
func validateTargetTeams(list []string) error {
	if list == nil {
		return nil
	}
	if len(list) == 0 {
		return fmt.Errorf("allowed_target_teams must not be an empty list (omit it for no limit)")
	}
	seen := make(map[string]bool, len(list))
	for _, t := range list {
		switch {
		case t == "*":
			return fmt.Errorf("allowed_target_teams does not take \"*\" (omit it for no limit)")
		case !bus.IsValidToken(t):
			return fmt.Errorf("invalid allowed_target_teams entry %q", t)
		case seen[t]:
			return fmt.Errorf("duplicate allowed_target_teams entry %q", t)
		}
		seen[t] = true
	}
	return nil
}

func (p *Entry) validateOperator() error {
	if p.Name == "" {
		return fmt.Errorf("operator requires name for audit identity")
	}
	for _, t := range p.AllowedTeams {
		if !bus.IsValidToken(t) {
			return fmt.Errorf("invalid allowed_teams entry %q", t)
		}
	}
	return nil
}

// validateAdmin checks the control-plane role: a named, non-human identity with no scope at
// all, so an admin token can never double as a data-plane credential.
func (p *Entry) validateAdmin() error {
	switch {
	case p.Name == "":
		return fmt.Errorf("admin requires name for audit identity")
	case IsReservedHumanSender(p.Name):
		return fmt.Errorf("admin name %q is reserved for humans", p.Name)
	case p.Team != "" || len(p.AllowedTeams) > 0 || len(p.AllowedWorkspaces) > 0:
		return fmt.Errorf("admin takes no team, allowed_teams or allowed_workspaces")
	}
	return nil
}

// validateObserver checks the read-only role. Its scope comes only from allowed_teams and
// allowed_workspaces, both required ("*" means every team or workspace), so a missing field
// can never widen access; team is rejected so there is no second, implicit scope.
func (p *Entry) validateObserver() error {
	switch {
	case p.Name == "":
		return fmt.Errorf("observer requires name for audit identity")
	case p.Team != "":
		return fmt.Errorf("observer takes its scope from allowed_teams, not team")
	case len(p.AllowedTeams) == 0:
		return fmt.Errorf("observer requires at least one allowed_teams entry (use \"*\" for every team)")
	case len(p.AllowedWorkspaces) == 0:
		return fmt.Errorf("observer requires at least one allowed_workspaces entry (use \"*\" for every workspace)")
	}
	for _, t := range p.AllowedTeams {
		if t != "*" && !bus.IsValidToken(t) {
			return fmt.Errorf("invalid allowed_teams entry %q", t)
		}
	}
	for _, w := range p.AllowedWorkspaces {
		if w != "*" && !bus.IsValidToken(w) {
			return fmt.Errorf("invalid allowed_workspaces entry %q", w)
		}
	}
	return nil
}

// Identity names the principal for logs and listings. It never contains the token.
func (p *Entry) Identity() string {
	switch p.Role {
	case RoleAgent:
		return "agent:" + p.Team + "/" + p.Name
	case RoleObserver:
		return "observer:" + p.Name
	case RoleAdmin:
		return "admin:" + p.Name
	}
	return "operator:" + p.Name
}

// ValidateAll validates every entry and the rules that span entries: tokens are unique,
// and no two agent entries may claim the same (team, workspace, name), because every
// such claim maps to one hub key and two tokens on it would kick each other offline.
// A "*" workspace claims every workspace. origins labels entries in errors (optional).
func ValidateAll(entries []Entry, origins []string) error {
	label := func(i int) string {
		if i < len(origins) && origins[i] != "" {
			return origins[i]
		}
		return strconv.Itoa(i)
	}
	seen := make(map[string]int, len(entries))
	for i := range entries {
		if err := entries[i].Validate(); err != nil {
			return fmt.Errorf("auth entry %s: %w", label(i), err)
		}
		if j, dup := seen[entries[i].Token]; dup {
			return fmt.Errorf("auth entry %s: duplicate token (same as entry %s)", label(i), label(j))
		}
		seen[entries[i].Token] = i
	}
	groups := map[string][]int{}
	for i := range entries {
		e := &entries[i]
		if e.Role != RoleAgent {
			continue
		}
		key := e.Team + "\x00" + e.Name
		for _, j := range groups[key] {
			if ws, clash := sharedWorkspace(&entries[j], e); clash {
				return fmt.Errorf("auth entry %s: agent %s/%s already defined by entry %s for workspace %q (one hub identity per token)",
					label(i), e.Team, e.Name, label(j), ws)
			}
		}
		groups[key] = append(groups[key], i)
	}
	return nil
}

// sharedWorkspace reports a workspace both agent entries can use.
func sharedWorkspace(a, b *Entry) (string, bool) {
	for _, wa := range a.AllowedWorkspaces {
		for _, wb := range b.AllowedWorkspaces {
			if wa == wb || wa == "*" || wb == "*" {
				if wa == "*" {
					return wb, true
				}
				return wa, true
			}
		}
	}
	return "", false
}

// Parse decodes one auth file body. An empty list is allowed here (a file in an auth
// directory may be empty); ValidateAll and the callers decide about emptiness.
func Parse(data []byte) ([]Entry, error) {
	var list []Entry
	if err := json.Unmarshal(data, &list); err != nil {
		return nil, fmt.Errorf("parse auth file: %w", err)
	}
	return list, nil
}

// Snapshot is one validated read of every auth source.
type Snapshot struct {
	Entries []Entry
	Origins []string // file name and index of each entry, for messages
	Hash    string   // sha256 over the bytes that were parsed
}

// sourcePaths lists the files that make up the configuration: file first, then the
// *.json files of dir in lexical order. Dot files, other extensions and subdirectories
// are ignored; symlinks to regular files are followed (Kubernetes and Docker mounts).
func sourcePaths(file, dir string) ([]string, error) {
	var paths []string
	var fileInfo os.FileInfo
	if file != "" {
		fi, err := os.Stat(file)
		if err != nil {
			return nil, fmt.Errorf("read auth file: %w", err)
		}
		fileInfo = fi
		paths = append(paths, file)
	}
	if dir == "" {
		return paths, nil
	}
	des, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read auth dir: %w", err)
	}
	for _, d := range des {
		name := d.Name()
		if strings.HasPrefix(name, ".") || !strings.HasSuffix(name, ".json") {
			continue
		}
		full := filepath.Join(dir, name)
		fi, err := os.Stat(full)
		if err != nil {
			return nil, fmt.Errorf("read auth dir: %w", err)
		}
		if !fi.Mode().IsRegular() || (fileInfo != nil && os.SameFile(fi, fileInfo)) {
			continue
		}
		paths = append(paths, full)
	}
	return paths, nil
}

// Load reads and validates every source as one batch: any bad file, an empty merge, a
// duplicate token or a duplicate agent identity rejects all of it.
func Load(file, dir string) (*Snapshot, error) {
	paths, err := sourcePaths(file, dir)
	if err != nil {
		return nil, err
	}
	snap := &Snapshot{}
	h := sha256.New()
	for _, p := range paths {
		data, err := os.ReadFile(p)
		if err != nil {
			return nil, fmt.Errorf("read auth file: %w", err)
		}
		base := filepath.Base(p)
		_, _ = fmt.Fprintf(h, "%s\x00%d\x00", base, len(data))
		_, _ = h.Write(data)
		list, err := Parse(data)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", base, err)
		}
		for i := range list {
			snap.Entries = append(snap.Entries, list[i])
			snap.Origins = append(snap.Origins, base+"#"+strconv.Itoa(i))
		}
	}
	if len(snap.Entries) == 0 {
		return nil, fmt.Errorf("%w (%s)", ErrEmpty, describe(file, dir))
	}
	if err := ValidateAll(snap.Entries, snap.Origins); err != nil {
		return nil, err
	}
	snap.Hash = hex.EncodeToString(h.Sum(nil))
	return snap, nil
}

func describe(file, dir string) string {
	return strings.TrimSpace("file=" + file + " dir=" + dir)
}

// Signature is a cheap fingerprint (names, sizes, modification times) of the sources. A
// poller compares it between ticks and only reads and hashes the files when it moved.
func Signature(file, dir string) string {
	paths, err := sourcePaths(file, dir)
	if err != nil {
		return "err:" + err.Error()
	}
	var b strings.Builder
	for _, p := range paths {
		fi, err := os.Stat(p)
		if err != nil {
			fmt.Fprintf(&b, "%s|err|", p)
			continue
		}
		fmt.Fprintf(&b, "%s|%d|%d|", p, fi.Size(), fi.ModTime().UnixNano())
	}
	return b.String()
}

// Diff names the identities (never tokens) whose access changed between two entry sets.
type Diff struct {
	Added, Removed, Changed []string
}

// targetFingerprint renders an allowed_target_teams list for Compare. Absent and present are
// told apart so that adding or dropping the limit is always a change.
func targetFingerprint(raw, sorted []string) string {
	if raw == nil {
		return "-"
	}
	return "+" + strings.Join(sorted, ",")
}

// Compare groups entries by identity and compares each group's full content. Tokens are
// only used inside the in-memory fingerprint; they never reach the result.
func Compare(oldE, newE []Entry) Diff {
	prints := func(list []Entry) map[string]string {
		raw := map[string][]string{}
		for i := range list {
			e := list[i]
			ws := slices.Clone(e.AllowedWorkspaces)
			at := slices.Clone(e.AllowedTeams)
			tt := slices.Clone(e.AllowedTargetTeams)
			sort.Strings(ws)
			sort.Strings(at)
			sort.Strings(tt)
			raw[e.Identity()] = append(raw[e.Identity()],
				strings.Join([]string{e.Token, e.Role, e.Team, e.Name, strings.Join(ws, ","), strings.Join(at, ","), targetFingerprint(e.AllowedTargetTeams, tt)}, "\x1f"))
		}
		out := make(map[string]string, len(raw))
		for id, parts := range raw {
			sort.Strings(parts)
			sum := sha256.Sum256([]byte(strings.Join(parts, "\x1e")))
			out[id] = hex.EncodeToString(sum[:])
		}
		return out
	}
	o, n := prints(oldE), prints(newE)
	var d Diff
	for id, fp := range n {
		switch prev, ok := o[id]; {
		case !ok:
			d.Added = append(d.Added, id)
		case prev != fp:
			d.Changed = append(d.Changed, id)
		}
	}
	for id := range o {
		if _, ok := n[id]; !ok {
			d.Removed = append(d.Removed, id)
		}
	}
	sort.Strings(d.Added)
	sort.Strings(d.Removed)
	sort.Strings(d.Changed)
	return d
}
