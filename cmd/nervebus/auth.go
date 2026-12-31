package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/gucliti/nervebus/internal/authfile"
	"github.com/gucliti/nervebus/internal/runner"
)

// envValueRE limits what may be written into an env file, which a shell sources.
var envValueRE = regexp.MustCompile(`^[A-Za-z0-9:/._\[\]-]+$`)

// csvList is a flag that takes comma separated values and may repeat.
type csvList []string

func (l *csvList) String() string { return strings.Join(*l, ",") }

func (l *csvList) Set(v string) error {
	*l = append(*l, runner.ParseCSVTokens(v)...)
	return nil
}

// targetTeamsFlag is -allowed-target-teams. It refuses a value that names no team: the field
// is omitempty on every wire and file shape, so an empty list would be dropped on the way and
// the token would silently get no limit at all.
type targetTeamsFlag []string

func (l *targetTeamsFlag) String() string { return strings.Join(*l, ",") }

func (l *targetTeamsFlag) Set(v string) error {
	teams := runner.ParseCSVTokens(v)
	if len(teams) == 0 {
		return errors.New("needs at least one team (omit the flag for no limit)")
	}
	*l = append(*l, teams...)
	return nil
}

const authUsage = `Usage: nervebus auth <add|rm|list|undo> [flags]

  add   -file F -team T -ws W[,W2] -name N [-role agent|operator|observer|admin] [-allowed-teams a,b]
        [-allowed-target-teams a,b] [-out ENV_FILE] [-url URL] [-dir AUTH_DIR]
        Generate a token and append the entry. The token is printed once on stdout, or
        written to ENV_FILE (0600, must not exist) and hidden from stdout.
        An admin only manages principals (kv mode): -role admin -name N, no -team, -ws or
        -allowed-teams, name not human, human_* or human-* (any case). It seeds -auth-source=kv.
        An observer is read-only: -role observer -name N -allowed-teams t1,t2 -ws w1,w2
        (use * for every team or workspace; no -team). It can never publish or join the hub.
        -allowed-target-teams limits an agent to sending (to_team, reply_to.team) to its own team
        plus the listed teams; omit it for no limit. An empty value and * are refused.
  rm    -file F -name N [-team T] [-ws W] [-role R]
        Remove the one matching entry (tokens are never accepted on the command line).
  list  -file F | -dir D     Print entries as JSON without tokens.
  undo  -file F              Swap the file with F.prev (a second undo redoes).

A running bridge picks the change up on its next poll (-auth-reload-interval) or SIGHUP.

Scope: this command only edits local auth files, on the bridge host or on a volume mounted
into it. To remove the only entry of a file in an auth directory, delete that file. Managing
principals remotely without shell access uses "nervebus admin" against a bridge started with
-auth-source=kv.`

func cmdAuth(_ context.Context, args []string) error {
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, authUsage)
		return errors.New("missing auth subcommand (add|rm|list|undo)")
	}
	switch args[0] {
	case "add":
		return authAdd(args[1:])
	case "rm":
		return authRemove(args[1:])
	case "list":
		return authList(args[1:])
	case "undo":
		return authUndo(args[1:])
	case "help", "-h", "--help":
		fmt.Fprintln(os.Stderr, authUsage)
		return nil
	}
	return fmt.Errorf("unknown auth command %q (run: nervebus auth help)", args[0])
}

func authAdd(args []string) error {
	fs := flag.NewFlagSet("auth add", flag.ContinueOnError)
	file := fs.String("file", "", "auth file to edit (created 0600 if missing)")
	dir := fs.String("dir", "", "auth directory the bridge also loads; the new entry is checked against its other files")
	team := fs.String("team", "", "team (required for agents)")
	name := fs.String("name", "", "principal name")
	role := fs.String("role", authfile.RoleAgent, "agent|operator|observer|admin")
	out := fs.String("out", "", "write MSGBUS_* credentials to this new 0600 env file instead of stdout")
	url := fs.String("url", envOrDefault("MSGBUS_URL", defaultBridgeURL), "bridge URL recorded in the env file")
	var ws, allowedTeams csvList
	var targetTeams targetTeamsFlag
	fs.Var(&ws, "ws", "allowed workspace (comma separated or repeated)")
	fs.Var(&allowedTeams, "allowed-teams", "operator: extra teams; observer: the teams it may read (comma separated or repeated)")
	fs.Var(&targetTeams, "allowed-target-teams", "agent: the only other teams it may send to besides its own (comma separated or repeated); omit for no limit")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *file == "" {
		return errors.New("-file is required")
	}
	entry := authfile.Entry{Name: *name, Team: *team, Role: *role, AllowedWorkspaces: ws, AllowedTeams: allowedTeams,
		AllowedTargetTeams: targetTeams}
	token, err := authfile.NewToken()
	if err != nil {
		return err
	}
	entry.Token = token
	if err := entry.Validate(); err != nil {
		return err
	}
	envBody := ""
	if *out != "" {
		if envBody, err = envFileBody(*url, &entry); err != nil {
			return err
		}
	}

	unlock, err := authfile.Lock(*file)
	if err != nil {
		return err
	}
	defer unlock()
	entries, err := authfile.ReadEntries(*file)
	if err != nil {
		return err
	}
	all := append(slices.Clone(entries), entry)
	check := all
	if *dir != "" {
		if check, err = withPeers(all, *file, *dir); err != nil {
			return err
		}
	}
	if err := authfile.ValidateAll(check, nil); err != nil {
		return err
	}
	// Credentials first: a token that was stored but never delivered would be unusable,
	// while a delivered token that was never stored is merely rejected by the bridge.
	if *out != "" {
		if err := authfile.WriteNew(*out, []byte(envBody)); err != nil {
			return err
		}
	}
	if err := authfile.Write(*file, all); err != nil {
		if *out != "" {
			_ = os.Remove(*out)
		}
		return err
	}
	res := map[string]any{
		"file": *file, "identity": entry.Identity(), "role": entry.Role,
		"team": entry.Team, "name": entry.Name, "allowed_workspaces": entry.AllowedWorkspaces,
	}
	if entry.AllowedTargetTeams != nil {
		res["allowed_target_teams"] = entry.AllowedTargetTeams
	}
	if *out != "" {
		res["env_file"] = *out
	} else {
		res["token"] = token
	}
	return printJSON(res)
}

// withPeers returns entries plus every entry of the other *.json files in dir.
func withPeers(entries []authfile.Entry, file, dir string) ([]authfile.Entry, error) {
	des, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read auth dir: %w", err)
	}
	self, _ := os.Stat(file) // nil while the file does not exist yet
	out := append([]authfile.Entry(nil), entries...)
	for _, d := range des {
		n := d.Name()
		if strings.HasPrefix(n, ".") || !strings.HasSuffix(n, ".json") {
			continue
		}
		p := filepath.Join(dir, n)
		if fi, err := os.Stat(p); err == nil && self != nil && os.SameFile(fi, self) {
			continue
		}
		list, err := authfile.ReadEntries(p)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", n, err)
		}
		out = append(out, list...)
	}
	return out, nil
}

// envFileBody renders the credentials a client needs. Every value is checked first, since
// the file is meant to be sourced by a shell.
func envFileBody(url string, e *authfile.Entry) (string, error) {
	vars := [][2]string{{"MSGBUS_URL", url}, {"MSGBUS_TOKEN", e.Token}, {"MSGBUS_AGENT", e.Name}}
	if e.Team != "" {
		vars = append(vars, [2]string{"MSGBUS_TEAM", e.Team})
	}
	if len(e.AllowedWorkspaces) == 1 && e.AllowedWorkspaces[0] != "*" {
		vars = append(vars, [2]string{"MSGBUS_WS", e.AllowedWorkspaces[0]})
	}
	var b strings.Builder
	for _, kv := range vars {
		if !envValueRE.MatchString(kv[1]) {
			return "", fmt.Errorf("%s value %q is not safe for an env file", kv[0], kv[1])
		}
		fmt.Fprintf(&b, "%s=%s\n", kv[0], kv[1])
	}
	return b.String(), nil
}

func authRemove(args []string) error {
	fs := flag.NewFlagSet("auth rm", flag.ContinueOnError)
	file := fs.String("file", "", "auth file to edit")
	team := fs.String("team", "", "team of the entry")
	name := fs.String("name", "", "name of the entry")
	ws := fs.String("ws", "", "only an entry that allows this workspace")
	role := fs.String("role", "", "agent|operator|observer|admin")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *file == "" || *name == "" {
		return errors.New("-file and -name are required")
	}
	if *team == "" && *role != authfile.RoleOperator && *role != authfile.RoleObserver && *role != authfile.RoleAdmin {
		return errors.New("-team is required (omit it only with -role operator, observer or admin)")
	}
	unlock, err := authfile.Lock(*file)
	if err != nil {
		return err
	}
	defer unlock()
	entries, err := authfile.ReadEntries(*file)
	if err != nil {
		return err
	}
	var hit []int
	for i := range entries {
		e := &entries[i]
		if e.Name != *name || (*team != "" && e.Team != *team) || (*role != "" && e.Role != *role) {
			continue
		}
		if *ws != "" && !hasWorkspace(e, *ws) {
			continue
		}
		hit = append(hit, i)
	}
	switch {
	case len(hit) == 0:
		return fmt.Errorf("no entry matches name=%q team=%q", *name, *team)
	case len(hit) > 1:
		ids := make([]string, 0, len(hit))
		for _, i := range hit {
			ids = append(ids, fmt.Sprintf("%s workspaces=%v", entries[i].Identity(), entries[i].AllowedWorkspaces))
		}
		return fmt.Errorf("%d entries match (%s); narrow with -ws or -role", len(hit), strings.Join(ids, "; "))
	case len(entries) == 1:
		return errors.New("refusing to remove the last entry: an auth file must keep at least one token")
	}
	gone := entries[hit[0]]
	rest := slices.Delete(slices.Clone(entries), hit[0], hit[0]+1)
	if err := authfile.Write(*file, rest); err != nil {
		return err
	}
	return printJSON(map[string]any{"file": *file, "removed": gone.Identity(), "remaining": len(rest)})
}

func hasWorkspace(e *authfile.Entry, ws string) bool {
	for _, w := range e.AllowedWorkspaces {
		if w == ws {
			return true
		}
	}
	return false
}

func authList(args []string) error {
	fs := flag.NewFlagSet("auth list", flag.ContinueOnError)
	file := fs.String("file", "", "auth file")
	dir := fs.String("dir", "", "auth directory (*.json files)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *file == "" && *dir == "" {
		return errors.New("-file or -dir is required (offline bridge auth file; for kv-mode bridges use 'nervebus admin entries list')")
	}
	snap, err := authfile.Load(*file, *dir)
	if errors.Is(err, authfile.ErrEmpty) {
		return printJSON([]any{})
	}
	if err != nil {
		return err
	}
	rows := make([]map[string]any, 0, len(snap.Entries))
	for i, e := range snap.Entries {
		rows = append(rows, authListRow(e, snap.Origins[i]))
	}
	return printJSON(rows)
}

// authListRow is one `auth list` row. Optional fields that do not apply to the entry are
// left out instead of printed as null or "", as in whoami and admin entries list.
func authListRow(e authfile.Entry, source string) map[string]any {
	row := map[string]any{"identity": e.Identity(), "role": e.Role, "name": e.Name, "source": source}
	if e.Team != "" {
		row["team"] = e.Team
	}
	for k, v := range map[string][]string{
		"allowed_workspaces":   e.AllowedWorkspaces,
		"allowed_teams":        e.AllowedTeams,
		"allowed_target_teams": e.AllowedTargetTeams,
	} {
		if len(v) > 0 {
			row[k] = v
		}
	}
	return row
}

func authUndo(args []string) error {
	fs := flag.NewFlagSet("auth undo", flag.ContinueOnError)
	file := fs.String("file", "", "auth file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *file == "" {
		return errors.New("-file is required")
	}
	unlock, err := authfile.Lock(*file)
	if err != nil {
		return err
	}
	defer unlock()
	if err := authfile.Undo(*file); err != nil {
		return err
	}
	entries, _ := authfile.ReadEntries(*file)
	return printJSON(map[string]any{"file": *file, "restored": true, "entries": len(entries)})
}
