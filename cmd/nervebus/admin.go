package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/authfile"
	"github.com/gucliti/nervebus/internal/client"
)

const adminUsage = `Usage: nervebus admin <entries|enroll> <verb> [flags]

Remote principal management against a bridge started with -auth-source=kv. Every verb needs
an admin token (-token-file or MSGBUS_TOKEN) and -url; nothing touches a local auth file.

  entries list
  entries add  -role R -name N [-team T] [-ws W[,W2]] [-allowed-teams a,b] [-out ENV_FILE]
        The token is printed once, or written to ENV_FILE (0600, must not exist).
  entries rm   -id ID
  enroll create -role R -name N [-team T] [-ws W[,W2]] [-allowed-teams a,b] [-ttl 5m] [-out-code FILE]
        Print a one-time enrollment code once, or write it to FILE (0600, must not exist).
  enroll list
  enroll rm    -id ID

Every verb also takes [-url URL] [-token T | -token-file F] [-env-file FILE].
The invited side runs: nervebus enroll -code-file FILE [-out agent.env]`

const enrollUsage = `Usage: nervebus enroll (-code-file FILE | -code-stdin) [-url URL] [-env-file FILE] [-out ENV_FILE]

Redeem a one-time enrollment code for a credential. The code is never accepted on the
command line, where ps and shell history would expose it. -env-file reads MSGBUS_URL from a
KEY=VALUE file when -url and the environment leave it unset.`

// adminVerbs maps "<group> <verb>" to its handler; cmdAdmin dispatches through it.
var adminVerbs = map[string]func(context.Context, []string) error{
	"entries list":  adminEntriesList,
	"entries add":   adminEntriesAdd,
	"entries rm":    adminEntriesRemove,
	"enroll create": adminEnrollCreate,
	"enroll list":   adminEnrollList,
	"enroll rm":     adminEnrollRemove,
}

func cmdAdmin(ctx context.Context, args []string) error {
	if isHelpArg(args) || (len(args) > 1 && isHelpArg(args[1:])) {
		fmt.Fprintln(os.Stderr, adminUsage)
		return flag.ErrHelp
	}
	if len(args) < 2 {
		fmt.Fprintln(os.Stderr, adminUsage)
		return errors.New("admin needs a group and a verb")
	}
	group, verb, rest := args[0], args[1], args[2:]
	fn, ok := adminVerbs[group+" "+verb]
	if !ok {
		fmt.Fprintln(os.Stderr, adminUsage)
		return fmt.Errorf("unknown admin command %q", group+" "+verb)
	}
	return fn(ctx, rest)
}

// bindAdminFlags registers only the connection flags. The caller team, workspace and agent
// defaults (and their MSGBUS_* variables) describe the calling agent, not the principal an
// admin is creating, so they must not leak in.
func bindAdminFlags(fs *flag.FlagSet) *commonOpts {
	o := &commonOpts{fs: fs, url: envOrDefault("MSGBUS_URL", defaultBridgeURL)}
	fs.StringVar(&o.url, "url", o.url, "bus-bridge URL")
	fs.StringVar(&o.token, "token", "", "admin Bearer token (overrides -token-file and MSGBUS_TOKEN)")
	fs.StringVar(&o.tokenFile, "token-file", "", "file containing the admin Bearer token")
	bindEnvFileFlag(fs)
	return o
}

func adminClient(fs *flag.FlagSet, o *commonOpts, args []string) (*client.Client, error) {
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	return o.newClient(15 * time.Second)
}

func adminEntriesList(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("admin entries list", flag.ContinueOnError)
	cli, err := adminClient(fs, bindAdminFlags(fs), args)
	if err != nil {
		return err
	}
	res, err := cli.AdminListEntries(ctx)
	if err != nil {
		return err
	}
	return printJSON(res)
}

// scopeFlags are the principal fields shared by entries add and enroll create.
type scopeFlags struct {
	role, name, team string
	ws, allowedTeams csvList
	targetTeams      targetTeamsFlag
}

func bindScopeFlags(fs *flag.FlagSet) *scopeFlags {
	f := &scopeFlags{}
	fs.StringVar(&f.role, "role", authfile.RoleAgent, "agent|operator|observer|admin (enrollments cannot grant admin)")
	fs.StringVar(&f.name, "name", "", "principal name")
	fs.StringVar(&f.team, "team", "", "team (required for agents)")
	fs.Var(&f.ws, "ws", "allowed workspace (comma separated or repeated)")
	fs.Var(&f.allowedTeams, "allowed-teams", "operator: extra teams; observer: the teams it may read")
	fs.Var(&f.targetTeams, "allowed-target-teams", "agent: the only other teams it may send to besides its own; omit for no limit")
	return f
}

func adminEntriesAdd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("admin entries add", flag.ContinueOnError)
	o := bindAdminFlags(fs)
	sf := bindScopeFlags(fs)
	out := fs.String("out", "", "write MSGBUS_* credentials to this new 0600 env file instead of stdout")
	cli, err := adminClient(fs, o, args)
	if err != nil {
		return err
	}
	res, err := cli.AdminAddEntry(ctx, api.AdminEntryRequest{Role: sf.role, Name: sf.name, Team: sf.team,
		AllowedTeams: sf.allowedTeams, AllowedWorkspaces: sf.ws, AllowedTargetTeams: sf.targetTeams})
	if err != nil {
		return err
	}
	view := map[string]any{"id": res.ID, "role": res.Role, "name": res.Name, "team": res.Team, "allowed_workspaces": res.AllowedWorkspaces}
	if len(res.AllowedTargetTeams) > 0 {
		view["allowed_target_teams"] = res.AllowedTargetTeams
	}
	if *out == "" {
		view["token"] = res.Token
		return printJSON(view)
	}
	entry := authfile.Entry{Token: res.Token, Name: res.Name, Team: res.Team, Role: res.Role, AllowedWorkspaces: res.AllowedWorkspaces}
	if err := writeCredentialFile(*out, o.url, &entry); err != nil {
		return fmt.Errorf("entry %s was created but its token could not be saved (remove it with: nervebus admin entries rm -id %s): %w", res.ID, res.ID, err)
	}
	view["env_file"] = *out
	return printJSON(view)
}

func writeCredentialFile(path, url string, e *authfile.Entry) error {
	body, err := envFileBody(url, e)
	if err != nil {
		return err
	}
	return authfile.WriteNew(path, []byte(body))
}

func adminEntriesRemove(ctx context.Context, args []string) error {
	return adminRemoveByID(ctx, "admin entries rm", args, func(cli *client.Client, id string) error {
		return cli.AdminDeleteEntry(ctx, id)
	})
}

func adminEnrollRemove(ctx context.Context, args []string) error {
	return adminRemoveByID(ctx, "admin enroll rm", args, func(cli *client.Client, id string) error {
		return cli.AdminDeleteEnrollment(ctx, id)
	})
}

func adminRemoveByID(_ context.Context, name string, args []string, do func(*client.Client, string) error) error {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	id := fs.String("id", "", "id from the list command")
	cli, err := adminClient(fs, bindAdminFlags(fs), args)
	if err != nil {
		return err
	}
	if *id == "" {
		return errors.New("-id is required")
	}
	if err := do(cli, *id); err != nil {
		return err
	}
	return printJSON(map[string]any{"removed": *id})
}

func adminEnrollList(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("admin enroll list", flag.ContinueOnError)
	cli, err := adminClient(fs, bindAdminFlags(fs), args)
	if err != nil {
		return err
	}
	res, err := cli.AdminListEnrollments(ctx)
	if err != nil {
		return err
	}
	return printJSON(res)
}

func adminEnrollCreate(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("admin enroll create", flag.ContinueOnError)
	o := bindAdminFlags(fs)
	sf := bindScopeFlags(fs)
	ttl := fs.Duration("ttl", 0, "code lifetime (default: the bridge's -enroll-ttl, max 24h)")
	outCode := fs.String("out-code", "", "write the code to this new 0600 file instead of stdout")
	cli, err := adminClient(fs, o, args)
	if err != nil {
		return err
	}
	res, err := cli.AdminCreateEnrollment(ctx, api.AdminEnrollmentRequest{Role: sf.role, Name: sf.name, Team: sf.team,
		AllowedTeams: sf.allowedTeams, AllowedWorkspaces: sf.ws, AllowedTargetTeams: sf.targetTeams,
		TTLSeconds: int(ttl.Seconds())})
	if err != nil {
		return err
	}
	view := map[string]any{"id": res.ID, "role": res.Role, "name": res.Name, "team": res.Team, "expires_at": res.ExpiresAt}
	if len(res.AllowedTargetTeams) > 0 {
		view["allowed_target_teams"] = res.AllowedTargetTeams
	}
	if *outCode == "" {
		view["code"] = res.Code
		return printJSON(view)
	}
	if err := authfile.WriteNew(*outCode, []byte(res.Code+"\n")); err != nil {
		_ = cli.AdminDeleteEnrollment(ctx, res.ID) // an undeliverable code must not stay valid
		return fmt.Errorf("enrollment %s revoked because its code could not be saved: %w", res.ID, err)
	}
	view["code_file"] = *outCode
	return printJSON(view)
}

// cmdEnroll redeems a code. The code reaches the process only through a file or stdin.
func cmdEnroll(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("enroll", flag.ContinueOnError)
	urlFlag := fs.String("url", envOrDefault("MSGBUS_URL", defaultBridgeURL), "bridge URL")
	codeFile := fs.String("code-file", "", "file holding the enrollment code")
	codeStdin := fs.Bool("code-stdin", false, "read the enrollment code from stdin")
	bindEnvFileFlag(fs)
	out := fs.String("out", "", "write MSGBUS_* credentials to this new 0600 env file instead of stdout")
	fs.Func("code", "", func(string) error {
		return errors.New("refusing -code: a code on the command line leaks through ps and shell history; use -code-file or -code-stdin")
	})
	fs.Usage = func() {
		fmt.Fprintln(os.Stderr, enrollUsage)
		fmt.Fprintln(os.Stderr, "\nFlags:")
		fs.SetOutput(os.Stderr)
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	code, err := readEnrollCode(*codeFile, *codeStdin, os.Stdin)
	if err != nil {
		return err
	}
	res, err := client.New(*urlFlag, code, 15*time.Second).Enroll(ctx)
	if err != nil {
		return err
	}
	entry := authfile.Entry{Token: res.Token, Name: res.Name, Team: res.Team, Role: res.Role, AllowedWorkspaces: res.AllowedWorkspaces}
	view := map[string]any{"role": res.Role, "name": res.Name, "team": res.Team, "allowed_workspaces": res.AllowedWorkspaces}
	if len(res.AllowedTargetTeams) > 0 {
		view["allowed_target_teams"] = res.AllowedTargetTeams
	}
	if *out == "" {
		view["token"] = res.Token
		return printJSON(view)
	}
	if err := writeCredentialFile(*out, *urlFlag, &entry); err != nil {
		return fmt.Errorf("enrolled as %s but the credential could not be saved; ask an admin to remove the entry and issue a new code: %w", entry.Identity(), err)
	}
	view["env_file"] = *out
	return printJSON(view)
}

func readEnrollCode(file string, stdin bool, in io.Reader) (string, error) {
	if (file == "") == !stdin {
		return "", errors.New("pass exactly one of -code-file or -code-stdin")
	}
	var raw string
	if file != "" {
		b, err := os.ReadFile(file)
		if err != nil {
			return "", fmt.Errorf("read code file: %w", err)
		}
		raw = string(b)
	} else {
		line, err := bufio.NewReader(in).ReadString('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return "", fmt.Errorf("read code: %w", err)
		}
		raw = line
	}
	code := strings.TrimSpace(raw)
	if !strings.HasPrefix(code, authfile.EnrollPrefix) {
		return "", errors.New("input is not an enrollment code")
	}
	return code, nil
}
