package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
)

const defaultBridgeURL = "http://127.0.0.1:8081"

var version = "dev"

type commonOpts struct {
	fs        *flag.FlagSet
	url       string
	token     string
	tokenFile string
	team      string
	ws        string
	agent     string
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func bindCommonFlags(fs *flag.FlagSet) *commonOpts {
	o := &commonOpts{
		fs:    fs,
		url:   envOrDefault("MSGBUS_URL", defaultBridgeURL),
		team:  os.Getenv("MSGBUS_TEAM"),
		ws:    os.Getenv("MSGBUS_WS"),
		agent: os.Getenv("MSGBUS_AGENT"),
	}
	fs.StringVar(&o.url, "url", o.url, "bus-bridge URL (default 8081 local dev; use 8080 for Docker Compose)")
	// Keep default empty so -h never prints MSGBUS_TOKEN; resolve precedence in client.ResolveTokenSource.
	fs.StringVar(&o.token, "token", "", "Bearer token (overrides -token-file and MSGBUS_TOKEN)")
	fs.StringVar(&o.tokenFile, "token-file", "", "Optional file containing Bearer token (reloaded on 401)")
	fs.StringVar(&o.team, "team", o.team, "Caller team (optional; auto-detected via /api/whoami)")
	fs.StringVar(&o.ws, "ws", o.ws, "Caller workspace (optional if token has a single allowed workspace)")
	fs.StringVar(&o.agent, "agent", o.agent, "Caller agent ID (optional; defaults to token name)")
	bindEnvFileFlag(fs)
	return o
}

func (o *commonOpts) newClient(timeout time.Duration) (*client.Client, error) {
	return client.NewFromTokenFlags(o.url, o.fs, o.token, o.tokenFile, timeout)
}

func (o *commonOpts) resolveIdentity(ctx context.Context, cli *client.Client) (team, ws, agent string, err error) {
	info, err := cli.WhoAmI(ctx)
	if err != nil {
		if o.team != "" && o.ws != "" {
			return o.team, o.ws, defaultAgent(o.agent, ""), nil
		}
		return "", "", "", fmt.Errorf("whoami failed (pass -team and -ws explicitly or fix URL/token): %w", err)
	}
	team = firstNonEmpty(o.team, info.Team)
	ws = firstNonEmpty(o.ws, info.DefaultWS, team)
	agent = defaultAgent(o.agent, info.Name)
	if ws == "" {
		return "", "", "", fmt.Errorf("cannot determine workspace; pass -ws")
	}
	return team, ws, agent, nil
}

func defaultAgent(explicit, identityName string) string {
	return firstNonEmpty(explicit, identityName, "nervebus_cli")
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

// marshalIndented encodes v the way printJSON prints it (two-space indent, trailing newline).
func marshalIndented(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return unescapeHTMLJSON(buf.Bytes()), nil
}

// unescapeHTMLJSON turns the \u003c, \u003e and \u0026 escapes that Go's encoder (and the
// bridge) put in JSON strings back into < > &, so envelopes read as written. An escaped
// backslash followed by u003c is left alone.
func unescapeHTMLJSON(b []byte) []byte {
	if !bytes.Contains(b, []byte(`\u00`)) {
		return b
	}
	out := make([]byte, 0, len(b))
	for i := 0; i < len(b); i++ {
		if b[i] != '\\' || i+1 >= len(b) {
			out = append(out, b[i])
			continue
		}
		if b[i+1] == 'u' && i+6 <= len(b) {
			if c, ok := htmlEscapes[strings.ToLower(string(b[i+2:i+6]))]; ok {
				out = append(out, c)
				i += 5
				continue
			}
		}
		out = append(out, b[i], b[i+1])
		i++
	}
	return out
}

var htmlEscapes = map[string]byte{"003c": '<', "003e": '>', "0026": '&'}

func printJSON(v any) error {
	data, err := marshalIndented(v)
	if err != nil {
		return err
	}
	_, err = os.Stdout.Write(data)
	return err
}

func usage() {
	fmt.Fprint(os.Stderr, `Usage: nervebus <command> [flags] [args...]

Commands:
  health      Check bus-bridge & JetStream readiness (/healthz)
  whoami      Inspect Bearer token identity (/api/whoami)
  delivery    Show the delivery/ack receipt of one event id (/api/delivery/<id>, read-only)
  presence    List live agent leases (/api/presence; scoped to the token's workspaces)
  state       Report agent state (idle|working|blocked|done|error|offline)
  heartbeat   Emit a liveness heartbeat (idle|working; routes to /api/presence)
  rejoin      Reopen the presence lease after a leave; prints the seq to pass as -gen / -presence-gen
  leave       Mark this agent offline on the Board (alias for state offline)
  send        Send a request or artifact (intra-team or cross-team)
  reply       Reply to an incoming message (flags, MSGBUS_* env, -in <file> or -stdin envelope)
  watch       Tail stream events as NDJSON over read-only SSE (no durable consumer)
  wait        Block (zero LLM tokens) until a matching message arrives
  run         Run pull-based agent wakeup daemon (nervebus run [flags] -- <cmd>)
  review      Review drafts: withdraw <draftId> (nervebus review)
  auth        Edit a bridge auth file offline: add|rm|list|undo (nervebus auth help)
  admin       Manage principals and enrollment codes on a kv-mode bridge (nervebus admin)
  enroll      Redeem a one-time enrollment code for a credential (-code-file / -code-stdin)
  version     Print CLI and protocol version (also -v, --version)
  help        Show this help

Environment defaults: MSGBUS_URL (8081 local / 8080 compose), MSGBUS_TOKEN, MSGBUS_TEAM, MSGBUS_WS, MSGBUS_AGENT
`)
}

type cmdFunc func(ctx context.Context, args []string) error

var commands = map[string]cmdFunc{
	"health":    cmdHealth,
	"whoami":    cmdWhoAmI,
	"delivery":  cmdDelivery,
	"presence":  cmdPresence,
	"state":     cmdState,
	"heartbeat": cmdHeartbeat,
	"rejoin":    cmdRejoin,
	"leave":     cmdLeave,
	"send":      cmdSend,
	"reply":     cmdReply,
	"watch":     cmdWatch,
	"wait":      cmdWait,
	"run":       cmdRun,
	"review":    cmdReview,
	"auth":      cmdAuth,
	"admin":     cmdAdmin,
	"enroll":    cmdEnroll,
	"version":   cmdVersion,
}

func cmdVersion(_ context.Context, _ []string) error {
	return printJSON(map[string]any{
		"cli_version":      version,
		"protocol_version": bus.ProtocolVersion,
	})
}

// subcommandAlias maps the conventional version flags onto the version subcommand.
func subcommandAlias(arg string) string {
	switch arg {
	case "-v", "--version", "-version":
		return "version"
	}
	return arg
}

// missingTokenHint explains a 401 that came from sending no Bearer token at all. It stays
// silent when a token was supplied (a wrong or expired one is a different problem) and never
// prints a token value.
func missingTokenHint(err error, args []string, envToken string) string {
	var authErr *client.AuthError
	if !errors.As(err, &authErr) || authErr.Status != http.StatusUnauthorized || envToken != "" {
		return ""
	}
	for _, a := range args {
		name, _, _ := strings.Cut(strings.TrimLeft(a, "-"), "=")
		if strings.HasPrefix(a, "-") && (name == "token" || name == "token-file") {
			return ""
		}
	}
	return "hint: no Bearer token set; export MSGBUS_TOKEN or pass -token-file or -env-file (in Pi/DSH plugin sessions use built-in tools; 'nervebus health' needs no token)"
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	sub := subcommandAlias(os.Args[1])
	if sub == "help" || sub == "-h" || sub == "--help" {
		usage()
		return
	}
	fn, ok := commands[sub]
	if !ok {
		fmt.Fprintf(os.Stderr, "unknown command: %s\n\n", strings.TrimSpace(sub))
		usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if code := reportError(os.Stderr, sub, os.Args[2:], runCommand(ctx, fn, os.Args[2:])); code != 0 {
		os.Exit(code)
	}
}

// tokenlessCommands never send a Bearer token (enroll redeems a one-time code, auth edits a
// file, health is open), so "no Bearer token set" would mislead after their 401.
var tokenlessCommands = map[string]bool{"enroll": true, "health": true, "auth": true}

// reportError prints a command's failure and returns the exit code. Asking for help is not a
// failure: the usage is already printed, so it prints nothing and returns 0.
func reportError(w io.Writer, sub string, args []string, err error) int {
	if err == nil || errors.Is(err, flag.ErrHelp) {
		return 0
	}
	_, _ = fmt.Fprintf(w, "nervebus %s: %v\n", sub, err)
	if !tokenlessCommands[sub] {
		if hint := missingTokenHint(err, args, os.Getenv("MSGBUS_TOKEN")); hint != "" {
			_, _ = fmt.Fprintln(w, hint)
		}
	}
	return 1
}
