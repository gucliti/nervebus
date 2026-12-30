package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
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

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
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
  reply       Reply to an incoming message (flags, MSGBUS_* env, or -stdin envelope)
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
	if err := fn(ctx, os.Args[2:]); err != nil {
		fmt.Fprintf(os.Stderr, "nervebus %s: %v\n", sub, err)
		os.Exit(1)
	}
}
