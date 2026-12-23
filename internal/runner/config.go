package runner

import (
	"context"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
)

const (
	DefaultPollWait              = 25 * time.Second
	maxServerPollWait            = 30 * time.Second
	DefaultHTTPTimeout           = 45 * time.Second
	DefaultRunTimeout            = 15 * time.Minute
	DefaultHeartbeatInterval     = 25 * time.Second
	DefaultPresenceInterval      = 60 * time.Second
	defaultMaxBackoff            = 30 * time.Second
	DefaultMaxConcurrency        = 2
	DefaultMaxRetries            = 5
	DefaultDeterministicExitCode = 2
	DefaultDedupLimit            = 2048
)

// Config holds all runtime settings for the pull-based agent wakeup runner (ADR-0010).
type Config struct {
	BridgeURL             string
	Token                 string
	TokenFile             string
	Team                  string
	Consumer              string
	WS                    string
	Agent                 string
	Command               []string
	WakeKinds             []string
	ArtifactTypes         []string
	MaxConcurrency        int
	MaxRunsPerMinute      int
	MaxRetries            int
	DeterministicExitCode int
	PollWait              time.Duration
	HTTPTimeout           time.Duration
	RunTimeout            time.Duration
	HeartbeatInterval     time.Duration
	MaxBackoff            time.Duration
	DedupFile             string
	DedupLimit            int
	NoPassToken           bool          // Opt-out: do not inject MSGBUS_TOKEN into child processes.
	ReportState           bool          // Auto-publish working/done/error state events around child execution.
	SkipExpired           bool          // Ack+skip envelopes whose expires_at (RFC3339) has passed.
	PresenceInterval      time.Duration // Interval for idle presence heartbeats (default 60s, below 180s Board TTL).
	DisablePresence       bool          // Opt-out: skip start idle, heartbeat, and graceful offline events.
	DefaultWS             string        // Hint populated by ResolveIdentity when -ws is omitted.
	DefaultTeam           string // Hint populated by ResolveIdentity when -team is omitted.
	IdentityName          string // Hint populated by ResolveIdentity from /api/whoami.
}

func (c *Config) applyDefaults() {
	if c.BridgeURL == "" {
		c.BridgeURL = "http://127.0.0.1:8081"
	}
	c.BridgeURL = strings.TrimRight(c.BridgeURL, "/")
	if len(c.WakeKinds) == 0 {
		c.WakeKinds = []string{bus.KindArtifact, bus.KindRequest}
	}
	if c.MaxConcurrency <= 0 {
		c.MaxConcurrency = DefaultMaxConcurrency
	}
	if c.MaxRetries <= 0 {
		c.MaxRetries = DefaultMaxRetries
	}
	if c.DeterministicExitCode == 0 {
		c.DeterministicExitCode = DefaultDeterministicExitCode
	}
	if c.PollWait <= 0 {
		c.PollWait = DefaultPollWait
	}
	if c.PollWait > maxServerPollWait {
		c.PollWait = maxServerPollWait
	}
	if c.HTTPTimeout <= 0 {
		c.HTTPTimeout = DefaultHTTPTimeout
	}
	if c.RunTimeout <= 0 {
		c.RunTimeout = DefaultRunTimeout
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = DefaultHeartbeatInterval
	}
	if !c.DisablePresence && c.PresenceInterval <= 0 {
		c.PresenceInterval = DefaultPresenceInterval
	}
	if c.MaxBackoff <= 0 {
		c.MaxBackoff = defaultMaxBackoff
	}
	if c.DedupLimit <= 0 {
		c.DedupLimit = DefaultDedupLimit
	}
}

var invalidTokenCharRe = regexp.MustCompile(`[^a-zA-Z0-9_-]+`)

func sanitizeConsumerToken(raw string) string {
	s := invalidTokenCharRe.ReplaceAllString(strings.TrimSpace(raw), "-")
	s = strings.Trim(s, "-_")
	if s == "" {
		s = "local"
	}
	const prefix = "runner-"
	maxHost := 64 - len(prefix)
	if len(s) > maxHost {
		s = strings.TrimRight(s[:maxHost], "-_")
		if s == "" {
			s = "local"
		}
	}
	return prefix + s
}

func defaultConsumerName() string {
	host, err := os.Hostname()
	if err != nil {
		return "runner-local"
	}
	return sanitizeConsumerToken(host)
}

func applyWhoAmIHints(cfg *Config, info client.WhoAmIResponse) {
	if info.DefaultWS != "" {
		cfg.DefaultWS = info.DefaultWS
	}
	if info.Team != "" {
		cfg.DefaultTeam = info.Team
	}
	if info.Name != "" {
		cfg.IdentityName = info.Name
	}
}

func buildRunnerClient(cfg Config) (*client.Client, error) {
	if cfg.TokenFile != "" {
		return client.NewWithTokenFile(cfg.BridgeURL, cfg.TokenFile, cfg.HTTPTimeout)
	}
	return client.New(cfg.BridgeURL, cfg.Token, cfg.HTTPTimeout), nil
}

func fetchWhoAmI(ctx context.Context, cli *client.Client, cfg *Config, required bool) (client.WhoAmIResponse, error) {
	if cli == nil {
		var err error
		cli, err = buildRunnerClient(*cfg)
		if err != nil {
			if required {
				return client.WhoAmIResponse{}, fmt.Errorf("init client for /api/whoami: %w", err)
			}
			return client.WhoAmIResponse{}, nil
		}
	}
	info, err := cli.WhoAmI(ctx)
	if err != nil {
		if required {
			return info, fmt.Errorf("auto-detect identity via /api/whoami: %w", err)
		}
		return info, nil
	}
	applyWhoAmIHints(cfg, info)
	return info, nil
}

func applyIdentityTarget(cfg *Config, info client.WhoAmIResponse) error {
	if cfg.Team != "" {
		if cfg.Agent != "" && cfg.WS == "" && info.DefaultWS != "" {
			cfg.WS = info.DefaultWS
		}
		return nil
	}
	if cfg.WS == "" && cfg.Agent == "" {
		if info.Team != "" {
			cfg.Team = info.Team
			return nil
		}
		if info.DefaultWS != "" && info.Name != "" {
			cfg.WS, cfg.Agent = info.DefaultWS, info.Name
			return nil
		}
		return fmt.Errorf("token has no team or default workspace; specify -team or -ws + -agent")
	}
	if cfg.WS == "" && cfg.Agent != "" {
		if info.DefaultWS == "" {
			return fmt.Errorf("token has no single default workspace; specify -ws")
		}
		cfg.WS = info.DefaultWS
	}
	return nil
}

// ResolveIdentity fills missing target fields (-team, -ws, -consumer) using GET /api/whoami
// and a hostname-derived consumer name so runners can start with just -bridge, -token, and -- <cmd>.
// Returns (info, autoConsumer, err).
func ResolveIdentity(ctx context.Context, cli *client.Client, cfg *Config) (client.WhoAmIResponse, bool, error) {
	cfg.applyDefaults()
	needWhoAmI := (cfg.Team == "" && cfg.WS == "") || (cfg.Team != "" && cfg.Agent != "" && cfg.WS == "")
	wantHints := cfg.WS == "" || cfg.IdentityName == "" || (cfg.Team == "" && cfg.DefaultTeam == "")

	var info client.WhoAmIResponse
	if needWhoAmI || wantHints {
		var err error
		info, err = fetchWhoAmI(ctx, cli, cfg, needWhoAmI)
		if err != nil {
			return info, false, err
		}
	}
	if err := applyIdentityTarget(cfg, info); err != nil {
		return info, false, err
	}
	autoConsumer := cfg.Team != "" && cfg.Consumer == ""
	if autoConsumer {
		cfg.Consumer = defaultConsumerName()
	}
	return info, autoConsumer, nil
}

func validateTeamTarget(team, consumer string) error {
	if !bus.IsValidToken(team) {
		return fmt.Errorf("invalid team token %q", team)
	}
	if consumer == "" || consumer == "default" {
		return fmt.Errorf("team runner requires a dedicated -consumer name (never \"default\")")
	}
	if !bus.IsValidToken(consumer) {
		return fmt.Errorf("invalid consumer token %q", consumer)
	}
	return nil
}

func (c *Config) validateTarget() error {
	hasTeam := c.Team != ""
	hasAgentInbox := c.WS != "" && c.Agent != ""
	if !hasTeam && !hasAgentInbox {
		return fmt.Errorf("specify -team (team inbox), -ws + -agent (per-agent inbox), or both")
	}
	if hasTeam {
		if err := validateTeamTarget(c.Team, c.Consumer); err != nil {
			return err
		}
	}
	if c.Agent != "" && !hasAgentInbox {
		return fmt.Errorf("per-agent inbox requires valid -ws and -agent tokens")
	}
	if c.WS != "" && (!bus.IsValidToken(c.WS) || c.WS == bus.ReservedInboxToken) {
		return fmt.Errorf("invalid ws token %q", c.WS)
	}
	if c.Agent != "" && !bus.IsValidToken(c.Agent) {
		return fmt.Errorf("invalid agent token %q", c.Agent)
	}
	return nil
}

func (c *Config) Validate() error {
	c.applyDefaults()
	if err := c.validateTarget(); err != nil {
		return err
	}
	if len(c.Command) == 0 || c.Command[0] == "" {
		return fmt.Errorf("agent command is required (pass after --)")
	}
	if c.HTTPTimeout <= c.PollWait {
		return fmt.Errorf("http timeout (%s) must exceed poll wait (%s)", c.HTTPTimeout, c.PollWait)
	}
	if c.DeterministicExitCode < 1 || c.DeterministicExitCode > 255 {
		return fmt.Errorf("deterministic exit code must be in 1..255, got %d", c.DeterministicExitCode)
	}
	return nil
}

// MatchesFilter reports whether an envelope should wake the child agent.
// Non-matching messages are explicitly acked and logged as skipped (ADR-0010 §2).
func (c *Config) MatchesFilter(env *bus.Envelope) bool {
	if !slices.Contains(c.WakeKinds, env.Kind) {
		return false
	}
	if env.Kind == bus.KindArtifact && len(c.ArtifactTypes) > 0 {
		return slices.Contains(c.ArtifactTypes, env.ArtifactType)
	}
	return true
}

// ExpandWakeKinds parses -wake-kinds, expanding "all" or "*" to artifact,request,response.
func ExpandWakeKinds(raw string) []string {
	trimmed := strings.TrimSpace(strings.ToLower(raw))
	if trimmed == "all" || trimmed == "*" {
		return []string{bus.KindArtifact, bus.KindRequest, bus.KindResponse}
	}
	return ParseCSVTokens(raw)
}

// ParseCSVTokens splits a comma-separated string into trimmed non-empty tokens.
func ParseCSVTokens(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
