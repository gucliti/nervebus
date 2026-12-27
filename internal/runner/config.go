package runner

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
)

const (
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

// Config holds runtime settings for the hub v2 stream runner.
type Config struct {
	BridgeURL             string
	Token                 string
	TokenFile             string
	Team                  string
	WS                    string
	Agent                 string
	Command               []string
	WakeKinds             []string
	ArtifactTypes         []string
	MaxConcurrency        int
	MaxRunsPerMinute      int
	MaxRetries            int
	DeterministicExitCode int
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
	DefaultTeam           string        // Hint populated by ResolveIdentity when -team is omitted.
	IdentityName          string        // Hint populated by ResolveIdentity from /api/whoami.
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

// errHubAuthRequired is returned when the bridge runs without token authentication.
// Hub streams bind to a token identity, so there is nothing to join and retrying cannot help.
var errHubAuthRequired = errors.New("hub v2 requires token authentication: the bridge runs without auth; restart bus-bridge with -auth-file and use an agent token")

func applyHubIdentity(cfg *Config, info client.WhoAmIResponse) error {
	if !info.AuthEnabled {
		return errHubAuthRequired
	}
	if info.Role != "agent" {
		return fmt.Errorf("hub v2 requires an agent token (got role %q)", info.Role)
	}
	if info.DefaultWS == "" || info.Name == "" || info.Team == "" {
		return fmt.Errorf("hub v2 requires an agent token with one team and one workspace")
	}
	if cfg.Team != "" && cfg.Team != info.Team {
		return fmt.Errorf("hub v2 identity comes from the token (team %q), not configured team %q", info.Team, cfg.Team)
	}
	if cfg.WS != "" && cfg.WS != info.DefaultWS {
		return fmt.Errorf("hub v2 identity comes from the token (ws %q), not configured ws %q", info.DefaultWS, cfg.WS)
	}
	if cfg.Agent != "" && cfg.Agent != info.Name {
		return fmt.Errorf("hub v2 identity comes from the token (agent %q), not configured agent %q", info.Name, cfg.Agent)
	}
	cfg.Team, cfg.WS, cfg.Agent = info.Team, info.DefaultWS, info.Name
	return nil
}

// ResolveIdentity populates the hub v2 target identity from GET /api/whoami.
func ResolveIdentity(ctx context.Context, cli *client.Client, cfg *Config) (client.WhoAmIResponse, error) {
	cfg.applyDefaults()
	var info client.WhoAmIResponse
	info, err := fetchWhoAmI(ctx, cli, cfg, true)
	if err != nil {
		return info, err
	}
	if err := applyHubIdentity(cfg, info); err != nil {
		return info, err
	}
	return info, nil
}

func (c *Config) validateTarget() error {
	if c.Team == "" || c.WS == "" || c.Agent == "" {
		return fmt.Errorf("hub v2 requires an agent token with team, workspace and agent identity")
	}
	if !bus.IsValidToken(c.Team) || !bus.IsValidToken(c.WS) || !bus.IsValidToken(c.Agent) {
		return fmt.Errorf("invalid hub v2 target tokens")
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
	if c.DeterministicExitCode < 1 || c.DeterministicExitCode > 255 {
		return fmt.Errorf("deterministic exit code must be in 1..255, got %d", c.DeterministicExitCode)
	}
	return nil
}

// MatchesFilter reports whether an envelope should wake the child agent.
// Non-matching messages are explicitly acked and logged as skipped.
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
