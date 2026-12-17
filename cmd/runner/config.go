package main

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
)

const (
	defaultPollWait              = 25 * time.Second
	maxServerPollWait            = 30 * time.Second
	defaultHTTPTimeout           = 45 * time.Second
	defaultRunTimeout            = 5 * time.Minute
	defaultHeartbeatInterval     = 25 * time.Second
	defaultMaxBackoff            = 30 * time.Second
	defaultMaxConcurrency        = 2
	defaultMaxRetries            = 5
	defaultDeterministicExitCode = 2
	defaultDedupLimit            = 2048
)

// Config holds all runtime settings for the pull-based agent wakeup runner (ADR-0010).
type Config struct {
	BridgeURL             string
	Token                 string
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
		c.MaxConcurrency = defaultMaxConcurrency
	}
	if c.MaxRetries <= 0 {
		c.MaxRetries = defaultMaxRetries
	}
	if c.DeterministicExitCode == 0 {
		c.DeterministicExitCode = defaultDeterministicExitCode
	}
	if c.PollWait <= 0 {
		c.PollWait = defaultPollWait
	}
	if c.PollWait > maxServerPollWait {
		c.PollWait = maxServerPollWait
	}
	if c.HTTPTimeout <= 0 {
		c.HTTPTimeout = defaultHTTPTimeout
	}
	if c.RunTimeout <= 0 {
		c.RunTimeout = defaultRunTimeout
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = defaultHeartbeatInterval
	}
	if c.MaxBackoff <= 0 {
		c.MaxBackoff = defaultMaxBackoff
	}
	if c.DedupLimit <= 0 {
		c.DedupLimit = defaultDedupLimit
	}
}

func (c *Config) validateTarget() error {
	hasTeam := c.Team != ""
	hasAgent := c.WS != "" || c.Agent != ""
	if hasTeam == hasAgent {
		return fmt.Errorf("specify either -team (team runner) or -ws + -agent (per-agent runner)")
	}
	if hasTeam {
		if !bus.IsValidToken(c.Team) {
			return fmt.Errorf("invalid team token %q", c.Team)
		}
		if c.Consumer == "" || c.Consumer == "default" {
			return fmt.Errorf("team runner requires a dedicated -consumer name (never \"default\")")
		}
		if !bus.IsValidToken(c.Consumer) {
			return fmt.Errorf("invalid consumer token %q", c.Consumer)
		}
		return nil
	}
	if !bus.IsValidToken(c.WS) || c.WS == bus.ReservedInboxToken || !bus.IsValidToken(c.Agent) {
		return fmt.Errorf("per-agent runner requires valid -ws and -agent tokens")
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

func parseCSVTokens(raw string) []string {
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

func readTokenFile(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read token file: %w", err)
	}
	return strings.TrimSpace(string(data)), nil
}
