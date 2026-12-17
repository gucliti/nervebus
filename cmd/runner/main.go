package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
)

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func parseRunnerFlags() (Config, error) {
	cfg := Config{
		BridgeURL:             envOrDefault("MSGBUS_URL", "http://127.0.0.1:8081"),
		Token:                 os.Getenv("MSGBUS_TOKEN"),
		MaxConcurrency:        defaultMaxConcurrency,
		MaxRetries:            defaultMaxRetries,
		DeterministicExitCode: defaultDeterministicExitCode,
		PollWait:              defaultPollWait,
		HTTPTimeout:           defaultHTTPTimeout,
		RunTimeout:            defaultRunTimeout,
		HeartbeatInterval:     defaultHeartbeatInterval,
		DedupFile:             "./runner-dedup.jsonl",
		DedupLimit:            defaultDedupLimit,
	}
	var tokenFile, wakeKinds, artTypes string
	flag.StringVar(&cfg.BridgeURL, "bridge", cfg.BridgeURL, "bus-bridge base URL")
	flag.StringVar(&cfg.Token, "token", cfg.Token, "Bearer token for authenticated bus-bridge")
	flag.StringVar(&tokenFile, "token-file", "", "Optional path to file containing Bearer token (0600)")
	flag.StringVar(&cfg.Team, "team", "", "Team name for team-inbox runner mode")
	flag.StringVar(&cfg.Consumer, "consumer", "", "Dedicated consumer name for team runner (required, never 'default')")
	flag.StringVar(&cfg.WS, "ws", "", "Workspace name for per-agent runner mode")
	flag.StringVar(&cfg.Agent, "agent", "", "Agent name for per-agent runner mode")
	flag.StringVar(&wakeKinds, "wake-kinds", "artifact,request", "Comma-separated envelope kinds that wake the agent")
	flag.StringVar(&artTypes, "artifact-types", "", "Optional comma-separated artifact_type allowlist")
	flag.IntVar(&cfg.MaxConcurrency, "max-concurrency", cfg.MaxConcurrency, "Max concurrent child agent runs on this host")
	flag.IntVar(&cfg.MaxRunsPerMinute, "max-runs-per-min", 0, "Optional max agent invocations per minute (0 = unlimited)")
	flag.IntVar(&cfg.MaxRetries, "max-retries", cfg.MaxRetries, "Max delivery attempts before ack+alert (clamped to server max_deliver)")
	flag.IntVar(&cfg.DeterministicExitCode, "deterministic-exit", cfg.DeterministicExitCode, "Child exit code treated as permanent failure (immediate ack)")
	flag.DurationVar(&cfg.PollWait, "poll-wait", cfg.PollWait, "Long-poll wait duration per pull (max 30s)")
	flag.DurationVar(&cfg.HTTPTimeout, "http-timeout", cfg.HTTPTimeout, "HTTP client timeout (must exceed -poll-wait)")
	flag.DurationVar(&cfg.RunTimeout, "run-timeout", cfg.RunTimeout, "Per-invocation timeout for the child agent command")
	flag.DurationVar(&cfg.HeartbeatInterval, "heartbeat", cfg.HeartbeatInterval, "Interval for sending +WPI in_progress heartbeats")
	flag.StringVar(&cfg.DedupFile, "dedup-file", cfg.DedupFile, "Path to persistent completed-envelope dedup file")
	flag.IntVar(&cfg.DedupLimit, "dedup-limit", cfg.DedupLimit, "Max entries retained in the local dedup file")
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "Usage: bus-runner [flags] -- <agent-command> [args...]\n\nFlags:\n")
		flag.PrintDefaults()
	}
	flag.Parse()

	if cfg.Token == "" && tokenFile != "" {
		tok, err := readTokenFile(tokenFile)
		if err != nil {
			return cfg, err
		}
		cfg.Token = tok
	}
	cfg.Command = flag.Args()
	cfg.WakeKinds = parseCSVTokens(wakeKinds)
	cfg.ArtifactTypes = parseCSVTokens(artTypes)
	return cfg, nil
}

func main() {
	cfg, err := parseRunnerFlags()
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	dedup, err := OpenDedupStore(cfg.DedupFile, cfg.DedupLimit)
	if err != nil {
		log.Fatalf("open dedup store: %v", err)
	}
	runner, err := NewRunner(cfg, dedup, os.Stderr)
	if err != nil {
		log.Fatalf("invalid config: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	runner.logJSON("runner_start", map[string]any{
		"bridge": cfg.BridgeURL, "team": cfg.Team, "consumer": cfg.Consumer,
		"ws": cfg.WS, "agent": cfg.Agent, "max_concurrency": cfg.MaxConcurrency,
	})
	if err := runner.Run(ctx); err != nil {
		log.Fatalf("runner failed: %v", err)
	}
	runner.logJSON("runner_stop", map[string]any{})
}
