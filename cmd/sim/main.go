package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
)

var version = "dev"

func mustJSON(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

func stateEnv(traceID, team, ws, from, state, summary string) bus.Envelope {
	return bus.Envelope{
		TraceID: traceID, Team: team, WS: ws, From: from,
		Kind: bus.KindEvent, State: state, Summary: summary,
	}
}

func p2pEnv(traceID, corrID, team, ws, from, to, kind, summary string, payload any) bus.Envelope {
	env := bus.Envelope{
		TraceID: traceID, CorrID: corrID, Team: team, WS: ws,
		From: from, Kind: kind, Summary: summary,
		Delivery: bus.DeliveryDirect, ToTeam: team, ToWS: ws, To: to,
	}
	if payload != nil {
		env.Payload = mustJSON(payload)
	}
	return env
}

func webUISteps(cycle int, traceID, xTeamCorr, draftID string) []bus.Envelope {
	revCorr := fmt.Sprintf("corr_rev_%03d", cycle)
	qaCorr := fmt.Sprintf("corr_qa_%03d", cycle)
	qaRevCorr := fmt.Sprintf("corr_qarev_%03d", cycle)
	const team, ws = "frontend-squad", "web_ui"

	return []bus.Envelope{
		stateEnv(traceID, team, ws, "pi_frontend", bus.StateWorking, fmt.Sprintf("[#%d] Drafting Checkout API v2 consumer contract", cycle)),
		p2pEnv(traceID, revCorr, team, ws, "pi_frontend", "pi_reviewer", bus.KindRequest, "Review Checkout v2 UI types & error handling", map[string]any{"files": 4, "diff_lines": 182}),
		stateEnv(traceID, team, ws, "pi_reviewer", bus.StateWorking, "Reviewing TypeScript types & retry boundaries"),
		p2pEnv(traceID, revCorr, team, ws, "pi_reviewer", "pi_frontend", bus.KindResponse, "LGTM — types match v2 pagination schema", map[string]any{"approved": true, "comments": 0}),
		p2pEnv(traceID, qaRevCorr, team, ws, "pi_reviewer", "pi_qa", bus.KindRequest, "Run regression suite on reviewed Checkout v2 PR", map[string]any{"suite": "checkout_v2_e2e"}),
		stateEnv(traceID, team, ws, "pi_reviewer", bus.StateDone, "Code review signed off"),
		p2pEnv(traceID, qaCorr, team, ws, "pi_frontend", "pi_qa", bus.KindRequest, "Validate pagination & error codes on /v2/orders", map[string]any{"endpoint": "/v2/orders", "cases": 14}),
		stateEnv(traceID, team, ws, "pi_qa", bus.StateWorking, "Running 14 contract assertions + E2E smoke tests"),
		p2pEnv(traceID, qaCorr, team, ws, "pi_qa", "pi_frontend", bus.KindResponse, "14/14 schema checks passed; ready for cross-team handoff", map[string]any{"passed": 14, "failed": 0}),
		p2pEnv(traceID, qaRevCorr, team, ws, "pi_qa", "pi_reviewer", bus.KindResponse, "Regression suite green (0 flaky tests)", nil),
		stateEnv(traceID, team, ws, "pi_qa", bus.StateDone, "Contract & E2E verification complete"),
		{
			ID: draftID, TraceID: traceID, Team: team, ToTeam: "platform-team", WS: ws,
			From: "pi_frontend", Kind: bus.KindArtifact, ArtifactType: "openapi_spec", State: bus.StatePendingReview,
			Delivery: bus.DeliveryQueue,
			Summary:  fmt.Sprintf("[Review] Checkout OpenAPI v2.%d spec for platform-team", cycle),
			Payload:  mustJSON(map[string]any{"openapi": "3.1.0", "breaking_changes": false, "paths": []string{"/v2/orders", "/v2/orders/{id}"}}),
			Refs: []bus.Ref{{
				URI: fmt.Sprintf("https://intranet.local/artifacts/checkout-openapi-v2.%d.yaml", cycle), ContentType: "application/yaml",
				SHA256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", Title: fmt.Sprintf("checkout-openapi-v2.%d.yaml", cycle),
			}},
		},
		{
			TraceID: traceID, CorrID: xTeamCorr, Team: team, ToTeam: "platform-team", WS: ws,
			From: "pi_frontend", Kind: bus.KindRequest, Delivery: bus.DeliveryQueue,
			Summary: fmt.Sprintf("Request backend compatibility check #%d for Checkout v2", cycle),
			Payload: mustJSON(map[string]any{"coverage_pct": 96.4, "warnings": 0}),
			Refs: []bus.Ref{{
				URI: fmt.Sprintf("https://intranet.local/reports/qa-compat-%03d.md", cycle), ContentType: "text/markdown",
				SHA256: "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08", Title: fmt.Sprintf("qa-compat-%03d.md", cycle),
			}},
		},
	}
}

func coreAPISteps(cycle int, traceID, xTeamCorr string) []bus.Envelope {
	dbCorr := fmt.Sprintf("corr_db_%03d", cycle)
	secCorr := fmt.Sprintf("corr_sec_%03d", cycle)
	const team, ws = "platform-team", "core_api"

	return []bus.Envelope{
		stateEnv(traceID, team, ws, "pi_api", bus.StateWorking, "Pulled frontend-squad request from platform-team inbox; coordinating backend checks"),
		p2pEnv(traceID, dbCorr, team, ws, "pi_api", "pi_db", bus.KindRequest, "Verify /v2/orders cursor index & migration safety", nil),
		stateEnv(traceID, team, ws, "pi_db", bus.StateWorking, "Analyzing query plan for composite cursor index"),
		p2pEnv(traceID, dbCorr, team, ws, "pi_db", "pi_api", bus.KindResponse, "Index scan confirmed (<4ms p99), zero table locks", nil),
		stateEnv(traceID, team, ws, "pi_db", bus.StateDone, "DB migration check passed"),
		p2pEnv(traceID, secCorr, team, ws, "pi_api", "pi_sec", bus.KindRequest, "Audit auth scopes & rate limits on /v2/orders", nil),
		stateEnv(traceID, team, ws, "pi_sec", bus.StateWorking, "Checking RBAC scopes and token replay protections"),
		p2pEnv(traceID, secCorr, team, ws, "pi_sec", "pi_api", bus.KindResponse, "Security checks passed; rate limit policy verified", nil),
		stateEnv(traceID, team, ws, "pi_sec", bus.StateDone, "Security audit signed off"),
		{
			TraceID: traceID, CorrID: xTeamCorr, Team: team, ToTeam: "frontend-squad", WS: ws,
			From: "pi_api", Kind: bus.KindResponse, Delivery: bus.DeliveryQueue,
			Summary: "Receipt: compatibility check complete; DB & security verified",
			Payload: mustJSON(map[string]any{"status": "verified", "commit": fmt.Sprintf("a1b2c%02d", cycle)}),
		},
		stateEnv(traceID, team, ws, "pi_api", bus.StateDone, "Core API sync complete"),
	}
}

func closingSteps(cycle int, traceID string) []bus.Envelope {
	const team, ws = "frontend-squad", "web_ui"
	return []bus.Envelope{
		stateEnv(traceID, team, ws, "pi_qa", bus.StateBlocked, "Need operator confirmation: keep staging rate-limit at 120 req/min?"),
		{
			TraceID: traceID, Team: team, WS: ws, From: "pi_frontend", Kind: bus.KindArtifact,
			Delivery: bus.DeliveryBroadcast, ToTeam: team,
			Summary: fmt.Sprintf("UI preview build #%d published to workspace", cycle),
			Refs:    []bus.Ref{{URI: fmt.Sprintf("https://intranet.local/previews/web-ui-%03d", cycle), Title: "Preview Build"}},
		},
		stateEnv(traceID, team, ws, "pi_frontend", bus.StateIdle, "Waiting for next task or review decision"),
	}
}

func buildCycleSteps(cycle int, now time.Time) []bus.Envelope {
	traceID := fmt.Sprintf("trc_%03d", cycle)
	xTeamCorr := fmt.Sprintf("corr_xt_%03d", cycle)
	draftID := fmt.Sprintf("evt_draft_%03d_%x", cycle, now.Unix()%0xffff)

	steps := webUISteps(cycle, traceID, xTeamCorr, draftID)
	steps = append(steps, coreAPISteps(cycle, traceID, xTeamCorr)...)
	steps = append(steps, closingSteps(cycle, traceID)...)
	return steps
}

func verifyBridge(ctx context.Context, c *client.Client, rawURL string) error {
	health, err := c.Health(ctx)
	if err != nil {
		return fmt.Errorf("connect bridge (%s): %w", bus.RedactURL(rawURL), err)
	}
	if !health.OK {
		return fmt.Errorf("bridge (%s) reported unhealthy status", bus.RedactURL(rawURL))
	}
	who, err := c.WhoAmI(ctx)
	if err != nil {
		return fmt.Errorf("verify bridge identity (%s): %w", bus.RedactURL(rawURL), err)
	}
	if who.AuthEnabled && who.Role != "operator" {
		return fmt.Errorf("simulator requires operator role in auth mode (got role=%q team=%q); set MSGBUS_TOKEN, -token, or -token-file", who.Role, who.Team)
	}
	return nil
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func runCycle(ctx context.Context, c *client.Client, cycle int, interval time.Duration) (int, error) {
	steps := buildCycleSteps(cycle, time.Now())
	published := 0
	for i := range steps {
		env := steps[i]
		resp, err := c.PublishEvent(ctx, &env)
		if err != nil {
			if ctx.Err() != nil {
				return published, ctx.Err()
			}
			if errors.Is(err, client.ErrAuthFailed) {
				return published, err
			}
			log.Printf("sim: publish error: %v", err)
		} else {
			published++
			log.Printf("sim: seq=%d subj=%s id=%s kind=%s summary=%q", resp.Seq, resp.Subject, resp.ID, env.Kind, env.Summary)
		}
		if err := sleepWithContext(ctx, interval); err != nil {
			return published, err
		}
	}
	return published, nil
}

func runSimLoop(ctx context.Context, c *client.Client, interval time.Duration, once bool) error {
	for cycle := 1; ; cycle++ {
		published, err := runCycle(ctx, c, cycle, interval)
		if err != nil {
			return err
		}
		if once {
			if published == 0 {
				return fmt.Errorf("single cycle failed to publish any events")
			}
			log.Printf("sim: single cycle complete (%d events)", published)
			return nil
		}
		if err := sleepWithContext(ctx, interval*2); err != nil {
			return err
		}
	}
}

func main() {
	var (
		bridgeURL   = flag.String("url", envOrDefault("MSGBUS_URL", "http://127.0.0.1:8081"), "bus-bridge base URL")
		token       = flag.String("token", "", "Bearer token (overrides -token-file and MSGBUS_TOKEN)")
		tokenFile   = flag.String("token-file", "", "Optional file containing Bearer token (reloaded on 401)")
		interval    = flag.Duration("interval", 4*time.Second, "Delay between simulated messages")
		once        = flag.Bool("once", false, "Run a single scenario cycle and exit")
		httpTimeout = flag.Duration("timeout", 10*time.Second, "Per-request HTTP timeout")
		showVersion = flag.Bool("version", false, "Print sim version and exit")
	)
	flag.Parse()

	if *showVersion {
		fmt.Printf("sim %s (protocol_version=%d)\n", version, bus.ProtocolVersion)
		return
	}

	if *interval < 0 || *httpTimeout <= 0 {
		log.Fatalf("invalid timing flags: interval=%s timeout=%s", *interval, *httpTimeout)
	}

	c, err := client.NewFromTokenFlags(*bridgeURL, flag.CommandLine, *token, *tokenFile, *httpTimeout)
	if err != nil {
		log.Fatalf("configure client: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := verifyBridge(ctx, c, *bridgeURL); err != nil {
		log.Fatal(err)
	}

	log.Printf("sim: connected to %s (3 agents per workspace, interval=%s, once=%v)", bus.RedactURL(*bridgeURL), *interval, *once)

	if err := runSimLoop(ctx, c, *interval, *once); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatalf("sim: %v", err)
	}
	if ctx.Err() != nil {
		log.Printf("sim: stopped cleanly")
	}
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
