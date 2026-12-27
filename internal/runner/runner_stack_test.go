package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
	"github.com/gucliti/nervebus/internal/testutil"
	"github.com/nats-io/nats.go"
)

func waitHubConnected(t *testing.T, bridgeURL, token string, want float64) {
	t.Helper()
	testutil.WaitUntil(t, 10*time.Second, fmt.Sprintf("hub connected == %.0f", want), func() bool {
		return hubStats(t, bridgeURL, token)["connected"].(float64) == want
	})
}

func waitHubAcked(t *testing.T, bridgeURL, token string, minQueue, minDirect float64) {
	t.Helper()
	testutil.WaitUntil(t, 5*time.Second, fmt.Sprintf("hub acked queue>=%.0f direct>=%.0f", minQueue, minDirect), func() bool {
		hs := hubStats(t, bridgeURL, token)
		return hs["acked_queue"].(float64) >= minQueue && hs["acked_direct"].(float64) >= minDirect
	})
}

// echoRun is one runner on its own hub stack whose child appends a line per execution to out.
type echoRun struct {
	st   *testStack
	cfg  Config
	out  string
	stop func()
}

// startEchoRun starts a stack and a runner whose script is scriptFmt with %q bound to the
// output file; tune adjusts the config before start. It returns once the hub stream is up.
func startEchoRun(t *testing.T, name, scriptFmt string, tune func(*Config)) echoRun {
	t.Helper()
	st := startHubStack(t, uniq("hub-"+name))
	out := filepath.Join(t.TempDir(), name+".txt")
	cfg := testRunnerConfig(t, st.bridgeURL, name, writeScript(t, fmt.Sprintf(scriptFmt, out)))
	if tune != nil {
		tune(&cfg)
	}
	stop := startRunnerBG(t, cfg)
	waitHubConnected(t, st.bridgeURL, cfg.Token, 1)
	return echoRun{st: st, cfg: cfg, out: out, stop: stop}
}

// queueFromFrontend posts a frontend-squad -> platform-team queue message with extra fields.
func (e echoRun) queueFromFrontend(t *testing.T, id, extra string) {
	t.Helper()
	postEvent(t, e.st.bridgeURL, "tok-frontend-agent", fmt.Sprintf(
		`{"id":%q,"team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","delivery":"queue",%s}`, id, extra))
}

// requireOnly fails unless the output file holds exactly the given ids, in order.
func (e echoRun) requireOnly(t *testing.T, want ...string) {
	t.Helper()
	if got := readLines(e.out); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("want executed %v, got %v", want, got)
	}
}

const echoEventID = "echo \"$MSGBUS_EVENT_ID\" >> %q"

func TestRunnerWakeFilter(t *testing.T) {
	t.Parallel()
	run := startEchoRun(t, "wake", `
payload=$(cat)
if echo "$payload" | grep -q "ack_token"; then exit 9; fi
echo "$MSGBUS_EVENT_ID" >> %q
`, func(c *Config) { c.MaxConcurrency = 2 })
	skipID, reqID := uniq("evt_skip_resp"), uniq("evt_wake_req")
	run.queueFromFrontend(t, skipID, `"kind":"response","corr_id":"c1","summary":"receipt"`)
	run.queueFromFrontend(t, reqID, `"kind":"request","summary":"hello"`)
	waitFileLines(t, run.out, 1, 5*time.Second)
	run.requireOnly(t, reqID)
	waitHubAcked(t, run.st.bridgeURL, run.cfg.Token, 2, 0)
	time.Sleep(pastAckWait(stackAckWait))
	run.stop()
	run.requireOnly(t, reqID)
}

func TestRunnerBackpressure(t *testing.T) {
	t.Parallel()
	st := startHubStack(t, uniq("hub-bp"))
	gateFile := filepath.Join(t.TempDir(), "gate")
	outFile := filepath.Join(t.TempDir(), "bp.txt")
	script := writeScript(t, fmt.Sprintf(`
echo "start:$MSGBUS_EVENT_ID" >> %q
while [ ! -f %q ]; do sleep 0.05; done
echo "done:$MSGBUS_EVENT_ID" >> %q
`, outFile, gateFile, outFile))

	cfg := testRunnerConfig(t, st.bridgeURL, "bp", script)
	stop := startRunnerBG(t, cfg)
	waitHubConnected(t, st.bridgeURL, cfg.Token, 1)

	prefix := uniq("evt_bp")
	for i := 1; i <= 3; i++ {
		postEvent(t, st.bridgeURL, "tok-frontend-agent",
			fmt.Sprintf(`{"id":"%s_%d","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","summary":"job %d","delivery":"queue"}`, prefix, i, i))
	}

	waitFileLines(t, outFile, 1, 5*time.Second)
	time.Sleep(300 * time.Millisecond)
	mid, _ := os.ReadFile(outFile)
	if strings.Count(string(mid), "start:") != 1 {
		t.Fatalf("expected 1 in-flight job under MaxConcurrency=1, got:\n%s", string(mid))
	}
	if err := os.WriteFile(gateFile, []byte("go"), 0o600); err != nil {
		t.Fatalf("write gate: %v", err)
	}
	waitFileLines(t, outFile, 6, 5*time.Second)
	stop()
}

func TestRunnerInFlightGuard(t *testing.T) {
	t.Parallel()
	run := startEchoRun(t, "inflight", echoEventID+"\nsleep 1.8", func(c *Config) { c.MaxConcurrency = 2 })
	id := uniq("evt_long_turn")
	run.queueFromFrontend(t, id, `"kind":"request","summary":"long task"`)
	waitFileLines(t, run.out, 1, 3*time.Second)
	// Hub redeliveries while the child runs must be absorbed by the in-flight guard.
	time.Sleep(pastAckWait(stackAckWait) + 500*time.Millisecond)
	run.stop()
	run.requireOnly(t, id)
}

func TestRunnerFailureModes(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		eventID  string
		exitCode int
		wantRuns int
	}{
		{"deterministic_exit_2", "evt_det_fail", 2, 1},
		{"transient_exit_1", "evt_tr_fail", 1, 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := startHubStack(t, uniq("hub-"+tc.name))
			outFile := filepath.Join(t.TempDir(), tc.name+".txt")
			script := writeScript(t, fmt.Sprintf("echo \"$MSGBUS_EVENT_ID\" >> %q\nexit %d", outFile, tc.exitCode))
			cfg := testRunnerConfig(t, st.bridgeURL, tc.name, script)
			stop := startRunnerBG(t, cfg)
			waitHubConnected(t, st.bridgeURL, cfg.Token, 1)

			eventID := uniq(tc.eventID)
			postEvent(t, st.bridgeURL, "tok-frontend-agent",
				fmt.Sprintf(`{"id":%q,"team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","summary":"fail","delivery":"queue"}`, eventID))
			waitFileLines(t, outFile, tc.wantRuns, 10*time.Second)
			waitHubAcked(t, st.bridgeURL, cfg.Token, 1, 0)
			time.Sleep(pastAckWait(stackAckWait))
			stop()

			data, _ := os.ReadFile(outFile)
			if got := strings.Count(string(data), eventID); got != tc.wantRuns {
				t.Fatalf("expected %d runs, got %d", tc.wantRuns, got)
			}
		})
	}
}

func TestRunnerCrossTeamReceipt(t *testing.T) {
	t.Parallel()
	st := startHubStack(t, uniq("hub-xteam"))

	// Team B (platform-team) wakes on cross-team request and replies to Team A (frontend-squad).
	teamBScript := writeScript(t, fmt.Sprintf(`
curl -fsS -X POST %q \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer tok-platform-agent" \
  -d "{\"team\":\"platform-team\",\"to_team\":\"frontend-squad\",\"ws\":\"core_api\",\"from\":\"pi_api\",\"kind\":\"response\",\"delivery\":\"queue\",\"corr_id\":\"$MSGBUS_CORR_ID\",\"summary\":\"done\"}" >/dev/null
`, st.bridgeURL+"/api/events"))
	cfgB := testRunnerConfig(t, st.bridgeURL, "xteam-b", teamBScript)
	stopB := startRunnerBG(t, cfgB)

	// Team A (frontend-squad) opts into response wakeups to receive receipts.
	receiptOut := filepath.Join(t.TempDir(), "receipts.txt")
	teamAScript := writeScript(t, fmt.Sprintf(`echo "$MSGBUS_KIND:$MSGBUS_CORR_ID" >> %q`, receiptOut))
	cfgA := Config{
		BridgeURL: st.bridgeURL, Token: "tok-frontend-agent", Team: "frontend-squad", WS: "web_ui", Agent: "pi_fe",
		Command: []string{teamAScript}, WakeKinds: []string{bus.KindArtifact, bus.KindRequest, bus.KindResponse},
		MaxConcurrency: 1, MaxRetries: 3, DeterministicExitCode: 2, HTTPTimeout: 3 * time.Second, RunTimeout: 10 * time.Second,
		DedupFile: filepath.Join(t.TempDir(), "xteam-a.jsonl"), DedupLimit: 100,
	}
	stopA := startRunnerBG(t, cfgA)
	waitHubConnected(t, st.bridgeURL, "tok-board-operator", 2)

	xreq := uniq("evt_xreq_1")
	corr := uniq("c_xteam")
	postEvent(t, st.bridgeURL, "tok-frontend-agent",
		fmt.Sprintf(`{"id":%q,"team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","corr_id":%q,"summary":"please build","delivery":"queue"}`, xreq, corr))

	lines := waitFileLines(t, receiptOut, 1, 5*time.Second)
	stopA()
	stopB()
	if len(lines) != 1 || lines[0] != "response:"+corr {
		t.Fatalf("expected cross-team receipt response:%s, got %v", corr, lines)
	}
}

func TestRunnerHopLimitGuard(t *testing.T) {
	t.Parallel()
	st := startHubStack(t, uniq("hub-hop"))
	runOut := filepath.Join(t.TempDir(), "ran.txt")
	cfg := testRunnerConfig(t, st.bridgeURL, "hop", writeScript(t, fmt.Sprintf(`echo "$MSGBUS_EVENT_ID" >> %q`, runOut)))
	stop := startRunnerBG(t, cfg)
	waitHubConnected(t, st.bridgeURL, cfg.Token, 1)

	id := uniq("evt_hop_guard")
	corr := uniq("c_hop_guard")
	// Publish straight to NATS to bypass HTTP ingest validation and exercise runner-side guard.
	raw := fmt.Sprintf(`{"id":%q,"corr_id":%q,"team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","hop":8,"summary":"loop guard","delivery":"queue"}`, id, corr)
	nc, err := nats.Connect(st.natsURL)
	if err != nil {
		t.Fatalf("connect nats: %v", err)
	}
	defer nc.Close()
	if err := nc.Publish("agents.inbox.platform-team.request", []byte(raw)); err != nil {
		t.Fatalf("direct publish: %v", err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	var body string
	deadline := time.Now().Add(10 * time.Second)
	for {
		body = testutil.ReadSSEPath(t, st.bridgeURL, "/api/stream?since_seq=0", "tok-board-operator", 500*time.Millisecond)
		if strings.Contains(body, `"reason":"hop_limit_exceeded"`) && strings.Contains(body, fmt.Sprintf(`"corr_id":%q`, corr)) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected hop_limit_exceeded audit event with corr_id=%s, got:\n%s", corr, body)
		}
	}
	waitHubAcked(t, st.bridgeURL, cfg.Token, 1, 0)
	stop()
	if _, err := os.Stat(runOut); !os.IsNotExist(err) {
		t.Fatalf("hop-limited message must not invoke the child script")
	}
}

func TestRunnerAutoReply(t *testing.T) {
	t.Parallel()
	st := startHubStack(t, uniq("hub-autoreply"))
	envOut := filepath.Join(t.TempDir(), "env.txt")
	script := writeScript(t, fmt.Sprintf(`
cat > /dev/null
printf 'URL=%%s\nTOKEN_SET=%%s\nTEAM=%%s\nWS=%%s\nFROM_TEAM=%%s\nFROM_WS=%%s\nART=%%s\nSUM=%%s\n' \
  "$MSGBUS_URL" "$([ -n "${MSGBUS_TOKEN:-}" ] && echo yes || echo no)" \
  "$MSGBUS_TEAM" "$MSGBUS_WS" "$MSGBUS_FROM_TEAM" "$MSGBUS_FROM_WS" \
  "$MSGBUS_ARTIFACT_TYPE" "$MSGBUS_SUMMARY" > %q
printf 'auto reply ok\n' > "$MSGBUS_REPLY_FILE"
`, envOut))

	cfg := Config{
		BridgeURL: st.bridgeURL, Token: "tok-platform-agent", Command: []string{script},
		WakeKinds: []string{bus.KindArtifact, bus.KindRequest}, MaxConcurrency: 1, MaxRetries: 3,
		DeterministicExitCode: 2, HTTPTimeout: 3 * time.Second, RunTimeout: 10 * time.Second,
		ReportState: true, DedupFile: filepath.Join(t.TempDir(), "autoreply.jsonl"), DedupLimit: 100,
	}
	if _, err := ResolveIdentity(context.Background(), client.New(st.bridgeURL, cfg.Token, 3*time.Second), &cfg); err != nil {
		t.Fatalf("ResolveIdentity failed: %v", err)
	}
	stop := startRunnerBG(t, cfg)
	waitHubConnected(t, st.bridgeURL, cfg.Token, 1)

	draftID := uniq("evt_dx_1")
	dxTrace := uniq("trc_dx")
	dxCorr := uniq("corr_dx")
	postEvent(t, st.bridgeURL, "tok-frontend-agent",
		fmt.Sprintf(`{"id":%q,"trace_id":%q,"corr_id":%q,"team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"openapi_spec","state":"pending_review","summary":"please check","delivery":"queue"}`, draftID, dxTrace, dxCorr))
	approveDraft(t, st.bridgeURL, draftID)

	gotEnv := strings.Join(waitFileLines(t, envOut, 8, 5*time.Second), "\n")
	for _, want := range []string{"URL=" + st.bridgeURL, "TOKEN_SET=yes", "TEAM=platform-team", "WS=core_api", "FROM_TEAM=frontend-squad", "FROM_WS=web_ui", "ART=openapi_spec", "SUM=please check"} {
		if !strings.Contains(gotEnv, want) {
			t.Fatalf("missing %q in child env:\n%s", want, gotEnv)
		}
	}
	waitForReplyOnStream(t, st.bridgeURL, "tok-frontend-agent", dxCorr, dxTrace, "auto reply ok", 5*time.Second)
	stop()
}

func TestAutoReplyErrorEvent(t *testing.T) {
	t.Parallel()
	st := startHubStack(t, uniq("hub-bigrep"))
	script := writeScript(t, "cat > /dev/null\nhead -c 70000 /dev/zero | tr '\\0' 'x' > \"$MSGBUS_REPLY_FILE\"\n")
	cfg := testRunnerConfig(t, st.bridgeURL, "bigrep", script)
	stop := startRunnerBG(t, cfg)
	defer stop()
	waitHubConnected(t, st.bridgeURL, cfg.Token, 1)

	id := uniq("evt_bigrep")
	trc := uniq("trc_bigrep")
	corr := uniq("corr_bigrep")
	postEvent(t, st.bridgeURL, "tok-board-operator",
		fmt.Sprintf(`{"id":%q,"trace_id":%q,"corr_id":%q,"team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","summary":"big reply","delivery":"queue"}`, id, trc, corr))

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	found := false
	_ = client.New(st.bridgeURL, "tok-board-operator", 3*time.Second).StreamSSE(ctx, 0, func(_ uint64, raw json.RawMessage) (bool, error) {
		s := string(raw)
		if strings.Contains(s, `"reason":"auto_reply_failed"`) && strings.Contains(s, id) {
			found = true
			return true, nil
		}
		return false, nil
	})
	if !found {
		t.Fatalf("expected auto_reply_failed error event for %s on stream", id)
	}
}

func TestRunnerHubDelivery(t *testing.T) {
	t.Parallel()
	run := startEchoRun(t, "dual", `echo "$MSGBUS_KIND:$MSGBUS_CORR_ID" >> %q`, func(c *Config) { c.WakeKinds = ExpandWakeKinds("all") })
	corr1, corr2 := uniq("c_dual_1"), uniq("c_dual_2")
	run.queueFromFrontend(t, uniq("evt_dual_resp"), fmt.Sprintf(`"kind":"response","corr_id":%q,"summary":"team receipt"`, corr1))
	postEvent(t, run.st.bridgeURL, "tok-board-operator",
		fmt.Sprintf(`{"id":%q,"team":"platform-team","to_team":"platform-team","to_ws":"core_api","delivery":"direct","ws":"core_api","from":"human_ops","to":"pi_api","kind":"response","corr_id":%q,"summary":"unblocked"}`, uniq("evt_dual_l1"), corr2))
	joined := strings.Join(waitFileLines(t, run.out, 2, 5*time.Second), "\n")
	run.stop()
	if !strings.Contains(joined, "response:"+corr1) || !strings.Contains(joined, "response:"+corr2) {
		t.Fatalf("expected both queue receipt and direct reply on hub stream, got:\n%s", joined)
	}
}

// TestRunnerSkipExpired: with -skip-expired an expired message is acked without running;
// without it (the default) the expired message still runs.
func TestRunnerSkipExpired(t *testing.T) {
	t.Parallel()
	for _, skip := range []bool{true, false} {
		t.Run(fmt.Sprintf("skip=%v", skip), func(t *testing.T) {
			run := startEchoRun(t, fmt.Sprintf("exp-%v", skip), echoEventID, func(c *Config) { c.SkipExpired = skip })
			oldID, freshID := uniq("evt_exp_old"), uniq("evt_exp_fresh")
			run.queueFromFrontend(t, oldID, `"kind":"request","expires_at":"2020-01-01T00:00:00Z","summary":"expired"`)
			run.queueFromFrontend(t, freshID, `"kind":"request","expires_at":"2030-01-01T00:00:00Z","summary":"fresh"`)
			want := []string{oldID, freshID}
			if skip {
				want = want[1:]
			}
			waitFileLines(t, run.out, len(want), 5*time.Second)
			waitHubAcked(t, run.st.bridgeURL, run.cfg.Token, 2, 0)
			run.stop()
			run.requireOnly(t, want...)
		})
	}
}

func TestExpiryDuringRateWait(t *testing.T) {
	t.Parallel()
	run := startEchoRun(t, "expw", echoEventID, func(c *Config) {
		c.SkipExpired = true
		c.MaxConcurrency = 2
		c.MaxRunsPerMinute = 20 // one run per 3s
	})
	// expires_at keeps sub-second precision (RFC3339Nano). The first run starts at once,
	// 1.5s inside the deadline; the second can only start 3s after the first, so it expires
	// during the rate wait with 1.5s to spare. The rate wait is a monotonic timer while
	// expires_at is wall-clock time; a host wall clock stepping back by under a second (0.7s
	// was measured on the dev host) must not let the second run slip inside the deadline.
	exp := time.Now().UTC().Add(1500 * time.Millisecond).Format(time.RFC3339Nano)
	for _, id := range []string{uniq("evt_expw_1"), uniq("evt_expw_2")} {
		run.queueFromFrontend(t, id, fmt.Sprintf(`"kind":"request","expires_at":%q,"summary":"expiring"`, exp))
	}
	waitFileLines(t, run.out, 1, 5*time.Second)
	waitHubAcked(t, run.st.bridgeURL, run.cfg.Token, 2, 0) // the expired one is acked without running
	run.stop()
	if lines := readLines(run.out); len(lines) != 1 {
		t.Fatalf("exactly one message may run; the one that expired in the rate wait must be skipped, got %v", lines)
	}
}

func TestRunnerResolveIdentity(t *testing.T) {
	t.Parallel()
	st := startHubStack(t, uniq("hub-ident"))
	cli := client.New(st.bridgeURL, "tok-platform-agent", 3*time.Second)

	cfg := Config{BridgeURL: st.bridgeURL, Token: "tok-platform-agent", Command: []string{"true"}}
	info, err := ResolveIdentity(context.Background(), cli, &cfg)
	if err != nil {
		t.Fatalf("ResolveIdentity(agent) failed: %v", err)
	}
	if cfg.Team != "platform-team" || cfg.WS != "core_api" || cfg.Agent != "pi_api" {
		t.Fatalf("unexpected resolved hub cfg: team=%q ws=%q agent=%q info=%+v", cfg.Team, cfg.WS, cfg.Agent, info)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("resolved hub cfg invalid: %v", err)
	}

	// Mismatched explicit identity must be rejected.
	badCfg := Config{BridgeURL: st.bridgeURL, Token: "tok-platform-agent", Agent: "other", Command: []string{"true"}}
	if _, err := ResolveIdentity(context.Background(), cli, &badCfg); err == nil {
		t.Fatal("expected mismatching agent identity to fail")
	}

	// Operator token cannot join hub v2 runner.
	opCli := client.New(st.bridgeURL, "tok-board-operator", 3*time.Second)
	opCfg := Config{BridgeURL: st.bridgeURL, Token: "tok-board-operator", Command: []string{"true"}}
	if _, err := ResolveIdentity(context.Background(), opCli, &opCfg); err == nil {
		t.Fatal("expected operator token to be rejected for hub v2 runner")
	}
}

func TestRunnerPresenceLifecycle(t *testing.T) {
	t.Parallel()
	st := startHubStack(t, uniq("hub-pres"))
	cfg := testRunnerConfig(t, st.bridgeURL, "pres", writeScript(t, "cat >/dev/null"))
	stop := startRunnerBG(t, cfg)
	waitHubConnected(t, st.bridgeURL, cfg.Token, 1)

	waitPresenceMatch(t, st.bridgeURL, "tok-board-operator", `"pi_api"`, `"idle"`, 3*time.Second)
	stop()

	testutil.WaitUntil(t, 5*time.Second, "pi_api removed from /api/presence after hub leave", func() bool {
		req, _ := http.NewRequest(http.MethodGet, st.bridgeURL+"/api/presence", nil)
		req.Header.Set("Authorization", "Bearer tok-board-operator")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return false
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK && !strings.Contains(string(raw), `"pi_api"`)
	})
}

func startCustomAuthHubStack(t *testing.T, authJSON string) *testStack {
	t.Helper()
	dir := t.TempDir()
	authPath := filepath.Join(dir, "auth.json")
	if err := os.WriteFile(authPath, []byte(authJSON), 0o600); err != nil {
		t.Fatalf("write auth.json: %v", err)
	}
	return startStackWithAuth(t, authPath,
		"-hub-ledger", filepath.Join(dir, "ledger.log"),
		"-hub-checkpoint", filepath.Join(dir, "checkpoint.json"),
		"-hub-durable", uniq("hub-shared"),
		"-hub-ackwait", stackAckWait.String(),
		"-hub-gonetimeout", "500ms",
	)
}

func TestSharedTeamQueueOnce(t *testing.T) {
	t.Parallel()
	auth := `[
		{"token":"tok-a1","name":"a1","team":"mixed-team","allowed_workspaces":["ws1"],"role":"agent"},
		{"token":"tok-a2","name":"a2","team":"mixed-team","allowed_workspaces":["ws1"],"role":"agent"},
		{"token":"tok-op","name":"human_ops","team":"other-team","allowed_workspaces":["*"],"role":"operator"}
	]`
	st := startCustomAuthHubStack(t, auth)
	outFile := filepath.Join(t.TempDir(), "runs.txt")
	script := writeScript(t, fmt.Sprintf("echo \"$MSGBUS_EVENT_ID\" >> %q\n", outFile))
	for _, tc := range []struct{ tok, agent string }{{"tok-a1", "a1"}, {"tok-a2", "a2"}} {
		cfg := Config{
			BridgeURL: st.bridgeURL, Token: tc.tok, Team: "mixed-team", WS: "ws1", Agent: tc.agent,
			Command: []string{script}, WakeKinds: []string{bus.KindRequest}, MaxConcurrency: 2, MaxRetries: 3,
			DeterministicExitCode: 2, HTTPTimeout: 3 * time.Second, RunTimeout: 10 * time.Second,
			DedupFile: filepath.Join(t.TempDir(), tc.agent+".jsonl"), DedupLimit: 100,
		}
		startRunnerBG(t, cfg)
	}
	waitHubConnected(t, st.bridgeURL, "tok-op", 2)

	const n = 10
	for i := 0; i < n; i++ {
		postEvent(t, st.bridgeURL, "tok-op",
			fmt.Sprintf(`{"id":"evt_once_%d","team":"other-team","to_team":"mixed-team","ws":"ws_o","from":"human_ops","kind":"request","summary":"x","delivery":"queue"}`, i))
	}
	waitFileLines(t, outFile, n, 10*time.Second)
	waitHubAcked(t, st.bridgeURL, "tok-op", n, 0)
	time.Sleep(pastAckWait(stackAckWait))
	counts := map[string]int{}
	for _, id := range readLines(outFile) {
		counts[id]++
	}
	if len(counts) != n {
		t.Fatalf("delivered %d distinct messages, want %d: %v", len(counts), n, counts)
	}
	for id, c := range counts {
		if c != 1 {
			t.Fatalf("%s delivered %d times, want 1: %v", id, c, counts)
		}
	}
}

func readLines(path string) []string {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	return strings.Fields(string(b))
}

func TestBroadcastReachesRunnerOnce(t *testing.T) {
	t.Parallel()
	run := startEchoRun(t, "bcast", echoEventID+"\n", nil)
	defer run.stop()
	own, other := uniq("evt_bc_own"), uniq("evt_bc_other")
	postEvent(t, run.st.bridgeURL, "tok-platform-agent", fmt.Sprintf(
		`{"id":%q,"team":"platform-team","ws":"core_api","from":"pi_api","to_team":"platform-team","kind":"request","summary":"own","delivery":"broadcast"}`, own))
	postEvent(t, run.st.bridgeURL, "tok-board-operator", fmt.Sprintf(
		`{"id":%q,"team":"frontend-squad","ws":"web_ui","from":"human_ops","to_team":"platform-team","kind":"request","summary":"other","delivery":"broadcast"}`, other))
	waitFileLines(t, run.out, 1, 5*time.Second)
	time.Sleep(pastAckWait(stackAckWait))
	run.requireOnly(t, other)
}
