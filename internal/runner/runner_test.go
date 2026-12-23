package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
	"github.com/gucliti/nervebus/internal/testutil"
)

func TestConfigValidation(t *testing.T) {
	base := Config{
		Team:     "platform-team",
		Consumer: "runner-host1",
		Command:  []string{"true"},
	}
	if err := base.Validate(); err != nil {
		t.Fatalf("expected valid config, got: %v", err)
	}
	for _, bad := range []string{"", "default"} {
		c := base
		c.Consumer = bad
		if err := c.Validate(); err == nil {
			t.Fatalf("expected error for consumer=%q", bad)
		}
	}
	badTimeout := base
	badTimeout.PollWait = 25 * time.Second
	badTimeout.HTTPTimeout = 20 * time.Second
	if err := badTimeout.Validate(); err == nil {
		t.Fatalf("expected error when HTTPTimeout <= PollWait")
	}
	agentCfg := Config{WS: "web_ui", Agent: "pi_frontend", Command: []string{"true"}}
	if err := agentCfg.Validate(); err != nil {
		t.Fatalf("expected valid agent config, got: %v", err)
	}

	base.ArtifactTypes = []string{"openapi_spec"}
	if !base.MatchesFilter(&bus.Envelope{Kind: bus.KindArtifact, ArtifactType: "openapi_spec"}) {
		t.Fatalf("expected matching artifact_type to pass filter")
	}
	if base.MatchesFilter(&bus.Envelope{Kind: bus.KindArtifact, ArtifactType: "other"}) {
		t.Fatalf("expected non-matching artifact_type rejected")
	}
	if !base.MatchesFilter(&bus.Envelope{Kind: bus.KindRequest}) || base.MatchesFilter(&bus.Envelope{Kind: bus.KindResponse}) {
		t.Fatalf("unexpected kind filter behavior")
	}
}

func TestDedupPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dedup.jsonl")
	store, err := OpenDedupStore(path, 3)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	for _, id := range []string{"evt_1", "evt_2", "evt_3", "evt_4"} {
		if err := store.MarkDone(id); err != nil {
			t.Fatalf("mark %s: %v", id, err)
		}
	}
	if store.Has("evt_1") || !store.Has("evt_4") {
		t.Fatalf("expected evt_1 evicted and evt_4 retained")
	}

	reloaded, err := OpenDedupStore(path, 3)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if reloaded.Has("evt_1") || !reloaded.Has("evt_2") || !reloaded.Has("evt_3") || !reloaded.Has("evt_4") {
		t.Fatalf("unexpected reloaded state")
	}
}

type testStack struct {
	bridgeURL string
	natsURL   string
}

var (
	bridgeBinOnce sync.Once
	bridgeBinPath string
	bridgeBinErr  error
)

func buildBridgeBinary(t *testing.T) string {
	t.Helper()
	bridgeBinOnce.Do(func() {
		dir, err := os.MkdirTemp("", "msgbus-runner-test-bridge-*")
		if err != nil {
			bridgeBinErr = err
			return
		}
		bridgeBinPath = filepath.Join(dir, "bus-bridge")
		cmd := exec.Command("go", "build", "-o", bridgeBinPath, "../../cmd/bridge")
		out, err := cmd.CombinedOutput()
		if err != nil {
			bridgeBinErr = fmt.Errorf("build bridge: %v: %s", err, out)
		}
	})
	if bridgeBinErr != nil {
		t.Fatalf("%v", bridgeBinErr)
	}
	return bridgeBinPath
}

func allocLocalPorts(t *testing.T, count int) []int {
	t.Helper()
	listeners := make([]net.Listener, 0, count)
	ports := make([]int, 0, count)
	for range count {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		listeners = append(listeners, ln)
		ports = append(ports, ln.Addr().(*net.TCPAddr).Port)
	}
	for _, ln := range listeners {
		_ = ln.Close()
	}
	return ports
}

// pastAckWait returns a wait comfortably longer than the stack's inbox ackWait
// (1.5x), used by tests that must prove a message was acked and not redelivered.
func pastAckWait(ackWait time.Duration) time.Duration {
	return ackWait + ackWait/2
}



// waitInboxEmpty polls the consumer until it has no remaining messages (the runner
// acked everything), failing if that does not happen within timeout.
func waitInboxEmpty(t *testing.T, bridgeURL, team, consumer, token string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if left := pullOnce(t, bridgeURL, team, consumer, token); len(left.Messages) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("inbox %s/%s not empty after %s", team, consumer, timeout)
		}
	}
}

// assertNoRedelivery polls the inbox until ackWait*1.5 has elapsed, failing if the
// message is still (or again) present. Replaces a fixed time.Sleep so a redelivery is
// detected immediately instead of only after the full sleep.
func assertNoRedelivery(t *testing.T, bridgeURL, team, consumer, token string, ackWait time.Duration) {
	t.Helper()
	deadline := time.Now().Add(pastAckWait(ackWait))
	for {
		if left := pullOnce(t, bridgeURL, team, consumer, token); len(left.Messages) != 0 {
			t.Fatalf("expected message acked with no redelivery, got %d remaining", len(left.Messages))
		}
		if time.Now().After(deadline) {
			return
		}
	}
}

func startStack(t *testing.T, ackWait time.Duration, extraBridgeArgs ...string) *testStack {
	t.Helper()
	natsBin := testutil.FindNATSServer(t)
	bridgeBin := buildBridgeBinary(t)
	ports := allocLocalPorts(t, 2)

	natsCmd := exec.Command(natsBin, "-a", "127.0.0.1", "-p", fmt.Sprintf("%d", ports[0]), "-js", "-sd", t.TempDir())
	if err := natsCmd.Start(); err != nil {
		t.Fatalf("start nats: %v", err)
	}
	t.Cleanup(func() { _ = natsCmd.Process.Kill(); _ = natsCmd.Wait() })

	natsURL := fmt.Sprintf("nats://127.0.0.1:%d", ports[0])
	bridgeAddr := fmt.Sprintf("127.0.0.1:%d", ports[1])
	args := []string{
		"-addr", bridgeAddr, "-nats", natsURL,
		"-auth-file", filepath.Join("..", "..", "auth.example.json"),
		"-inbox-ack-wait", ackWait.String(),
	}
	args = append(args, extraBridgeArgs...)
	bridgeCmd := exec.Command(bridgeBin, args...)
	if err := bridgeCmd.Start(); err != nil {
		t.Fatalf("start bridge: %v", err)
	}
	t.Cleanup(func() { _ = bridgeCmd.Process.Kill(); _ = bridgeCmd.Wait() })

	bridgeURL := "http://" + bridgeAddr
	waitHealthy(t, bridgeURL)
	return &testStack{bridgeURL: bridgeURL, natsURL: natsURL}
}

func waitHealthy(t *testing.T, bridgeURL string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(bridgeURL + "/healthz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("bridge %s did not become healthy", bridgeURL)
}

func postEvent(t *testing.T, bridgeURL, token, body string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, bridgeURL+"/api/events", strings.NewReader(body))
	if err != nil {
		t.Fatalf("new req: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post event: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("post event status = %d, want 202", resp.StatusCode)
	}
}

func pullOnce(t *testing.T, bridgeURL, team, consumer, token string) client.InboxResponse {
	t.Helper()
	cli := client.New(bridgeURL, token, 3*time.Second)
	res, err := cli.PullInbox(context.Background(), client.InboxQuery{
		Team: team, Consumer: consumer, Max: 10, Wait: 200 * time.Millisecond, AutoAck: false,
	})
	if err != nil {
		t.Fatalf("pullOnce: %v", err)
	}
	return res
}

func writeScript(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "agent.sh")
	if err := os.WriteFile(p, []byte("#!/usr/bin/env bash\nset -euo pipefail\n"+body+"\n"), 0o700); err != nil {
		t.Fatalf("write script: %v", err)
	}
	return p
}

func waitFileLines(t *testing.T, path string, want int, timeout time.Duration) []string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(path)
		if err == nil {
			if raw := strings.TrimSpace(string(data)); raw != "" {
				if lines := strings.Split(raw, "\n"); len(lines) >= want {
					return lines
				}
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	data, _ := os.ReadFile(path)
	t.Fatalf("timed out waiting for %d lines in %s; got %q", want, path, string(data))
	return nil
}

func testRunnerConfig(t *testing.T, bridgeURL, consumer, script string) Config {
	t.Helper()
	return Config{
		BridgeURL:             bridgeURL,
		Token:                 "tok-platform-agent",
		Team:                  "platform-team",
		Consumer:              consumer,
		Command:               []string{script},
		WakeKinds:             []string{bus.KindArtifact, bus.KindRequest},
		MaxConcurrency:        1,
		MaxRetries:            3,
		DeterministicExitCode: 2,
		PollWait:              400 * time.Millisecond,
		HTTPTimeout:           3 * time.Second,
		RunTimeout:            10 * time.Second,
		HeartbeatInterval:     300 * time.Millisecond,
		DedupFile:             filepath.Join(t.TempDir(), consumer+".jsonl"),
	}
}

func startRunnerBG(t *testing.T, cfg Config) func() {
	t.Helper()
	dedup, err := OpenDedupStore(cfg.DedupFile, cfg.DedupLimit)
	if err != nil {
		t.Fatalf("open dedup: %v", err)
	}
	var logBuf bytes.Buffer
	r, err := New(cfg, dedup, &logBuf)
	if err != nil {
		t.Fatalf("new runner: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = r.Run(ctx)
	}()
	stop := func() {
		cancel()
		<-done
	}
	t.Cleanup(stop)
	return stop
}

func TestRunnerWakeFilter(t *testing.T) {
	t.Parallel()
	st := startStack(t, 800*time.Millisecond)
	outFile := filepath.Join(t.TempDir(), "seen.txt")
	script := writeScript(t, fmt.Sprintf(`
payload=$(cat)
if echo "$payload" | grep -q "ack_token"; then exit 9; fi
echo "$MSGBUS_EVENT_ID" >> %q
`, outFile))

	cfg := testRunnerConfig(t, st.bridgeURL, "runner-wake", script)
	cfg.MaxConcurrency = 2
	stop := startRunnerBG(t, cfg)

	postEvent(t, st.bridgeURL, "tok-frontend-agent",
		`{"id":"evt_skip_resp","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"response","corr_id":"c1","summary":"receipt"}`)
	postEvent(t, st.bridgeURL, "tok-frontend-agent",
		`{"id":"evt_wake_req","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","summary":"hello"}`)

	lines := waitFileLines(t, outFile, 1, 5*time.Second)
	if len(lines) != 1 || lines[0] != "evt_wake_req" {
		t.Fatalf("unexpected executed events: %v", lines)
	}
	// Wait for the runner to ack everything it pulled before stopping it (stop cancels
	// the run context, which intentionally leaves an in-flight message unacked).
	waitInboxEmpty(t, st.bridgeURL, "platform-team", "runner-wake", "tok-platform-agent", 5*time.Second)
	stop()
	// Poll past ackWait to prove the skipped response was acked and never redelivered.
	assertNoRedelivery(t, st.bridgeURL, "platform-team", "runner-wake", "tok-platform-agent", 800*time.Millisecond)
}

func TestRunnerSkipExpired(t *testing.T) {
	t.Parallel()
	st := startStack(t, 800*time.Millisecond)
	outFile := filepath.Join(t.TempDir(), "ran.txt")
	cfg := testRunnerConfig(t, st.bridgeURL, "runner-exp", writeScript(t, fmt.Sprintf(`echo "$MSGBUS_EVENT_ID" >> %q`, outFile)))
	cfg.SkipExpired = true
	stop := startRunnerBG(t, cfg)

	// Expired request: must be acked and skipped (child never runs).
	postEvent(t, st.bridgeURL, "tok-frontend-agent",
		`{"id":"evt_exp_old","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","expires_at":"2020-01-01T00:00:00Z","summary":"expired"}`)
	// Fresh request: must execute.
	postEvent(t, st.bridgeURL, "tok-frontend-agent",
		`{"id":"evt_exp_fresh","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","expires_at":"2030-01-01T00:00:00Z","summary":"fresh"}`)

	lines := waitFileLines(t, outFile, 1, 5*time.Second)
	if len(lines) != 1 || lines[0] != "evt_exp_fresh" {
		t.Fatalf("expected only evt_exp_fresh to run, got %v", lines)
	}
	waitInboxEmpty(t, st.bridgeURL, "platform-team", "runner-exp", "tok-platform-agent", 5*time.Second)
	stop()
	// Poll past ackWait to prove the expired message was acked and not redelivered.
	assertNoRedelivery(t, st.bridgeURL, "platform-team", "runner-exp", "tok-platform-agent", 800*time.Millisecond)
}

func TestRunnerSkipExpiredDefault(t *testing.T) {
	t.Parallel()
	st := startStack(t, 800*time.Millisecond)
	outFile := filepath.Join(t.TempDir(), "ran.txt")
	cfg := testRunnerConfig(t, st.bridgeURL, "runner-exp2", writeScript(t, fmt.Sprintf(`echo "$MSGBUS_EVENT_ID" >> %q`, outFile)))
	// SkipExpired left false (default): an expired envelope still executes.
	stop := startRunnerBG(t, cfg)

	postEvent(t, st.bridgeURL, "tok-frontend-agent",
		`{"id":"evt_exp_default","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","expires_at":"2020-01-01T00:00:00Z","summary":"expired but not skipped"}`)

	lines := waitFileLines(t, outFile, 1, 5*time.Second)
	if len(lines) != 1 || lines[0] != "evt_exp_default" {
		t.Fatalf("expected expired envelope to run when -skip-expired is off, got %v", lines)
	}
	stop()
}

func TestRunnerBackpressure(t *testing.T) {
	t.Parallel()
	st := startStack(t, 1000*time.Millisecond)
	gateFile := filepath.Join(t.TempDir(), "gate")
	outFile := filepath.Join(t.TempDir(), "bp.txt")
	script := writeScript(t, fmt.Sprintf(`
echo "start:$MSGBUS_EVENT_ID" >> %q
while [ ! -f %q ]; do sleep 0.05; done
echo "done:$MSGBUS_EVENT_ID" >> %q
`, outFile, gateFile, outFile))

	stop := startRunnerBG(t, testRunnerConfig(t, st.bridgeURL, "runner-bp", script))
	for i := 1; i <= 3; i++ {
		postEvent(t, st.bridgeURL, "tok-frontend-agent",
			fmt.Sprintf(`{"id":"evt_bp_%d","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","summary":"job %d"}`, i, i))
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

func TestRunnerWPIHeartbeat(t *testing.T) {
	t.Parallel()
	st := startStack(t, 600*time.Millisecond)
	outFile := filepath.Join(t.TempDir(), "wpi.txt")
	script := writeScript(t, fmt.Sprintf("echo \"$MSGBUS_EVENT_ID\" >> %q\nsleep 2.0", outFile))

	cfg := testRunnerConfig(t, st.bridgeURL, "runner-wpi", script)
	cfg.MaxConcurrency = 2
	stop := startRunnerBG(t, cfg)

	postEvent(t, st.bridgeURL, "tok-frontend-agent",
		`{"id":"evt_long_turn","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","summary":"long task"}`)
	waitFileLines(t, outFile, 1, 3*time.Second)
	// Wait well past ackWait (600ms) while heartbeats hold the message.
	time.Sleep(pastAckWait(600 * time.Millisecond) + 500*time.Millisecond)
	stop()

	raw, _ := os.ReadFile(outFile)
	if got := strings.Count(string(raw), "evt_long_turn"); got != 1 {
		t.Fatalf("expected +WPI to prevent redelivery (1 execution), got %d", got)
	}
}

func TestRunnerCrashDedup(t *testing.T) {
	t.Parallel()
	st := startStack(t, 600*time.Millisecond)
	crashOut := filepath.Join(t.TempDir(), "crash.txt")
	crashScript := writeScript(t, fmt.Sprintf("echo started >> %q\nsleep 5", crashOut))
	stopCrash := startRunnerBG(t, testRunnerConfig(t, st.bridgeURL, "runner-crash", crashScript))

	postEvent(t, st.bridgeURL, "tok-frontend-agent",
		`{"id":"evt_crash_rec","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","summary":"crash recovery"}`)
	waitFileLines(t, crashOut, 1, 3*time.Second)
	stopCrash()

	time.Sleep(pastAckWait(600 * time.Millisecond))
	res := pullOnce(t, st.bridgeURL, "platform-team", "runner-crash", "tok-platform-agent")
	if len(res.Messages) != 1 || res.Messages[0].NumDelivered != 2 {
		t.Fatalf("expected num_delivered=2 after crash, got %+v", res.Messages)
	}

	// Simulate restart with persisted dedup entry: message must be acked without running child.
	dedupPath := filepath.Join(t.TempDir(), "restart-dedup.jsonl")
	preStore, err := OpenDedupStore(dedupPath, 100)
	if err != nil {
		t.Fatalf("open preStore: %v", err)
	}
	if err := preStore.MarkDone("evt_crash_rec"); err != nil {
		t.Fatalf("mark preStore: %v", err)
	}
	neverFile := filepath.Join(t.TempDir(), "never.txt")
	cfg := testRunnerConfig(t, st.bridgeURL, "runner-crash", writeScript(t, fmt.Sprintf("echo ran >> %q", neverFile)))
	cfg.DedupFile = dedupPath
	stopDedup := startRunnerBG(t, cfg)
	time.Sleep(pastAckWait(600 * time.Millisecond))
	stopDedup()

	if _, err := os.Stat(neverFile); !os.IsNotExist(err) {
		t.Fatalf("expected deduped event not to invoke child script")
	}
	if left := pullOnce(t, st.bridgeURL, "platform-team", "runner-crash", "tok-platform-agent"); len(left.Messages) != 0 {
		t.Fatalf("expected dedup hit to ack message, got %d remaining", len(left.Messages))
	}
}

func TestRunnerFailureModes(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		consumer string
		eventID  string
		exitCode int
		wantRuns int
	}{
		{"deterministic_exit_2", "runner-det", "evt_det_fail", 2, 1},
		{"transient_exit_1", "runner-tr", "evt_tr_fail", 1, 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := startStack(t, 1000*time.Millisecond)
			outFile := filepath.Join(t.TempDir(), tc.consumer+".txt")
			script := writeScript(t, fmt.Sprintf("echo \"$MSGBUS_EVENT_ID\" >> %q\nexit %d", outFile, tc.exitCode))
			stop := startRunnerBG(t, testRunnerConfig(t, st.bridgeURL, tc.consumer, script))

			postEvent(t, st.bridgeURL, "tok-frontend-agent",
				fmt.Sprintf(`{"id":%q,"team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","summary":"fail"}`, tc.eventID))
			waitFileLines(t, outFile, tc.wantRuns, 6*time.Second)
			time.Sleep(400 * time.Millisecond)
			stop()

			data, _ := os.ReadFile(outFile)
			if got := strings.Count(string(data), tc.eventID); got != tc.wantRuns {
				t.Fatalf("expected %d runs, got %d", tc.wantRuns, got)
			}
			if left := pullOnce(t, st.bridgeURL, "platform-team", tc.consumer, "tok-platform-agent"); len(left.Messages) != 0 {
				t.Fatalf("expected 0 left after ack, got %d", len(left.Messages))
			}
		})
	}
}

func TestRunnerCrossTeamReceipt(t *testing.T) {
	t.Parallel()
	st := startStack(t, 1000*time.Millisecond)

	// Team B runner wakes on cross-team request and sends a cross-team response back to frontend-squad
	// without knowing Team A's internal workspace or agent names (Option A black-box decoupling).
	teamBScript := writeScript(t, fmt.Sprintf(`
curl -fsS -X POST %q \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer tok-platform-agent" \
  -d "{\"team\":\"platform-team\",\"to_team\":\"frontend-squad\",\"ws\":\"core_api\",\"from\":\"pi_api\",\"kind\":\"response\",\"corr_id\":\"$MSGBUS_CORR_ID\",\"summary\":\"done\"}" >/dev/null
`, st.bridgeURL+"/api/events"))
	stopB := startRunnerBG(t, testRunnerConfig(t, st.bridgeURL, "runner-team-b", teamBScript))

	// Team A runner opts into response wakeups to dispatch receipts inside Team A by corr_id.
	receiptOut := filepath.Join(t.TempDir(), "receipts.txt")
	teamAScript := writeScript(t, fmt.Sprintf(`echo "$MSGBUS_KIND:$MSGBUS_CORR_ID" >> %q`, receiptOut))
	cfgA := testRunnerConfig(t, st.bridgeURL, "runner-team-a", teamAScript)
	cfgA.Token = "tok-frontend-agent"
	cfgA.Team = "frontend-squad"
	cfgA.WakeKinds = []string{bus.KindArtifact, bus.KindRequest, bus.KindResponse}
	stopA := startRunnerBG(t, cfgA)

	postEvent(t, st.bridgeURL, "tok-frontend-agent",
		`{"id":"evt_xreq_1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","corr_id":"c_xteam_99","summary":"please build"}`)

	lines := waitFileLines(t, receiptOut, 1, 5*time.Second)
	stopA()
	stopB()
	if len(lines) != 1 || lines[0] != "response:c_xteam_99" {
		t.Fatalf("expected cross-team receipt response:c_xteam_99, got %v", lines)
	}
}

func TestSanitizeConsumerToken(t *testing.T) {
	cases := map[string]string{
		"dev-box.local":         "runner-dev-box-local",
		"  ":                    "runner-local",
		"___":                   "runner-local",
		strings.Repeat("a", 80): "runner-" + strings.Repeat("a", 64-len("runner-")),
	}
	for in, want := range cases {
		if got := sanitizeConsumerToken(in); got != want {
			t.Fatalf("sanitizeConsumerToken(%q) = %q, want %q", in, got, want)
		}
		if !bus.IsValidToken(sanitizeConsumerToken(in)) {
			t.Fatalf("sanitized token %q is not valid", sanitizeConsumerToken(in))
		}
	}
}

func TestRunnerResolveIdentity(t *testing.T) {
	t.Parallel()
	st := startStack(t, 1000*time.Millisecond)
	cli := client.New(st.bridgeURL, "tok-platform-agent", 3*time.Second)

	// Zero-config team runner: only bridge + token + command.
	cfg := Config{BridgeURL: st.bridgeURL, Token: "tok-platform-agent", Command: []string{"true"}}
	info, autoConsumer, err := ResolveIdentity(context.Background(), cli, &cfg)
	if err != nil {
		t.Fatalf("ResolveIdentity(team) failed: %v", err)
	}
	if !autoConsumer || cfg.Team != "platform-team" || cfg.Consumer == "" || cfg.Consumer == "default" {
		t.Fatalf("unexpected resolved team cfg: team=%q consumer=%q auto=%v info=%+v", cfg.Team, cfg.Consumer, autoConsumer, info)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("resolved team cfg invalid: %v", err)
	}

	// Per-agent shorthand: only -agent given, -ws inferred from single allowed_workspaces entry.
	agentCfg := Config{BridgeURL: st.bridgeURL, Token: "tok-platform-agent", Agent: "pi_worker", Command: []string{"true"}}
	if _, _, err := ResolveIdentity(context.Background(), cli, &agentCfg); err != nil {
		t.Fatalf("ResolveIdentity(agent) failed: %v", err)
	}
	if agentCfg.WS != "core_api" {
		t.Fatalf("expected inferred ws=core_api, got %q", agentCfg.WS)
	}
	if err := agentCfg.Validate(); err != nil {
		t.Fatalf("resolved agent cfg invalid: %v", err)
	}
}

func TestBuildReplyEnvelope(t *testing.T) {
	orig := &bus.Envelope{
		ID: "evt_orig_1", TraceID: "trc_1", CorrID: "c_1",
		Team: "frontend-squad", WS: "web_ui", From: "pi_fe", Kind: bus.KindRequest,
	}

	// Empty / whitespace file produces no reply.
	if _, ok := BuildReplyEnvelope("platform-team", "core_api", "pi_api", orig, []byte("  \n ")); ok {
		t.Fatalf("expected empty reply skipped")
	}

	// Cross-team plain text reply targets orig.Team and preserves trace_id/corr_id.
	rep, ok := BuildReplyEnvelope("platform-team", "core_api", "pi_api", orig, []byte("all good"))
	if !ok || rep.ToTeam != "frontend-squad" || rep.To != "" || rep.CorrID != "c_1" || rep.TraceID != "trc_1" || rep.Summary != "all good" {
		t.Fatalf("unexpected cross-team reply: ok=%v rep=%+v", ok, rep)
	}

	// Structured JSON reply preserves payload and refs.
	jsonRaw := []byte(`{"summary":"spec built","payload":{"ok":true},"refs":[{"uri":"https://intranet/a.yaml"}]}`)
	jrep, ok := BuildReplyEnvelope("platform-team", "core_api", "pi_api", orig, jsonRaw)
	if !ok || jrep.Summary != "spec built" || string(jrep.Payload) != `{"ok":true}` || len(jrep.Refs) != 1 {
		t.Fatalf("unexpected json reply: ok=%v rep=%+v", ok, jrep)
	}

	// Intra-team P2P reply targets orig.From (not to_team) and falls back corr_id to orig.ID.
	intraOrig := &bus.Envelope{
		ID: "evt_intra_1", TraceID: "trc_2",
		Team: "platform-team", WS: "core_api", From: "pi_lead", Kind: bus.KindRequest,
	}
	irep, ok := BuildReplyEnvelope("platform-team", "core_api", "pi_worker", intraOrig, []byte("done"))
	if !ok || irep.ToTeam != "" || irep.To != "pi_lead" || irep.CorrID != "evt_intra_1" || irep.Hop != 1 {
		t.Fatalf("unexpected intra-team reply: ok=%v rep=%+v", ok, irep)
	}

	// ReplyTo routes the response to the original requester and bumps hop, preserving max_hops.
	routedOrig := &bus.Envelope{
		ID: "evt_routed_1", TraceID: "trc_3", CorrID: "c_relay", Team: "platform-team",
		WS: "core_api", From: "pi_api", Kind: bus.KindRequest, Hop: 1, MaxHops: 4,
		ReplyTo: &bus.ReplyTo{Team: "frontend-squad", WS: "web_ui", CorrID: "c_chain_1"},
	}
	rrep, ok := BuildReplyEnvelope("platform-team", "core_api", "pi_api", routedOrig, []byte("final"))
	if !ok || rrep.ToTeam != "frontend-squad" || rrep.To != "" || rrep.ToWS != "web_ui" ||
		rrep.CorrID != "c_chain_1" || rrep.Hop != 2 || rrep.MaxHops != 4 {
		t.Fatalf("unexpected reply_to routed response: ok=%v rep=%+v", ok, rrep)
	}

	// Black-box reply_to with only team + corr_id routes cross-team without internal agent names.
	blackBoxOrig := &bus.Envelope{
		ID: "evt_bb_1", TraceID: "trc_4", Team: "platform-team", WS: "core_api", From: "pi_api",
		Kind: bus.KindRequest, Hop: 0, MaxHops: 3,
		ReplyTo: &bus.ReplyTo{Team: "frontend-squad", CorrID: "c_bb_1"},
	}
	bbrep, ok := BuildReplyEnvelope("platform-team", "core_api", "pi_api", blackBoxOrig, []byte("ok"))
	if !ok || bbrep.ToTeam != "frontend-squad" || bbrep.To != "" || bbrep.CorrID != "c_bb_1" || bbrep.Hop != 1 || bbrep.MaxHops != 3 {
		t.Fatalf("unexpected black-box reply_to response: ok=%v rep=%+v", ok, bbrep)
	}
}

func TestRelayEnvVars(t *testing.T) {
	r := &Runner{cfg: Config{BridgeURL: "http://127.0.0.1:8081", Team: "platform-team", WS: "core_api", Agent: "pi_api"}}
	env := &bus.Envelope{
		ID: "evt_env_hop", Hop: 2, MaxHops: 6,
		ReplyTo: &bus.ReplyTo{Team: "frontend-squad", WS: "web_ui", Agent: "pi_fe", CorrID: "c_env_1"},
	}
	got := map[string]string{}
	for _, kv := range r.childEnv(env, "/tmp/r") {
		if k, v, ok := strings.Cut(kv, "="); ok && (strings.HasPrefix(k, "MSGBUS_HOP") || strings.HasPrefix(k, "MSGBUS_MAX_HOPS") || strings.HasPrefix(k, "MSGBUS_REPLY_TO_")) {
			got[k] = v
		}
	}
	for k, want := range map[string]string{
		"MSGBUS_HOP": "2", "MSGBUS_MAX_HOPS": "6",
		"MSGBUS_REPLY_TO_TEAM": "frontend-squad", "MSGBUS_REPLY_TO_WS": "web_ui",
		"MSGBUS_REPLY_TO_AGENT": "pi_fe", "MSGBUS_REPLY_TO_CORR_ID": "c_env_1",
	} {
		if got[k] != want {
			t.Fatalf("child env %s = %q, want %q", k, got[k], want)
		}
	}
}

func assertSkippedAndAcked(t *testing.T, st *testStack, consumer, outFile string, wait time.Duration) {
	t.Helper()
	time.Sleep(wait)
	if _, err := os.Stat(outFile); !os.IsNotExist(err) {
		t.Fatalf("expected %s not to invoke child script", consumer)
	}
	if left := pullOnce(t, st.bridgeURL, "platform-team", consumer, "tok-platform-agent"); len(left.Messages) != 0 {
		t.Fatalf("expected %s message acked, got %d remaining", consumer, len(left.Messages))
	}
}

func TestRunnerHopLimitGuard(t *testing.T) {
	t.Parallel()
	st := startStack(t, 800*time.Millisecond)
	runOut := filepath.Join(t.TempDir(), "ran.txt")
	cfg := testRunnerConfig(t, st.bridgeURL, "runner-hop", writeScript(t, fmt.Sprintf(`echo "$MSGBUS_EVENT_ID" >> %q`, runOut)))
	cfg.WS = "core_api"
	cfg.Agent = "pi_hop_guard"
	stop := startRunnerBG(t, cfg)

	// hop == max_hops (default MaxHops) must be acked without invoking the child,
	// while emitting a non-waking hop_limit_exceeded audit event to clear Pending.
	postEvent(t, st.bridgeURL, "tok-frontend-agent",
		`{"id":"evt_hop_guard","corr_id":"c_hop_guard","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","hop":8,"summary":"loop guard"}`)
	time.Sleep(400 * time.Millisecond)
	stop()
	assertSkippedAndAcked(t, st, "runner-hop", runOut, 1500*time.Millisecond)

	body := testutil.ReadSSE(t, st.bridgeURL, "tok-board-operator", 1500*time.Millisecond)
	if !strings.Contains(body, `"reason":"hop_limit_exceeded"`) || !strings.Contains(body, `"corr_id":"c_hop_guard"`) {
		t.Fatalf("expected hop_limit_exceeded audit event with corr_id=c_hop_guard, got:\n%s", body)
	}
}

func TestDualModeNoStarvation(t *testing.T) {
	t.Parallel()
	st := startStack(t, 1000*time.Millisecond)
	outFile := filepath.Join(t.TempDir(), "seq.txt")
	script := writeScript(t, fmt.Sprintf(`echo "$MSGBUS_EVENT_ID" >> %q`, outFile))

	cfg := testRunnerConfig(t, st.bridgeURL, "runner-nostarve", script)
	cfg.Token = "tok-frontend-agent"
	cfg.Team = "frontend-squad"
	cfg.WS = "web_ui"
	cfg.Agent = "pi_nostarve"
	cfg.MaxConcurrency = 1
	cfg.PollWait = 200 * time.Millisecond
	stop := startRunnerBG(t, cfg)

	postEvent(t, st.bridgeURL, "tok-platform-agent",
		`{"id":"evt_ns_1","team":"platform-team","to_team":"frontend-squad","ws":"core_api","from":"pi_api","kind":"request","summary":"first"}`)
	waitFileLines(t, outFile, 1, 4*time.Second)
	time.Sleep(350 * time.Millisecond)
	postEvent(t, st.bridgeURL, "tok-platform-agent",
		`{"id":"evt_ns_2","team":"platform-team","to_team":"frontend-squad","ws":"core_api","from":"pi_api","kind":"request","summary":"second"}`)
	lines := waitFileLines(t, outFile, 2, 4*time.Second)
	stop()
	if len(lines) != 2 {
		t.Fatalf("expected 2 sequential team requests processed without starvation, got %v", lines)
	}
}

func approveDraft(t *testing.T, bridgeURL, draftID string) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, bridgeURL+"/api/reviews/"+draftID+"/approve", strings.NewReader(`{}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer tok-board-operator")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusAccepted {
		t.Fatalf("approve draft failed: err=%v resp=%v", err, resp)
	}
	_ = resp.Body.Close()
}

func waitForReply(t *testing.T, bridgeURL, team, consumer, token, corrID, traceID, summary string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		res := pullOnce(t, bridgeURL, team, consumer, token)
		for _, m := range res.Messages {
			var ev bus.Envelope
			if json.Unmarshal(m.Envelope, &ev) == nil && ev.Kind == bus.KindResponse && ev.CorrID == corrID && ev.TraceID == traceID && ev.Summary == summary {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("expected auto-reply response (corr=%s summary=%q) in %s inbox", corrID, summary, team)
}

func TestRunnerAutoReply(t *testing.T) {
	t.Parallel()
	st := startStack(t, 1000*time.Millisecond)
	envOut := filepath.Join(t.TempDir(), "env.txt")
	script := writeScript(t, fmt.Sprintf(`
cat > /dev/null
printf 'URL=%%s\nTOKEN_SET=%%s\nTEAM=%%s\nWS=%%s\nFROM_TEAM=%%s\nFROM_WS=%%s\nART=%%s\nSUM=%%s\n' \
  "$MSGBUS_URL" "$([ -n "${MSGBUS_TOKEN:-}" ] && echo yes || echo no)" \
  "$MSGBUS_TEAM" "$MSGBUS_WS" "$MSGBUS_FROM_TEAM" "$MSGBUS_FROM_WS" \
  "$MSGBUS_ARTIFACT_TYPE" "$MSGBUS_SUMMARY" > %q
printf 'auto reply ok\n' > "$MSGBUS_REPLY_FILE"
`, envOut))

	cfg := testRunnerConfig(t, st.bridgeURL, "runner-dx", script)
	cfg.Team, cfg.Consumer, cfg.ReportState = "", "", true
	if _, _, err := ResolveIdentity(context.Background(), client.New(st.bridgeURL, cfg.Token, 3*time.Second), &cfg); err != nil {
		t.Fatalf("ResolveIdentity failed: %v", err)
	}
	stop := startRunnerBG(t, cfg)

	postEvent(t, st.bridgeURL, "tok-frontend-agent",
		`{"id":"evt_dx_1","trace_id":"trc_dx_1","corr_id":"corr_dx_1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"openapi_spec","state":"pending_review","summary":"please check"}`)
	approveDraft(t, st.bridgeURL, "evt_dx_1")

	gotEnv := strings.Join(waitFileLines(t, envOut, 8, 5*time.Second), "\n")
	for _, want := range []string{"URL=" + st.bridgeURL, "TOKEN_SET=yes", "TEAM=platform-team", "WS=core_api", "FROM_TEAM=frontend-squad", "FROM_WS=web_ui", "ART=openapi_spec", "SUM=please check"} {
		if !strings.Contains(gotEnv, want) {
			t.Fatalf("missing %q in child env:\n%s", want, gotEnv)
		}
	}
	waitForReply(t, st.bridgeURL, "frontend-squad", "runner-dx-check", "tok-frontend-agent", "corr_dx_1", "trc_dx_1", "auto reply ok")
	stop()
}

func TestRunnerNoPassToken(t *testing.T) {
	t.Setenv("MSGBUS_TOKEN", "should-be-stripped")
	r := &Runner{cfg: Config{BridgeURL: "http://127.0.0.1:8081", Token: "secret-tok", Team: "platform-team", NoPassToken: true}}
	for _, kv := range r.childEnv(&bus.Envelope{ID: "e1"}, "/tmp/r") {
		if strings.HasPrefix(kv, "MSGBUS_TOKEN=") {
			t.Fatalf("expected MSGBUS_TOKEN stripped when NoPassToken=true, got %q", kv)
		}
	}
}

func TestRunnerDualMode(t *testing.T) {
	t.Parallel()
	st := startStack(t, 1000*time.Millisecond)
	outFile := filepath.Join(t.TempDir(), "dual.txt")
	script := writeScript(t, fmt.Sprintf(`echo "$MSGBUS_KIND:$MSGBUS_CORR_ID" >> %q`, outFile))

	cfg := testRunnerConfig(t, st.bridgeURL, "runner-dual-a", script)
	cfg.Token = "tok-frontend-agent"
	cfg.Team = "frontend-squad"
	cfg.Agent = "pi_fe_dual"
	cfg.WakeKinds = ExpandWakeKinds("all")
	if _, _, err := ResolveIdentity(context.Background(), client.New(st.bridgeURL, cfg.Token, 3*time.Second), &cfg); err != nil {
		t.Fatalf("ResolveIdentity(dual) failed: %v", err)
	}
	if cfg.WS != "web_ui" {
		t.Fatalf("expected dual mode to infer ws=web_ui, got %q", cfg.WS)
	}
	stop := startRunnerBG(t, cfg)

	// 1. Cross-team response lands in team inbox.
	postEvent(t, st.bridgeURL, "tok-platform-agent",
		`{"id":"evt_dual_resp","team":"platform-team","to_team":"frontend-squad","ws":"core_api","from":"pi_api","kind":"response","corr_id":"c_dual_1","summary":"team receipt"}`)
	// 2. L1 human reply lands in per-agent P2P inbox.
	postEvent(t, st.bridgeURL, "tok-board-operator",
		`{"id":"evt_dual_l1","team":"frontend-squad","ws":"web_ui","from":"human_ops","to":"pi_fe_dual","kind":"response","corr_id":"c_dual_2","summary":"unblocked"}`)

	lines := waitFileLines(t, outFile, 2, 5*time.Second)
	stop()
	joined := strings.Join(lines, "\n")
	if !strings.Contains(joined, "response:c_dual_1") || !strings.Contains(joined, "response:c_dual_2") {
		t.Fatalf("expected both team receipt and L1 P2P reply, got:\n%s", joined)
	}
}

func waitPresenceMatch(t *testing.T, bridgeURL, token, wantState, wantSummary string, timeout time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last string
	for time.Now().Before(deadline) {
		req, err := http.NewRequest(http.MethodGet, bridgeURL+"/api/presence", nil)
		if err != nil {
			t.Fatalf("new presence req: %v", err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			raw, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			last = string(raw)
			if resp.StatusCode == http.StatusOK && strings.Contains(last, wantState) && strings.Contains(last, wantSummary) {
				return last
			}
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for presence %q / %q; last=%s", wantState, wantSummary, last)
	return ""
}

func TestRunnerPresenceLifecycle(t *testing.T) {
	t.Parallel()
	st := startStack(t, 2*time.Second, "-presence-cache-ttl", "50ms")

	cfg := testRunnerConfig(t, st.bridgeURL, "runner-pres", writeScript(t, "cat >/dev/null\nsleep 0.4"))
	cfg.WS = "core_api"
	cfg.Agent = "pi_pres"
	cfg.PresenceInterval = 100 * time.Millisecond
	stop := startRunnerBG(t, cfg)

	// Trigger one slow task so we observe working heartbeat while inFlight > 0.
	postEvent(t, st.bridgeURL, "tok-frontend-agent",
		`{"id":"evt_pres_work","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","summary":"hold slot"}`)
	waitPresenceMatch(t, st.bridgeURL, "tok-board-operator", `"state":"working"`, `"runner working heartbeat"`, 3*time.Second)
	waitPresenceMatch(t, st.bridgeURL, "tok-board-operator", `"state":"idle"`, `"runner idle heartbeat"`, 3*time.Second)
	stop()

	body := testutil.ReadSSE(t, st.bridgeURL, "tok-board-operator", 1500*time.Millisecond)
	for _, want := range []string{`"event_type":"join"`, `"event_type":"leave"`, `"state":"offline"`} {
		if !strings.Contains(body, want) {
			t.Fatalf("expected %s in AGENTS_STREAM SSE, got:\n%s", want, body)
		}
	}
	if strings.Contains(body, `"event_type":"heartbeat"`) {
		t.Fatalf("heartbeat must not be stored in AGENTS_STREAM:\n%s", body)
	}

	req, _ := http.NewRequest(http.MethodGet, st.bridgeURL+"/api/presence", nil)
	req.Header.Set("Authorization", "Bearer tok-board-operator")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("get presence after stop: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if strings.Contains(string(raw), `"pi_pres"`) {
		t.Fatalf("expected pi_pres purged from /api/presence after leave, got: %s", raw)
	}
}

func TestRunnerInFlightDedup(t *testing.T) {
	cfg := testRunnerConfig(t, "http://127.0.0.1:1", "runner-dup", "true")
	r, err := New(cfg, nil, &bytes.Buffer{})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if !r.tryReserveInFlight("evt_dup_1") {
		t.Fatal("first reservation should succeed")
	}
	if r.tryReserveInFlight("evt_dup_1") {
		t.Fatal("duplicate in-flight reservation must fail")
	}
	r.releaseInFlight("evt_dup_1")
	if !r.tryReserveInFlight("evt_dup_1") {
		t.Fatal("reservation after release must succeed (allows nak retries)")
	}
}

func TestRunnerProcessGroupKill(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "grandchild.pid")
	script := writeScript(t, fmt.Sprintf("sleep 30 &\necho $! > %q\nwait\n", pidFile))

	cfg := testRunnerConfig(t, "http://127.0.0.1:1", "runner-pg", script)
	r, err := New(cfg, nil, &bytes.Buffer{})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, timedOut, _ := r.runChildCommand(ctx, []byte(`{}`), &bus.Envelope{ID: "evt_pg_1"}, "")
	if !timedOut {
		t.Fatal("expected runChildCommand to report timedOut=true")
	}
	rawPID, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatalf("read grandchild pid: %v", err)
	}
	var pid int
	if _, err := fmt.Sscanf(strings.TrimSpace(string(rawPID)), "%d", &pid); err != nil || pid <= 0 {
		t.Fatalf("invalid grandchild pid %q: %v", string(rawPID), err)
	}
	// Give the kernel a brief moment to reap the killed grandchild.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if _, statErr := os.Stat(fmt.Sprintf("/proc/%d", pid)); os.IsNotExist(statErr) {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("grandchild pid %d survived process-group kill", pid)
}

func TestSanitizeEnvValue(t *testing.T) {
	got := sanitizeEnvValue("hello\x00world\r\nline2\tok\x7f!")
	if got != "helloworld  line2 ok!" {
		t.Fatalf("unexpected sanitized env value: %q", got)
	}
	cfg := testRunnerConfig(t, "http://127.0.0.1:1", "runner-env", "true")
	r, err := New(cfg, nil, &bytes.Buffer{})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	env := r.childEnv(&bus.Envelope{ID: "evt_1", From: "pi_a", Kind: bus.KindRequest, Summary: "bad\x00\nsum"}, "")
	for _, kv := range env {
		if strings.ContainsRune(kv, 0) {
			t.Fatalf("childEnv must not contain NUL byte: %q", kv)
		}
		if strings.HasPrefix(kv, "MSGBUS_SUMMARY=") && kv != "MSGBUS_SUMMARY=bad sum" {
			t.Fatalf("unexpected MSGBUS_SUMMARY: %q", kv)
		}
	}
}

func TestStartTickLoop(t *testing.T) {
	ticks := make(chan struct{}, 8)
	stop := startTickLoop(context.Background(), 40*time.Millisecond, func(ctx context.Context) {
		if ctx.Err() == nil {
			ticks <- struct{}{}
		}
	})
	// Verify no immediate tick at t=0, then at least one periodic tick arrives, and stop halts further ticks.
	select {
	case <-ticks:
		t.Fatal("startTickLoop must not tick immediately")
	case <-time.After(10 * time.Millisecond):
	}
	<-ticks
	stop()
	select {
	case <-ticks:
	default:
	}
	time.Sleep(60 * time.Millisecond)
	select {
	case <-ticks:
		t.Fatal("tick received after stop")
	default:
	}
}
