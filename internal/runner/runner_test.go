package runner

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
	"github.com/gucliti/nervebus/internal/testutil"
)

func TestConfigValidation(t *testing.T) {
	base := Config{
		Team:    "platform-team",
		WS:      "core_api",
		Agent:   "pi_api",
		Command: []string{"true"},
	}
	if err := base.Validate(); err != nil {
		t.Fatalf("expected valid config, got: %v", err)
	}
	for _, tc := range []struct {
		name string
		edit func(*Config)
	}{
		{"missing team", func(c *Config) { c.Team = "" }},
		{"missing ws", func(c *Config) { c.WS = "" }},
		{"missing agent", func(c *Config) { c.Agent = "" }},
		{"invalid team", func(c *Config) { c.Team = "bad team" }},
		{"missing command", func(c *Config) { c.Command = nil }},
		{"bad exit code", func(c *Config) { c.DeterministicExitCode = 256 }},
	} {
		c := base
		tc.edit(&c)
		if err := c.Validate(); err == nil {
			t.Fatalf("%s: expected validation error", tc.name)
		}
	}

	base.ArtifactTypes = []string{"openapi_spec"}
	if !base.MatchesFilter(&bus.Envelope{Kind: bus.KindArtifact, ArtifactType: "openapi_spec", Delivery: bus.DeliveryQueue, ToTeam: "t", Team: "t"}) {
		t.Fatalf("expected matching artifact_type to pass filter")
	}
	if base.MatchesFilter(&bus.Envelope{Kind: bus.KindArtifact, ArtifactType: "other", Delivery: bus.DeliveryQueue, ToTeam: "t", Team: "t"}) {
		t.Fatalf("expected non-matching artifact_type rejected")
	}
	if !base.MatchesFilter(&bus.Envelope{Kind: bus.KindRequest, Delivery: bus.DeliveryQueue, ToTeam: "t", Team: "t"}) || base.MatchesFilter(&bus.Envelope{Kind: bus.KindResponse, Delivery: bus.DeliveryQueue, ToTeam: "t", Team: "t"}) {
		t.Fatalf("unexpected kind filter behavior")
	}
}

// TestResolveIdentityNoAuth: a no-auth bridge (whoami auth_enabled=false, no hub_v2) is
// rejected with an explicit auth-required error, and the runner never calls /hub/join.
func TestResolveIdentityNoAuth(t *testing.T) {
	t.Parallel()
	var hubHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/hub/") {
			hubHits.Add(1)
		}
		if r.URL.Path == "/api/whoami" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"auth_enabled":false,"role":"operator","name":"human","team":"","allowed_workspaces":["*"],"default_ws":"","capabilities":["presence_v1"]}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	cfg := Config{BridgeURL: srv.URL, Command: []string{"true"}}
	_, err := ResolveIdentity(context.Background(), client.New(srv.URL, "", 2*time.Second), &cfg)
	if err == nil || !strings.Contains(err.Error(), "requires token authentication") || !strings.Contains(err.Error(), "-auth-file") {
		t.Fatalf("ResolveIdentity on a no-auth bridge = %v, want an auth-required error", err)
	}
	if hubHits.Load() != 0 {
		t.Fatalf("runner called /hub/* %d times against a no-auth bridge", hubHits.Load())
	}
}

type testStack struct {
	bridgeURL string
	natsURL   string
}

const stackAckWait = 600 * time.Millisecond

var testUniq atomic.Uint64

// uniq returns base with a process-unique numeric suffix so repeated runs
// (-count=N) never share event IDs or hub durables.
func uniq(base string) string {
	return fmt.Sprintf("%s-%d", base, testUniq.Add(1))
}

func TestMain(m *testing.M) {
	testutil.ClearTestEnv()
	code := m.Run()
	testutil.CleanupTestArtifacts()
	testutil.LeakCheckedExit(code)
}

// pastAckWait returns a wait comfortably longer than the stack's ackWait (1.5x).
func pastAckWait(ackWait time.Duration) time.Duration {
	return ackWait + ackWait/2
}

// startHubStack starts an isolated NATS+bridge stack with hub v2 enabled.
func startHubStack(t *testing.T, durable string, extraBridgeArgs ...string) *testStack {
	t.Helper()
	dir := t.TempDir()
	args := []string{
		"-hub-ledger", filepath.Join(dir, "ledger.log"),
		"-hub-checkpoint", filepath.Join(dir, "checkpoint.json"),
		"-hub-durable", durable,
		"-hub-ackwait", stackAckWait.String(),
		"-hub-gonetimeout", "500ms",
	}
	args = append(args, extraBridgeArgs...)
	return startIsolatedStack(t, args...)
}

// startIsolatedStack starts a dedicated NATS+bridge stack with auth.example.json.
func startIsolatedStack(t *testing.T, extraBridgeArgs ...string) *testStack {
	t.Helper()
	return startStackWithAuth(t, filepath.Join(testutil.RepoRoot(), "auth.example.json"), extraBridgeArgs...)
}

// startStackWithAuth starts a dedicated NATS+bridge stack using authPath.
func startStackWithAuth(t *testing.T, authPath string, extraBridgeArgs ...string) *testStack {
	t.Helper()
	natsURL := testutil.StartNATS(t)
	args := append([]string{"-nats", natsURL, "-auth-file", authPath}, extraBridgeArgs...)
	bridgeURL := "http://" + testutil.StartBridge(t, args...).Addr
	return &testStack{bridgeURL: bridgeURL, natsURL: natsURL}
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

func testRunnerConfig(t *testing.T, bridgeURL, name, script string) Config {
	t.Helper()
	return Config{
		BridgeURL:             bridgeURL,
		Token:                 "tok-platform-agent",
		Team:                  "platform-team",
		WS:                    "core_api",
		Agent:                 "pi_api",
		Command:               []string{script},
		WakeKinds:             []string{bus.KindArtifact, bus.KindRequest},
		MaxConcurrency:        1,
		MaxRetries:            3,
		DeterministicExitCode: 2,
		HTTPTimeout:           3 * time.Second,
		RunTimeout:            10 * time.Second,
		DedupFile:             filepath.Join(t.TempDir(), name+".jsonl"),
		DedupLimit:            100,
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
		if err := dedup.Close(); err != nil {
			t.Errorf("close dedup: %v", err)
		}
	}
	t.Cleanup(stop)
	return stop
}

func TestBuildReplyEnvelope(t *testing.T) {
	orig := &bus.Envelope{
		ID: "evt_orig_1", TraceID: "trc_1", CorrID: "c_1", Team: "frontend-squad", WS: "web_ui", From: "pi_fe",
		Kind: bus.KindRequest, Delivery: bus.DeliveryQueue, ToTeam: "platform-team",
	}

	// Empty / whitespace file produces no reply.
	if _, ok := BuildReplyEnvelope("platform-team", "core_api", "pi_api", orig, []byte("  \n ")); ok {
		t.Fatalf("expected empty reply skipped")
	}

	// No reply_to: a queue request is answered on the sender's team queue.
	rep, ok := BuildReplyEnvelope("platform-team", "core_api", "pi_api", orig, []byte("all good"))
	if !ok || rep.Delivery != bus.DeliveryQueue || rep.ToTeam != "frontend-squad" || rep.To != "" ||
		rep.CorrID != "c_1" || rep.TraceID != "trc_1" || rep.Summary != "all good" || rep.Validate() != nil {
		t.Fatalf("unexpected queue mirror reply: ok=%v rep=%+v", ok, rep)
	}

	// Structured JSON reply preserves payload and refs.
	jsonRaw := []byte(`{"summary":"spec built","payload":{"ok":true},"refs":[{"uri":"https://intranet/a.yaml"}]}`)
	jrep, ok := BuildReplyEnvelope("platform-team", "core_api", "pi_api", orig, jsonRaw)
	if !ok || jrep.Summary != "spec built" || string(jrep.Payload) != `{"ok":true}` || len(jrep.Refs) != 1 {
		t.Fatalf("unexpected json reply: ok=%v rep=%+v", ok, jrep)
	}

	// A direct request is answered direct to the sender; corr_id falls back to orig.ID.
	direct := &bus.Envelope{
		ID: "evt_intra_1", TraceID: "trc_2", Team: "platform-team", WS: "core_api", From: "pi_lead",
		Kind: bus.KindRequest, Delivery: bus.DeliveryDirect, ToTeam: "platform-team", ToWS: "core_api", To: "pi_worker",
	}
	irep, ok := BuildReplyEnvelope("platform-team", "core_api", "pi_worker", direct, []byte("done"))
	if !ok || irep.Delivery != bus.DeliveryDirect || irep.ToTeam != "platform-team" || irep.ToWS != "core_api" ||
		irep.To != "pi_lead" || irep.CorrID != "evt_intra_1" || irep.Hop != 1 || irep.Validate() != nil {
		t.Fatalf("unexpected direct mirror reply: ok=%v rep=%+v", ok, irep)
	}

	// A broadcast request is answered direct to its sender, never broadcast back (a broadcast
	// reply to a broadcast fans out N*M). Without a sender ws/agent it falls back to the queue.
	bc := &bus.Envelope{ID: "evt_bc_1", Team: "t1", WS: "w1", From: "x", Kind: bus.KindRequest, Delivery: bus.DeliveryBroadcast, ToTeam: "t2"}
	if b, ok := BuildReplyEnvelope("t2", "w2", "y", bc, []byte("seen")); !ok || b.Delivery != bus.DeliveryDirect || b.ToTeam != "t1" || b.ToWS != "w1" || b.To != "x" || b.Validate() != nil {
		t.Fatalf("broadcast request must be answered direct to the sender: ok=%v rep=%+v", ok, b)
	}
	bcAnon := &bus.Envelope{ID: "evt_bc_2", Team: "t1", Kind: bus.KindRequest, Delivery: bus.DeliveryBroadcast, ToTeam: "t2"}
	if b, ok := BuildReplyEnvelope("t2", "w2", "y", bcAnon, []byte("seen")); !ok || b.Delivery != bus.DeliveryQueue || b.ToTeam != "t1" || b.To != "" || b.ToWS != "" {
		t.Fatalf("broadcast request without sender ws/agent must fall back to the queue: ok=%v rep=%+v", ok, b)
	}

	// reply_to.mode=direct routes to the original requester, bumps hop and keeps max_hops.
	routed := &bus.Envelope{
		ID: "evt_routed_1", TraceID: "trc_3", CorrID: "c_relay", Team: "platform-team", WS: "core_api", From: "pi_api",
		Kind: bus.KindRequest, Hop: 1, MaxHops: 4, Delivery: bus.DeliveryQueue, ToTeam: "data-team",
		ReplyTo: &bus.ReplyTo{Team: "frontend-squad", WS: "web_ui", Agent: "pi_fe", CorrID: "c_chain_1", Mode: bus.DeliveryDirect},
	}
	rrep, ok := BuildReplyEnvelope("data-team", "dw", "pi_data", routed, []byte("final"))
	if !ok || rrep.Delivery != bus.DeliveryDirect || rrep.ToTeam != "frontend-squad" || rrep.ToWS != "web_ui" || rrep.To != "pi_fe" ||
		rrep.CorrID != "c_chain_1" || rrep.Hop != 2 || rrep.MaxHops != 4 {
		t.Fatalf("unexpected reply_to direct response: ok=%v rep=%+v", ok, rrep)
	}

	// reply_to.mode=queue routes to the team work queue without agent names.
	bb := &bus.Envelope{
		ID: "evt_bb_1", Team: "platform-team", WS: "core_api", From: "pi_api", Kind: bus.KindRequest, MaxHops: 3,
		Delivery: bus.DeliveryQueue, ToTeam: "data-team", ReplyTo: &bus.ReplyTo{Team: "frontend-squad", CorrID: "c_bb_1", Mode: bus.DeliveryQueue},
	}
	bbrep, ok := BuildReplyEnvelope("data-team", "dw", "pi_data", bb, []byte("ok"))
	if !ok || bbrep.Delivery != bus.DeliveryQueue || bbrep.ToTeam != "frontend-squad" || bbrep.To != "" || bbrep.ToWS != "" || bbrep.CorrID != "c_bb_1" {
		t.Fatalf("unexpected reply_to queue response: ok=%v rep=%+v", ok, bbrep)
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

func waitForReplyOnStream(t *testing.T, bridgeURL, token, corrID, traceID, summary string, timeout time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	found := false
	_ = client.New(bridgeURL, token, 3*time.Second).StreamSSE(ctx, 0, func(_ uint64, raw json.RawMessage) (bool, error) {
		var ev bus.Envelope
		if json.Unmarshal(raw, &ev) == nil && ev.Kind == bus.KindResponse && ev.CorrID == corrID && ev.TraceID == traceID && ev.Summary == summary {
			found = true
			return true, nil
		}
		return false, nil
	})
	if !found {
		t.Fatalf("expected auto-reply response (corr=%s trace=%s summary=%q) on stream", corrID, traceID, summary)
	}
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
	env := r.childEnv(&bus.Envelope{ID: "evt_1", From: "pi_a", Kind: bus.KindRequest, Summary: "bad\x00\nsum", Delivery: bus.DeliveryQueue, ToTeam: "t", Team: "t"}, "")
	for _, kv := range env {
		if strings.ContainsRune(kv, 0) {
			t.Fatalf("childEnv must not contain NUL byte: %q", kv)
		}
		if strings.HasPrefix(kv, "MSGBUS_SUMMARY=") && kv != "MSGBUS_SUMMARY=bad sum" {
			t.Fatalf("unexpected MSGBUS_SUMMARY: %q", kv)
		}
	}
}

// TestIsSelfTarget covers the E1 self-echo debt: a reply that resolves back to this
// runner must be recognised and dropped before publishing.
func TestIsSelfTarget(t *testing.T) {
	t.Parallel()
	r := &Runner{cfg: Config{Team: "frontend-squad", WS: "web_ui", Agent: "pi_fe"}}
	direct := func(team, ws, to string) *bus.Envelope {
		return &bus.Envelope{Delivery: bus.DeliveryDirect, ToTeam: team, ToWS: ws, To: to}
	}
	cases := []struct {
		name  string
		reply *bus.Envelope
		want  bool
	}{
		{"same team ws agent", direct("frontend-squad", "web_ui", "pi_fe"), true},
		{"different agent", direct("frontend-squad", "web_ui", "pi_other"), false},
		{"different ws", direct("frontend-squad", "other_ws", "pi_fe"), false},
		{"different team same ws+agent", direct("platform-team", "web_ui", "pi_fe"), false},
		{"queue to own team is not self", &bus.Envelope{Delivery: bus.DeliveryQueue, ToTeam: "frontend-squad"}, false},
	}
	for _, tc := range cases {
		if got := r.isSelfTarget(tc.reply); got != tc.want {
			t.Errorf("%s: isSelfTarget = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestSelfReplySkipped proves the exact attack shape: reply_to pointing at the
// sender resolves to a self target, so no auto-reply would be published.
func TestSelfReplySkipped(t *testing.T) {
	t.Parallel()
	r := &Runner{cfg: Config{Team: "frontend-squad", WS: "web_ui", Agent: "pi_fe"}}
	orig := &bus.Envelope{
		ID: "evt_self_1", Team: "frontend-squad", WS: "web_ui", From: "pi_fe", Kind: bus.KindRequest,
		ReplyTo:  &bus.ReplyTo{Team: "frontend-squad", Agent: "pi_fe", WS: "web_ui", CorrID: "c_self", Mode: bus.DeliveryDirect},
		Delivery: bus.DeliveryQueue,
		ToTeam:   "frontend-squad",
	}
	rep, ok := BuildReplyEnvelope(r.selfTeam(), r.selfWS(), r.selfAgent(), orig, []byte("echo"))
	if !ok {
		t.Fatal("expected a reply envelope to be built")
	}
	if !r.isSelfTarget(rep) {
		t.Fatalf("self-addressed reply_to must resolve to a self target, got to=%q to_team=%q", rep.To, rep.ToTeam)
	}
}

// TestReplyToPeerAgent guards against over-blocking: a reply_to naming a
// different agent must still produce a publishable reply.
func TestReplyToPeerAgent(t *testing.T) {
	t.Parallel()
	r := &Runner{cfg: Config{Team: "frontend-squad", WS: "web_ui", Agent: "pi_fe"}}
	orig := &bus.Envelope{
		ID: "evt_other_1", Team: "frontend-squad", WS: "web_ui", From: "pi_peer", Kind: bus.KindRequest,
		ReplyTo:  &bus.ReplyTo{Team: "frontend-squad", Agent: "pi_peer", WS: "web_ui", CorrID: "c_other", Mode: bus.DeliveryDirect},
		Delivery: bus.DeliveryQueue,
		ToTeam:   "frontend-squad",
	}
	rep, ok := BuildReplyEnvelope(r.selfTeam(), r.selfWS(), r.selfAgent(), orig, []byte("answer"))
	if !ok || rep.To != "pi_peer" {
		t.Fatalf("unexpected reply: ok=%v to=%q", ok, rep.To)
	}
	if r.isSelfTarget(rep) {
		t.Fatal("a reply to another agent must not be treated as self")
	}
}

func TestReplyModes(t *testing.T) {
	t.Parallel()
	mk := func(rt *bus.ReplyTo, delivery string) *bus.Envelope {
		return &bus.Envelope{ID: "evt_in", Team: "team-a", WS: "wa", From: "x", Kind: bus.KindRequest, Delivery: delivery, ReplyTo: rt}
	}
	reply := func(orig *bus.Envelope) *bus.Envelope {
		rep, ok := BuildReplyEnvelope("team-b", "wb", "y", orig, []byte("done"))
		if !ok {
			t.Fatal("no reply built")
		}
		if err := rep.Validate(); err != nil {
			t.Fatalf("reply must validate: %v (%+v)", err, rep)
		}
		return rep
	}
	d := reply(mk(&bus.ReplyTo{Team: "team-a", WS: "wa", Agent: "x", Mode: "direct"}, ""))
	if d.Delivery != "direct" || d.ToTeam != "team-a" || d.ToWS != "wa" || d.To != "x" {
		t.Fatalf("mode=direct must address team+ws+agent: %+v", d)
	}
	q := reply(mk(&bus.ReplyTo{Team: "team-a", Mode: "queue"}, ""))
	if q.Delivery != "queue" || q.ToTeam != "team-a" || q.To != "" {
		t.Fatalf("mode=queue must target the team queue: %+v", q)
	}
	m := reply(mk(nil, "direct"))
	if m.Delivery != "direct" || m.To != "x" || m.ToWS != "wa" || m.ToTeam != "team-a" {
		t.Fatalf("a direct request must be answered direct: %+v", m)
	}
	queue := reply(mk(nil, "queue"))
	if queue.Delivery != "queue" || queue.ToTeam != "team-a" {
		t.Fatalf("a queue request must be answered on the sender's team queue: %+v", queue)
	}
	again := reply(mk(&bus.ReplyTo{Team: "team-a", WS: "wa", Agent: "x", Mode: "direct"}, ""))
	if again.ID != d.ID || d.ID == q.ID {
		t.Fatalf("reply id must be stable per (input,target) and differ across targets: %s %s %s", d.ID, again.ID, q.ID)
	}
	self := &Runner{cfg: Config{Team: "team-a", WS: "wa", Agent: "x"}}
	if !self.isSelfTarget(d) {
		t.Fatal("a direct reply to this runner must still be skipped as self")
	}
}

// TestReplyRequiredNak: a reply_required input whose reply cannot be published is left
// unacked for hub redelivery; permanent rejections and plain inputs are queued for hub ack.
func TestReplyRequiredNak(t *testing.T) {
	t.Parallel()
	run := func(t *testing.T, status int, required bool, delivered uint64) bool {
		t.Helper()
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = w.Write([]byte(`{"error":"boom"}`))
		}))
		defer ts.Close()
		replyFile := filepath.Join(t.TempDir(), "reply")
		if err := os.WriteFile(replyFile, []byte("answer"), 0o600); err != nil {
			t.Fatal(err)
		}
		r := &Runner{
			cfg:    Config{Team: "t", WS: "w", Agent: "a", MaxRetries: 5},
			client: client.New(ts.URL, "", 5*time.Second),
			logOut: io.Discard,
		}
		env := &bus.Envelope{ID: "evt_rr", Team: "u", WS: "wu", From: "z", Kind: bus.KindRequest, ToTeam: "t", ReplyRequired: required, Delivery: bus.DeliveryQueue}
		r.finalizeItem(api.DeliveryItem{AckToken: "tok", NumDelivered: delivered}, env, 5, 0, false, 1, nil, replyFile)
		r.hubAckMu.Lock()
		defer r.hubAckMu.Unlock()
		return len(r.hubAckPending) == 1 && r.hubAckPending[0] == "tok"
	}
	if run(t, 503, true, 1) {
		t.Fatalf("transient reply failure with reply_required must stay unacked")
	}
	if !run(t, 503, true, 5) {
		t.Fatalf("retry budget spent must queue hub ack")
	}
	if !run(t, 400, true, 1) {
		t.Fatalf("permanent rejection must queue hub ack")
	}
	if !run(t, 403, true, 1) {
		t.Fatalf("a reply to a team the token may not address (403) is permanent and must queue hub ack")
	}
	if !run(t, 503, false, 1) {
		t.Fatalf("without reply_required the input must queue hub ack")
	}
}

// TestReplyRequiredTerminal: reply_required is an obligation. When no normal reply will come
// (child wrote none, deterministic failure, retries exhausted) the requester gets a terminal
// response; a pending retry sends nothing and stays unacked; plain inputs stay silent.
func TestReplyRequiredTerminal(t *testing.T) {
	t.Parallel()
	type result struct {
		status string
		acked  bool
	}
	run := func(t *testing.T, required bool, exit int, delivered uint64, writeReply bool) result {
		t.Helper()
		var mu sync.Mutex
		var res result
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if req.URL.Path == "/api/events" {
				var env bus.Envelope
				_ = json.NewDecoder(req.Body).Decode(&env)
				if env.Kind == bus.KindResponse {
					var p struct {
						Status string `json:"status"`
					}
					_ = json.Unmarshal(env.Payload, &p)
					mu.Lock()
					res.status = cmp.Or(p.Status, "plain")
					mu.Unlock()
				}
				w.WriteHeader(http.StatusAccepted)
				_, _ = w.Write([]byte(`{"id":"x","seq":1}`))
			}
		}))
		defer ts.Close()
		replyFile := filepath.Join(t.TempDir(), "reply")
		if writeReply {
			_ = os.WriteFile(replyFile, []byte("answer"), 0o600)
		}
		r := &Runner{
			cfg:    Config{Team: "t", WS: "w", Agent: "a", MaxRetries: 5, DeterministicExitCode: 2},
			client: client.New(ts.URL, "", 5*time.Second),
			logOut: io.Discard,
		}
		env := &bus.Envelope{ID: "evt_rt", Team: "u", WS: "wu", From: "z", Kind: bus.KindRequest, ToTeam: "t", ReplyRequired: required, Delivery: bus.DeliveryQueue}
		r.finalizeItem(api.DeliveryItem{AckToken: "tok", NumDelivered: delivered}, env, 5, exit, false, 1, nil, replyFile)
		r.hubAckMu.Lock()
		res.acked = len(r.hubAckPending) == 1 && r.hubAckPending[0] == "tok"
		r.hubAckMu.Unlock()
		mu.Lock()
		defer mu.Unlock()
		return res
	}
	cases := []struct {
		name       string
		required   bool
		exit       int
		delivered  uint64
		writeReply bool
		want       result
	}{
		{"success without reply", true, 0, 1, false, result{"no_reply", true}},
		{"success with reply", true, 0, 1, true, result{"plain", true}},
		{"deterministic failure", true, 2, 1, false, result{"error", true}},
		{"retries exhausted", true, 1, 5, false, result{"error", true}},
		{"transient failure retries silently", true, 1, 1, false, result{"", false}},
		{"not required stays silent", false, 0, 1, false, result{"", true}},
		{"not required failure stays silent", false, 2, 1, false, result{"", true}},
	}
	for _, tc := range cases {
		if got := run(t, tc.required, tc.exit, tc.delivered, tc.writeReply); got != tc.want {
			t.Errorf("%s: got %+v, want %+v", tc.name, got, tc.want)
		}
	}
}

// TestReplyRequiredUnmet: with no -ws there is no reply route; the input is acked and the
// gap is logged explicitly instead of silently.
func TestReplyRequiredUnmet(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	r := &Runner{cfg: Config{Team: "t", Agent: "a"}, logOut: &logs}
	r.sendTerminalReply(&bus.Envelope{ID: "evt_u", Team: "u", From: "z", WS: "wu", Kind: bus.KindRequest, ToTeam: "t", ReplyRequired: true, Delivery: bus.DeliveryQueue}, "error", "x", 1)
	if !strings.Contains(logs.String(), "reply_required_unmet") {
		t.Fatalf("expected reply_required_unmet in logs, got %q", logs.String())
	}
}

func TestNoReplySkipsReply(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	r := &Runner{cfg: Config{BridgeURL: "http://127.0.0.1:8081", Team: "t", WS: "w", Agent: "a"}, logOut: &logs}
	replyFile := filepath.Join(t.TempDir(), "reply")
	if err := os.WriteFile(replyFile, []byte("an answer nobody asked for"), 0o600); err != nil {
		t.Fatal(err)
	}
	// No client is configured, so any attempt to publish would panic: no_reply must stop first.
	if err := r.settleReply(&bus.Envelope{ID: "evt_nr", NoReply: true, WS: "w2", From: "x"}, replyFile); err != nil {
		t.Fatalf("settleReply: %v", err)
	}
	if !strings.Contains(logs.String(), `"event":"no_reply_skipped"`) {
		t.Fatalf("missing no_reply_skipped log: %s", logs.String())
	}
	for _, tc := range []struct {
		noReply bool
		want    string
	}{{true, "MSGBUS_NO_REPLY=1"}, {false, "MSGBUS_NO_REPLY=0"}} {
		if !slices.Contains(r.childEnv(&bus.Envelope{ID: "e", NoReply: tc.noReply}, "/tmp/r"), tc.want) {
			t.Fatalf("child env lacks %s", tc.want)
		}
	}
}
