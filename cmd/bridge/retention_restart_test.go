package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
	"github.com/gucliti/nervebus/internal/runner"
	"github.com/gucliti/nervebus/internal/testutil"
	"github.com/nats-io/nats.go/jetstream"
)

type logSink struct {
	lines chan string
}

func newLogSink() *logSink {
	return &logSink{lines: make(chan string, 4096)}
}

func (s *logSink) Write(p []byte) (int, error) {
	select {
	case s.lines <- string(p):
	default:
	}
	return len(p), nil
}

func (s *logSink) Contains(sub string) bool {
	for {
		select {
		case line := <-s.lines:
			if strings.Contains(line, sub) {
				return true
			}
		default:
			return false
		}
	}
}

// publishFillerAsync queues one filler message. When the server falls behind acknowledging
// earlier ones, PublishAsync refuses with ErrTooManyStalledMsgs; that is back-pressure, so the
// same message is retried after a pause rather than failing the test.
func publishFillerAsync(t *testing.T, srv *Server, i int) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for {
		_, err := srv.js.PublishAsync("agents.inbox.filler-team.request", []byte("{}"))
		if err == nil {
			return
		}
		if !errors.Is(err, jetstream.ErrTooManyStalledMsgs) || time.Now().After(deadline) {
			t.Fatalf("publish filler %d: %v", i, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestRetentionRestart(t *testing.T) {
	natsURL := testutil.StartNATS(t)
	ctx := context.Background()
	ts, srv := startBridgeTestServer(t, testBridgeOpts{natsURL: natsURL, connName: "bridge-w1-retention"})

	// Parent is indexed before >10k filler messages, so it is older than the old
	// AGENTS_STREAM MaxMsgs window and must still resolve after a bridge restart.
	op := client.New(ts.URL, "tok-board-operator", 5*time.Second)
	parentAck, err := op.PublishEvent(ctx, &bus.Envelope{
		ID: "evt_w1_parent", Team: "hop-team", ToTeam: "hop-team", WS: "web_ui", From: "pi_parent",
		Kind: bus.KindRequest, Hop: 1, MaxHops: 4, Summary: "parent", Delivery: bus.DeliveryQueue,
	})
	if err != nil {
		t.Fatalf("publish parent: %v", err)
	}
	for i := 0; i < 10_001; i++ {
		publishFillerAsync(t, srv, i)
	}
	select {
	case <-srv.js.PublishAsyncComplete():
	case <-time.After(30 * time.Second):
		t.Fatal("timed out publishing the filler backlog")
	}
	info, err := srv.stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	if info.State.Msgs <= 10_000 || parentAck.Seq > info.State.LastSeq-10_000 {
		t.Fatalf("parent is not outside the old 10k window: parent_seq=%d last_seq=%d msgs=%d", parentAck.Seq, info.State.LastSeq, info.State.Msgs)
	}
	ts.Close()

	hubDir := t.TempDir()
	ts2, srv2 := startBridgeTestServer(t, testBridgeOpts{
		natsURL:  natsURL,
		connName: "bridge-w1-restart",
		hubConfig: &hubConfig{
			ledgerPath:     filepath.Join(hubDir, "ledger.log"),
			checkpointPath: filepath.Join(hubDir, "checkpoint.json"),
			durable:        "w1-retention",
			ackWait:        300 * time.Millisecond,
		},
	})
	warmStart := time.Now()
	srv2.warmHopIndex(ctx)
	warmDur := time.Since(warmStart)
	if _, ok := srv2.hops.lookup("evt_w1_parent"); !ok {
		t.Fatalf("parent older than old 10k window not warmed after restart (warm=%s ring=%d)", warmDur, len(srv2.hops.byID))
	}
	t.Logf("hop warm duration for %d messages: %s (ring entries=%d, cap=%d)", info.State.Msgs, warmDur, len(srv2.hops.byID), srv2.hops.cap)

	op2 := client.New(ts2.URL, "tok-board-operator", 5*time.Second)
	childAck, err := op2.PublishEvent(ctx, &bus.Envelope{
		ID: "evt_w1_child", ParentID: "evt_w1_parent", Team: "hop-team", ToTeam: "hop-team", WS: "web_ui", From: "pi_child",
		Kind: bus.KindRequest, Hop: 0, MaxHops: 64, Summary: "child", Delivery: bus.DeliveryQueue,
	})
	if err != nil {
		t.Fatalf("publish child: %v", err)
	}
	raw, err := srv2.stream.GetMsg(ctx, childAck.Seq)
	if err != nil {
		t.Fatalf("get child: %v", err)
	}
	var child bus.Envelope
	if err := json.Unmarshal(raw.Data, &child); err != nil {
		t.Fatalf("decode child: %v", err)
	}
	if child.Hop != 2 || child.MaxHops != 4 {
		t.Fatalf("child hop after restart = (%d,%d), want (2,4)", child.Hop, child.MaxHops)
	}

	// Runner dedup reload after a graceful restart: a second bridge hub durable replays
	// the stream from start; the second runner must observe the reloaded dedup entry and skip the child.
	marker := filepath.Join(t.TempDir(), "ran.txt")
	makeCfg := func(bridgeURL string) runner.Config {
		return runner.Config{
			BridgeURL: bridgeURL, Token: "tok-frontend-agent", Team: "frontend-squad", WS: "web_ui", Agent: "pi_fe",
			Command:   []string{"sh", "-c", fmt.Sprintf("echo ran >> %q", marker)},
			WakeKinds: []string{bus.KindRequest}, MaxConcurrency: 1, MaxRetries: 3,
			DeterministicExitCode: 2, HTTPTimeout: 2 * time.Second,
			RunTimeout: 5 * time.Second,
			DedupFile:  filepath.Join(t.TempDir(), "w1-dedup.jsonl"), DedupLimit: 100,
		}
	}
	startRunner := func(cfg runner.Config, out *logSink) (func(), *runner.DedupStore) {
		dedup, err := runner.OpenDedupStore(cfg.DedupFile, cfg.DedupLimit)
		if err != nil {
			t.Fatalf("open dedup: %v", err)
		}
		r, err := runner.New(cfg, dedup, out)
		if err != nil {
			_ = dedup.Close()
			t.Fatalf("new runner: %v", err)
		}
		rctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = r.Run(rctx)
		}()
		stop := func() {
			cancel()
			<-done
			if err := dedup.Close(); err != nil {
				t.Errorf("close dedup: %v", err)
			}
		}
		t.Cleanup(stop)
		return stop, dedup
	}
	hubConnected := func(h *hub) int {
		rec := httptest.NewRecorder()
		h.serveStats(rec, httptest.NewRequest("GET", "/hub/stats", nil))
		var st struct {
			Connected int `json:"connected"`
		}
		_ = json.Unmarshal(rec.Body.Bytes(), &st)
		return st.Connected
	}
	cfg1 := makeCfg(ts2.URL)
	cfg1.DedupFile = filepath.Join(t.TempDir(), "w1-dedup.jsonl")
	stop1, dedup1 := startRunner(cfg1, newLogSink())
	testutil.WaitUntil(t, 10*time.Second, "runner 1 connected to hub", func() bool {
		return hubConnected(srv2.hub) == 1
	})
	if _, err := op2.PublishEvent(ctx, &bus.Envelope{
		ID: "evt_w1_dedup", Team: "frontend-squad", ToTeam: "frontend-squad", WS: "web_ui", From: "pi_fe",
		Kind: bus.KindRequest, Summary: "dedup restart", Delivery: bus.DeliveryQueue,
	}); err != nil {
		t.Fatalf("publish dedup event: %v", err)
	}
	testutil.WaitUntil(t, 15*time.Second, "runner child execution", func() bool {
		b, err := os.ReadFile(marker)
		return err == nil && strings.Contains(string(b), "ran")
	})
	// The child writes the marker before the runner records the ID as done (it reports its
	// state to the bridge in between), and stopping earlier would lose the dedup entry. Stop only
	// once the ID is recorded: Close flushes what is recorded to the dedup file.
	testutil.WaitUntil(t, 15*time.Second, "runner 1 recorded the child as done", func() bool {
		return dedup1.Has("evt_w1_dedup")
	})
	stop1()
	if err := os.Remove(marker); err != nil && !os.IsNotExist(err) {
		t.Fatalf("reset marker: %v", err)
	}
	ts2.Close()

	hubDir3 := t.TempDir()
	ts3, srv3 := startBridgeTestServer(t, testBridgeOpts{
		natsURL:  natsURL,
		connName: "bridge-w1-replay",
		hubConfig: &hubConfig{
			ledgerPath:     filepath.Join(hubDir3, "ledger.log"),
			checkpointPath: filepath.Join(hubDir3, "checkpoint.json"),
			durable:        "w1-retention-replay",
			ackWait:        300 * time.Millisecond,
		},
	})
	cfg2 := makeCfg(ts3.URL)
	cfg2.DedupFile = cfg1.DedupFile
	out2 := newLogSink()
	stop2, _ := startRunner(cfg2, out2)
	testutil.WaitUntil(t, 15*time.Second, "runner dedup reload hit", func() bool {
		return out2.Contains("dedup_hit")
	})
	testutil.WaitUntil(t, 5*time.Second, "dedup-hit hub ack", func() bool {
		return srv3.hub.ackedQ.Load() >= 1
	})
	stop2()
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("second runner executed the child for a reloaded dedup ID (err=%v)", err)
	}
}
