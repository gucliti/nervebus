package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
	"github.com/gucliti/nervebus/internal/testutil"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type restartableBridge struct {
	t        *testing.T
	url      string // stable across restarts: the proxy's address
	proxy    *switchProxy
	natsURL  string
	authFile string
	ledger   string
	ckpt     string
	durable  string
	proc     *testutil.BridgeProc
}

func startRestartableBridge(t *testing.T, natsURL string, dir string) *restartableBridge {
	t.Helper()
	b := &restartableBridge{
		t: t, proxy: newSwitchProxy(t), natsURL: natsURL,
		authFile: filepath.Join(testutil.RepoRoot(), "auth.example.json"),
		ledger:   filepath.Join(dir, "ledger.log"), ckpt: filepath.Join(dir, "checkpoint.json"),
		durable: "hub-v2-reconnect",
	}
	b.url = "http://" + b.proxy.Addr()
	b.start()
	return b
}

func (b *restartableBridge) start() {
	b.t.Helper()
	b.proc = testutil.StartBridge(b.t,
		"-nats", b.natsURL, "-auth-file", b.authFile,
		"-hub-ledger", b.ledger, "-hub-checkpoint", b.ckpt, "-hub-durable", b.durable)
	b.proxy.Switch(b.proc.Addr)
}

func (b *restartableBridge) restartBridge() {
	b.t.Helper()
	b.proc.Stop()
	b.start()
}

// switchProxy is a TCP forwarder with a stable address whose target can change, so a bridge
// that restarts on a new ephemeral port keeps the URL its clients were given. Switching
// closes every open connection, as a restarting bridge would.
type switchProxy struct {
	ln     net.Listener
	mu     sync.Mutex
	target string
	conns  map[net.Conn]struct{}
	wg     sync.WaitGroup
}

func newSwitchProxy(t *testing.T) *switchProxy {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &switchProxy{ln: ln, conns: map[net.Conn]struct{}{}}
	p.wg.Add(1)
	go p.accept()
	t.Cleanup(p.close)
	return p
}

func (p *switchProxy) Addr() string { return p.ln.Addr().String() }

// Switch points the proxy at target and drops the connections made to the old one.
func (p *switchProxy) Switch(target string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.target = target
	for c := range p.conns {
		_ = c.Close()
	}
}

func (p *switchProxy) close() {
	_ = p.ln.Close()
	p.mu.Lock()
	for c := range p.conns {
		_ = c.Close()
	}
	p.mu.Unlock()
	p.wg.Wait()
}

func (p *switchProxy) accept() {
	defer p.wg.Done()
	for {
		in, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		target := p.target
		p.mu.Unlock()
		out, err := net.Dial("tcp", target)
		if err != nil {
			_ = in.Close()
			continue
		}
		p.mu.Lock()
		p.conns[in], p.conns[out] = struct{}{}, struct{}{}
		p.mu.Unlock()
		p.wg.Add(2)
		go p.pipe(in, out)
		go p.pipe(out, in)
	}
}

func (p *switchProxy) pipe(dst, src net.Conn) {
	defer p.wg.Done()
	_, _ = io.Copy(dst, src)
	_ = dst.Close()
	_ = src.Close()
	p.mu.Lock()
	delete(p.conns, dst)
	delete(p.conns, src)
	p.mu.Unlock()
}

func hubStats(t *testing.T, bridgeURL, token string) map[string]any {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, bridgeURL+"/hub/stats", nil)
	if err != nil {
		t.Fatalf("hub stats request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("hub stats: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("hub stats status %d", resp.StatusCode)
	}
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode hub stats: %v", err)
	}
	return out
}

func newHubV2Config(t *testing.T, bridgeURL, script, dedupPath string) Config {
	t.Helper()
	cfg := testRunnerConfig(t, bridgeURL, "hub-v2", script)
	cfg.Team, cfg.WS, cfg.Agent = "", "", ""
	cfg.DedupFile = dedupPath
	if _, err := ResolveIdentity(context.Background(), client.New(cfg.BridgeURL, cfg.Token, 3*time.Second), &cfg); err != nil {
		t.Fatalf("ResolveIdentity hub: %v", err)
	}
	return cfg
}

func TestRunnerHubV2(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	st := startIsolatedStack(t,
		"-hub-ledger", filepath.Join(dir, "ledger.log"),
		"-hub-checkpoint", filepath.Join(dir, "checkpoint.json"),
		"-hub-durable", "hub-v2-runner",
	)
	outFile := filepath.Join(t.TempDir(), "ran.txt")
	script := writeScript(t, fmt.Sprintf(`echo "$MSGBUS_EVENT_ID" >> %q`, outFile))
	cfg := newHubV2Config(t, st.bridgeURL, script, filepath.Join(t.TempDir(), "hub-v2-dedup.jsonl"))
	stop := startRunnerBG(t, cfg)
	defer stop()

	waitHubConnected(t, st.bridgeURL, cfg.Token, 1)

	postEvent(t, st.bridgeURL, "tok-board-operator",
		`{"id":"evt_v2_q1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","summary":"queue","delivery":"queue"}`)
	postEvent(t, st.bridgeURL, "tok-board-operator",
		`{"id":"evt_v2_d1","team":"frontend-squad","to_team":"platform-team","to_ws":"core_api","to":"pi_api","ws":"web_ui","from":"pi_fe","kind":"request","summary":"direct","delivery":"direct"}`)
	postEvent(t, st.bridgeURL, "tok-board-operator",
		`{"id":"evt_v2_b1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"human_ops","kind":"request","summary":"broadcast","delivery":"broadcast"}`)

	lines := waitFileLines(t, outFile, 3, 10*time.Second)
	got := strings.Join(lines, ",")
	for _, id := range []string{"evt_v2_q1", "evt_v2_d1", "evt_v2_b1"} {
		if !strings.Contains(got, id) {
			t.Fatalf("runner did not execute %s via hub: %v", id, lines)
		}
	}
	waitHubAcked(t, st.bridgeURL, cfg.Token, 1, 1)

	// No legacy per-agent consumer was created: the hub stream is the only delivery path.
	nc, err := nats.Connect(st.natsURL)
	if err != nil {
		t.Fatalf("nats connect: %v", err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	stream, err := js.Stream(context.Background(), bus.StreamName)
	if err != nil {
		t.Fatalf("stream: %v", err)
	}
	var durables []string
	for c := range stream.ListConsumers(context.Background()).Info() {
		if c.Config.Durable != "" {
			durables = append(durables, c.Config.Durable)
		}
	}
	if len(durables) != 1 || durables[0] != "hub-v2-runner" {
		t.Fatalf("durable consumers = %v, want only the hub consumer (no dir_/bct_/inb_)", durables)
	}
	stop()
}

func TestHubV2Reconnect(t *testing.T) {
	t.Parallel()
	natsURL := testutil.StartNATS(t)
	b := startRestartableBridge(t, natsURL, t.TempDir())
	outFile := filepath.Join(t.TempDir(), "ran.txt")
	script := writeScript(t, fmt.Sprintf(`echo "$MSGBUS_EVENT_ID" >> %q`, outFile))
	cfg := newHubV2Config(t, b.url, script, filepath.Join(t.TempDir(), "hub-v2-reconnect-dedup.jsonl"))
	stop := startRunnerBG(t, cfg)
	defer stop()

	waitHubConnected(t, cfg.BridgeURL, cfg.Token, 1)
	postEvent(t, cfg.BridgeURL, "tok-board-operator",
		`{"id":"evt_v2_r1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","summary":"one","delivery":"queue"}`)
	waitFileLines(t, outFile, 1, 10*time.Second)
	waitHubAcked(t, cfg.BridgeURL, cfg.Token, 1, 0)

	b.restartBridge()
	testutil.WaitUntil(t, 15*time.Second, "runner reconnected after bridge restart", func() bool {
		return hubStats(t, cfg.BridgeURL, "tok-platform-agent")["connected"].(float64) == 1
	})
	postEvent(t, cfg.BridgeURL, "tok-board-operator",
		`{"id":"evt_v2_r2","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","summary":"two","delivery":"queue"}`)
	lines := waitFileLines(t, outFile, 2, 10*time.Second)
	if strings.Join(lines, ",") != "evt_v2_r1,evt_v2_r2" {
		t.Fatalf("executed events after reconnect = %v", lines)
	}
}

func TestRunnerHubAckBatch(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var calls int
	var got []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/hub/ack" {
			http.NotFound(w, r)
			return
		}
		var ids []string
		if err := json.NewDecoder(r.Body).Decode(&ids); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		calls++
		got = append(got, ids...)
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(ids)
	}))
	defer srv.Close()
	r := &Runner{cfg: Config{}, client: client.New(srv.URL, "", 2*time.Second), logOut: io.Discard}
	stop := r.startHubAckLoop()
	r.queueHubAck("evt_batch_a")
	r.queueHubAck("evt_batch_b")
	r.queueHubAck("evt_batch_c")
	testutil.WaitUntil(t, 2*time.Second, "batched hub ack", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return calls >= 1 && len(got) == 3
	})
	stop()
	mu.Lock()
	defer mu.Unlock()
	if calls != 1 {
		t.Fatalf("hub ack calls = %d, want one batch", calls)
	}
}

func TestHubV2Dedup(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	st := startIsolatedStack(t,
		"-hub-ledger", filepath.Join(dir, "ledger.log"),
		"-hub-checkpoint", filepath.Join(dir, "checkpoint.json"),
		"-hub-durable", "hub-v2-dedup",
	)
	dedupPath := filepath.Join(t.TempDir(), "hub-v2-dedup.jsonl")
	pre, err := OpenDedupStore(dedupPath, 100)
	if err != nil {
		t.Fatalf("open pre dedup: %v", err)
	}
	if err := pre.MarkDone("evt_v2_dedup"); err != nil {
		t.Fatalf("mark pre dedup: %v", err)
	}
	if err := pre.Close(); err != nil {
		t.Fatalf("close pre dedup: %v", err)
	}
	marker := filepath.Join(t.TempDir(), "should-not-run.txt")
	script := writeScript(t, fmt.Sprintf(`echo ran >> %q`, marker))
	cfg := newHubV2Config(t, st.bridgeURL, script, dedupPath)
	stop := startRunnerBG(t, cfg)
	defer stop()
	waitHubConnected(t, st.bridgeURL, cfg.Token, 1)
	postEvent(t, st.bridgeURL, "tok-board-operator",
		`{"id":"evt_v2_dedup","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","summary":"dedup","delivery":"queue"}`)
	waitHubAcked(t, st.bridgeURL, cfg.Token, 1, 0)
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("child ran for a reloaded dedup ID (err=%v)", err)
	}
}

func TestSkipOwnEcho(t *testing.T) {
	t.Parallel()
	self := Config{Team: "frontend-squad", WS: "web_ui", Agent: "pi_fe"}
	item := func(team, ws, from string) api.DeliveryItem {
		raw, err := json.Marshal(bus.Envelope{ID: "evt_own_1", Team: team, WS: ws, From: from, Kind: bus.KindRequest})
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		return api.DeliveryItem{AckToken: "ack_own_1", Envelope: raw}
	}
	cases := []struct {
		name     string
		kind     string
		it       api.DeliveryItem
		wantSkip bool
		wantDone bool // recorded in the dedup store
	}{
		{"own direct is acked, skipped and recorded", "d", item("frontend-squad", "web_ui", "pi_fe"), true, true},
		{"own broadcast is acked and skipped, not recorded", "b", item("frontend-squad", "web_ui", "pi_fe"), true, false},
		{"own queue still runs", "q", item("frontend-squad", "web_ui", "pi_fe"), false, false},
		{"peer direct still runs", "d", item("frontend-squad", "web_ui", "pi_other"), false, false},
		{"peer broadcast still runs", "b", item("frontend-squad", "web_ui", "pi_other"), false, false},
		{"same name other ws does not match", "d", item("frontend-squad", "other_ws", "pi_fe"), false, false},
		{"same name other team does not match", "d", item("platform-team", "web_ui", "pi_fe"), false, false},
		{"malformed envelope is not skipped", "d", api.DeliveryItem{AckToken: "ack_bad", Envelope: json.RawMessage(`{`)}, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dedup, err := OpenDedupStore(filepath.Join(t.TempDir(), "d.jsonl"), 100)
			if err != nil {
				t.Fatalf("open dedup: %v", err)
			}
			defer func() { _ = dedup.Close() }()
			r := &Runner{cfg: self, dedup: dedup, logOut: io.Discard}
			if got := r.skipOwnEcho(tc.kind, tc.it); got != tc.wantSkip {
				t.Fatalf("skipOwnEcho = %v, want %v", got, tc.wantSkip)
			}
			r.hubAckMu.Lock()
			acks := append([]string(nil), r.hubAckPending...)
			r.hubAckMu.Unlock()
			if tc.wantSkip && (len(acks) != 1 || acks[0] != tc.it.AckToken) {
				t.Fatalf("acks = %v, want [%s]", acks, tc.it.AckToken)
			}
			if !tc.wantSkip && len(acks) != 0 {
				t.Fatalf("unexpected acks %v for a frame that must run", acks)
			}
			if got := dedup.Has("evt_own_1"); got != tc.wantDone {
				t.Fatalf("dedup.Has = %v, want %v", got, tc.wantDone)
			}
		})
	}
}

// TestOwnEchoNoDedup: without a dedup store an own direct is still acked and skipped.
func TestOwnEchoNoDedup(t *testing.T) {
	t.Parallel()
	r := &Runner{cfg: Config{Team: "t", WS: "w", Agent: "a"}, logOut: io.Discard}
	raw, _ := json.Marshal(bus.Envelope{ID: "evt_nd", Team: "t", WS: "w", From: "a", Kind: bus.KindRequest})
	if !r.skipOwnEcho("d", api.DeliveryItem{AckToken: "k", Envelope: raw}) {
		t.Fatal("own direct must be skipped even without a dedup store")
	}
}
