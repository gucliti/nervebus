package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func serveMetricsReq(handler http.Handler, method, path, remoteAddr, token string, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, nil)
	req.RemoteAddr = remoteAddr
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestMetricsAuthAndCORS(t *testing.T) {
	t.Parallel()
	natsURL := testutil.StartNATS(t)
	ctx := context.Background()
	nc, js, stream, err := bus.ConnectAndEnsureStream(ctx, natsURL, "metrics-auth-test")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer nc.Close()
	pres, err := bus.EnsurePresenceStream(ctx, js)
	if err != nil {
		t.Fatalf("ensure presence: %v", err)
	}

	auth := newAuthStore(map[string]Principal{
		"tok_op":    {Token: "tok_op", Name: "human_op", Role: RoleOperator, AllowedWorkspaces: []string{"*"}},
		"tok_agent": {Token: "tok_agent", Name: "pi_a", Team: "team-a", Role: RoleAgent, AllowedWorkspaces: []string{"ws_a"}},
	})
	srv := &Server{nc: nc, js: js, stream: stream, presence: presenceState{stream: pres}, auth: auth, shutdownCtx: ctx, metrics: newBridgeMetrics()}
	h := srv.newHandler([]string{"http://127.0.0.1:5173"})

	// Auth-file mode: 401/403/200 and no loopback bypass.
	for _, tc := range []struct {
		name, method, path, remote, tok string
		want                            int
	}{
		{"missing", http.MethodGet, "/metrics", "127.0.0.1:9999", "", http.StatusUnauthorized},
		{"bad", http.MethodGet, "/metrics", "127.0.0.1:9999", "tok_bad", http.StatusUnauthorized},
		{"agent", http.MethodGet, "/metrics", "127.0.0.1:9999", "tok_agent", http.StatusForbidden},
		{"operator", http.MethodGet, "/metrics", "192.0.2.1:9999", "tok_op", http.StatusOK},
		{"options", http.MethodOptions, "/metrics", "127.0.0.1:9999", "tok_op", http.StatusMethodNotAllowed},
		{"post", http.MethodPost, "/metrics", "127.0.0.1:9999", "tok_op", http.StatusMethodNotAllowed},
		{"subpath", http.MethodGet, "/metrics/x", "127.0.0.1:9999", "tok_op", http.StatusNotFound},
	} {
		rec := serveMetricsReq(h, tc.method, tc.path, tc.remote, tc.tok, map[string]string{"Origin": "http://127.0.0.1:5173"})
		if rec.Code != tc.want {
			t.Fatalf("%s: status=%d want=%d body=%s", tc.name, rec.Code, tc.want, rec.Body.String())
		}
		if acao := rec.Header().Get("Access-Control-Allow-Origin"); acao != "" {
			t.Fatalf("%s: unexpected CORS header %q on /metrics", tc.name, acao)
		}
	}

	// Verify content-type, cache-control, and pre-emitted zero counters.
	rec := serveMetricsReq(h, http.MethodGet, "/metrics", "192.0.2.1:9", "tok_op", nil)
	if ct := rec.Header().Get("Content-Type"); ct != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("unexpected Content-Type: %q", ct)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("unexpected Cache-Control: %q", cc)
	}
	body := rec.Body.String()
	for _, want := range []string{
		`nervebus_build_info{bridge_version="`,
		`nervebus_advisory_capture_up 0`,
		`nervebus_stream_up{stream="agents"} 1`,
		`nervebus_stream_up{stream="presence"} 1`,
		`nervebus_max_deliveries_total{consumer_kind="team"} 0`,
		`nervebus_max_deliveries_total{consumer_kind="agent"} 0`,
		`nervebus_max_deliveries_total{consumer_kind="unknown"} 0`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %q in /metrics output:\n%s", want, body)
		}
	}

	// --no-auth loopback matrix with spoofed XFF/X-Real-IP ignored.
	noAuthSrv := &Server{nc: nc, js: js, stream: stream, presence: presenceState{stream: pres}, auth: NewDisabledAuth(), shutdownCtx: ctx, metrics: newBridgeMetrics()}
	noAuthH := noAuthSrv.newHandler([]string{"*"})
	for _, tc := range []struct {
		remote string
		hdrs   map[string]string
		want   int
	}{
		{"127.0.0.1:4321", nil, http.StatusOK},
		{"[::1]:4321", nil, http.StatusOK},
		{"[::ffff:127.0.0.1]:4321", nil, http.StatusOK},
		{"192.0.2.1:4321", map[string]string{"X-Forwarded-For": "127.0.0.1", "X-Real-IP": "127.0.0.1"}, http.StatusForbidden},
		{"", nil, http.StatusForbidden},
		{"not-an-addr", nil, http.StatusForbidden},
	} {
		r := serveMetricsReq(noAuthH, http.MethodGet, "/metrics", tc.remote, "", tc.hdrs)
		if r.Code != tc.want {
			t.Fatalf("no-auth remote=%q hdrs=%v: got %d want %d", tc.remote, tc.hdrs, r.Code, tc.want)
		}
	}

	// Label escaping check.
	if got := escapePromLabel("v1\"a\\b\nc"); got != `v1\"a\\b\nc` {
		t.Fatalf("unexpected escaped label: %q", got)
	}

	// Delete AGENTS_PRESENCE -> /metrics returns 200 with presence up=0 and does NOT recreate it.
	if err := js.DeleteStream(ctx, bus.PresenceStreamName); err != nil {
		t.Fatalf("delete presence stream: %v", err)
	}
	rec = serveMetricsReq(h, http.MethodGet, "/metrics", "192.0.2.1:9", "tok_op", nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `nervebus_stream_up{stream="presence"} 0`) {
		t.Fatalf("expected 200 with presence up=0, got %d:\n%s", rec.Code, rec.Body.String())
	}
	if _, err := js.Stream(ctx, bus.PresenceStreamName); err == nil {
		t.Fatal("GET /metrics must NOT recreate deleted AGENTS_PRESENCE stream")
	}

	// NATS down fast path -> 200 with agents up=0 and advisory_capture_up 0.
	nc.Close()
	rec = serveMetricsReq(h, http.MethodGet, "/metrics", "192.0.2.1:9", "tok_op", nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `nervebus_stream_up{stream="agents"} 0`) {
		t.Fatalf("expected 200 with agents up=0 when NATS closed, got %d:\n%s", rec.Code, rec.Body.String())
	}
}

func TestAdvisoryParsingAndRace(t *testing.T) {
	t.Parallel()
	m := newBridgeMetrics()
	oversized := strings.Repeat("x", maxAdvisoryBytes+1)
	inputs := []string{
		`{"type":"io.nats.jetstream.advisory.v1.max_deliver","stream":"AGENTS_STREAM","consumer":"inb_6_team-a_worker","stream_seq":1,"deliveries":5}`,
		`{"type":"io.nats.jetstream.advisory.v1.max_deliver","stream":"AGENTS_STREAM","consumer":"agt_4_ws_a_pi_a","stream_seq":2,"deliveries":5}`,
		`{"type":"io.nats.jetstream.advisory.v1.max_deliver","stream":"AGENTS_STREAM","consumer":"custom_cons","stream_seq":3,"deliveries":5}`,
		`{"type":"io.nats.jetstream.advisory.v1.max_deliver","stream":"AGENTS_STREAM","consumer":"inb_bad","stream_seq":4,"deliveries":5}`,
		`{"type":"io.nats.jetstream.advisory.v1.terminated","stream":"AGENTS_STREAM","consumer":"inb_6_team-a_worker"}`,
		`{"type":"io.nats.jetstream.advisory.v1.max_deliver","stream":"OTHER_STREAM","consumer":"inb_6_team-a_worker"}`,
		`{bad json`,
		oversized,
	}

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, raw := range inputs {
				m.handleAdvisory(&nats.Msg{Data: []byte(raw)})
			}
		}()
	}
	wg.Wait()

	if got := m.teamMaxDeliveries.Load(); got != 4 {
		t.Fatalf("team=%d want=4", got)
	}
	if got := m.agentMaxDeliveries.Load(); got != 4 {
		t.Fatalf("agent=%d want=4", got)
	}
	if got := m.unknownMaxDeliveries.Load(); got != 8 {
		t.Fatalf("unknown=%d want=8", got)
	}
}

func TestAdvisoryQueueAndNginx(t *testing.T) {
	t.Parallel()
	natsURL := testutil.StartNATS(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	nc1, js, stream, err := bus.ConnectAndEnsureStream(ctx, natsURL, "adv-r1")
	if err != nil {
		t.Fatalf("nc1: %v", err)
	}
	defer nc1.Close()
	nc2, err := nats.Connect(natsURL, nats.Name("adv-r2"))
	if err != nil {
		t.Fatalf("nc2: %v", err)
	}
	defer nc2.Close()

	m1, m2 := newBridgeMetrics(), newBridgeMetrics()
	if err := m1.startAdvisoryCapture(ctx, nc1); err != nil {
		t.Fatalf("m1 start: %v", err)
	}
	if err := m2.startAdvisoryCapture(ctx, nc2); err != nil {
		t.Fatalf("m2 start: %v", err)
	}
	if m1.captureUp(nc1) != 1 || m2.captureUp(nc2) != 1 {
		t.Fatal("expected captureUp=1 on both replicas")
	}

	// Real JetStream MaxDeliver=1 exhaustion on local NATS 2.15.
	if _, err := js.Publish(ctx, "agents.inbox.team-a.request", []byte(`{"id":"evt_md_1"}`)); err != nil {
		t.Fatalf("publish: %v", err)
	}
	cons, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable:       "inb_6_team-a_exhaust",
		AckPolicy:     jetstream.AckExplicitPolicy,
		FilterSubject: "agents.inbox.team-a.>",
		MaxDeliver:    1,
		AckWait:       100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("create consumer: %v", err)
	}
	batch, err := cons.Fetch(1, jetstream.FetchMaxWait(time.Second))
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	for msg := range batch.Messages() {
		_ = msg.Nak()
	}
	// Trigger JetStream redelivery check on pull consumer so MAX_DELIVERIES advisory fires promptly.
	if b2, ferr := cons.Fetch(1, jetstream.FetchMaxWait(300*time.Millisecond)); ferr == nil {
		for range b2.Messages() {
		}
	}

	// Exactly one replica receives the single MaxDeliver advisory.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if m1.teamMaxDeliveries.Load()+m2.teamMaxDeliveries.Load() >= 1 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	// Let any accidental duplicate settle briefly.
	time.Sleep(150 * time.Millisecond)
	total := m1.teamMaxDeliveries.Load() + m2.teamMaxDeliveries.Load()
	if total != 1 {
		t.Fatalf("expected exactly 1 team MaxDeliver advisory across 2 replicas, got %d (m1=%d m2=%d)",
			total, m1.teamMaxDeliveries.Load(), m2.teamMaxDeliveries.Load())
	}

	// Graceful Drain completes promptly without hanging.
	done := make(chan error, 1)
	go func() { done <- nc1.Drain() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("nc1.Drain error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("nc1.Drain timed out")
	}

	// Verify nginx.conf blocks /metrics with 404.
	nginxRaw, err := os.ReadFile(filepath.Join("..", "..", "web", "nginx.conf"))
	if err != nil {
		t.Fatalf("read nginx.conf: %v", err)
	}
	cfg := string(nginxRaw)
	if !strings.Contains(cfg, "location ^~ /metrics") || !strings.Contains(cfg, "return 404;") {
		t.Fatalf("nginx.conf must block /metrics with return 404:\n%s", cfg)
	}
}
