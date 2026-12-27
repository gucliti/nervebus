package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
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

	auth := newAuthStore(map[string]Principal{
		"tok_op":    {Token: "tok_op", Name: "human_op", Role: RoleOperator, AllowedWorkspaces: []string{"*"}},
		"tok_agent": {Token: "tok_agent", Name: "pi_a", Team: "team-a", Role: RoleAgent, AllowedWorkspaces: []string{"ws_a"}},
	})
	srv := &Server{nc: nc, js: js, stream: stream, auth: auth, shutdownCtx: ctx, metrics: newBridgeMetrics()}
	h := srv.newHandler([]string{"http://127.0.0.1:5173"})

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
		`nervebus_stream_up{stream="agents"} 1`,
		`# HELP nervebus_ordered_consumers_inflight Ephemeral OrderedConsumers held by the shared SSE reader and ephemeral scans.`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %q in /metrics output:\n%s", want, body)
		}
	}
	for _, gone := range []string{"nervebus_advisory_capture_up", "nervebus_max_deliveries_total", `stream="presence"`} {
		if strings.Contains(body, gone) {
			t.Fatalf("removed metric %q still emitted:\n%s", gone, body)
		}
	}

	// --no-auth loopback matrix with spoofed XFF/X-Real-IP ignored.
	noAuthSrv := &Server{nc: nc, js: js, stream: stream, auth: NewDisabledAuth(), shutdownCtx: ctx, metrics: newBridgeMetrics()}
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

	if got := escapePromLabel("v1\"a\\b\nc"); got != `v1\"a\\b\nc` {
		t.Fatalf("unexpected escaped label: %q", got)
	}

	nc.Close()
	rec = serveMetricsReq(h, http.MethodGet, "/metrics", "192.0.2.1:9", "tok_op", nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `nervebus_stream_up{stream="agents"} 0`) {
		t.Fatalf("expected 200 with agents up=0 when NATS closed, got %d:\n%s", rec.Code, rec.Body.String())
	}

	nginxRaw, err := os.ReadFile(filepath.Join("..", "..", "web", "nginx.conf"))
	if err != nil {
		t.Fatalf("read nginx.conf: %v", err)
	}
	if cfg := string(nginxRaw); !strings.Contains(cfg, "location ^~ /metrics") || !strings.Contains(cfg, "return 404;") {
		t.Fatalf("nginx.conf must block /metrics with return 404:\n%s", cfg)
	}
}
