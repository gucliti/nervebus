package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

func scrapeMetrics(t *testing.T, baseURL, token string) string {
	t.Helper()
	resp := doJSONReq(t, http.MethodGet, baseURL+"/metrics", token, "")
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/metrics = %d", resp.StatusCode)
	}
	b := make([]byte, 1<<20)
	n, _ := resp.Body.Read(b)
	return string(b[:n])
}

func TestMetricsREDCounters(t *testing.T) {
	t.Parallel()
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})
	base := ts.URL
	expectStatus(t, http.MethodGet, base+"/api/whoami", "tok-frontend-agent", "", http.StatusOK)
	expectStatus(t, http.MethodGet, base+"/api/whoami", "", "", http.StatusUnauthorized)
	expectStatus(t, http.MethodPost, base+"/api/reviews/d_probe/approve", "tok-frontend-agent", `{}`, http.StatusForbidden)
	expectStatus(t, http.MethodGet, base+"/api/no_such_route", "", "", http.StatusNotFound)
	expectStatus(t, http.MethodGet, base+"/api/events", "", "", http.StatusMethodNotAllowed)
	expectStatus(t, http.MethodGet, base+"/healthz", "", "", http.StatusOK)

	// Two scrapes must not count /metrics traffic.
	out1 := scrapeMetrics(t, base, "tok-board-operator")
	out2 := scrapeMetrics(t, base, "tok-board-operator")
	if strings.Contains(out1, `route="GET /api/no_such_route"`) || strings.Contains(out1, "no_such_route") {
		t.Fatalf("raw path leaked into labels:\n%s", out1)
	}
	for _, want := range []string{
		`nervebus_http_requests_total{route="GET /api/whoami",code="200"} `,
		`nervebus_http_requests_total{route="GET /api/whoami",code="401"} `,
		`nervebus_http_requests_total{route="POST /api/reviews/{draftId}/approve",code="403"} `,
		`nervebus_http_requests_total{route="unmatched",code="404"} `,
		`nervebus_http_requests_total{route="method_not_allowed",code="405"} `,
		`nervebus_http_requests_total{route="GET /healthz",code="200"}`,
	} {
		if !strings.Contains(out1, want) {
			t.Fatalf("missing %q in:\n%s", want, out1)
		}
	}
	if strings.Contains(out2, `route="/metrics"`) || strings.Contains(out2, `route="GET /metrics"`) {
		t.Fatal("/metrics self-scrape must be excluded")
	}
	// Histogram keeps fast routes but excludes stream/healthz.
	if !strings.Contains(out2, `nervebus_http_request_duration_seconds_count{route="GET /api/whoami"}`) {
		t.Fatalf("whoami missing from histogram:\n%s", out2)
	}
	for _, excl := range []string{"GET /api/stream", "GET /healthz"} {
		if strings.Contains(out2, `nervebus_http_request_duration_seconds_count{route="`+excl+`"}`) {
			t.Fatalf("%s must be excluded from histogram", excl)
		}
	}
	// Nil-safe on a zero Server.
	(&Server{}).metrics.observeHTTP("GET /x", 200, time.Millisecond)
	if srv.metrics == nil {
		t.Fatal("expected metrics")
	}
}

func TestMetricsSSEThroughRecorder(t *testing.T) {
	t.Parallel()
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})
	resp, br, _ := openSSE(t, ts.URL, "tok-board-operator")
	defer resp.Body.Close()
	if !publishSSERequest(t, srv.js, br, "evt_metric_sse") {
		t.Fatal("SSE event not delivered through statusRecorder")
	}
}

func TestPromLabelEscape(t *testing.T) {
	t.Parallel()
	m := &bridgeMetrics{}
	route := `GET /a"b\c`
	m.observeHTTP(route, http.StatusOK, time.Millisecond)
	var b strings.Builder
	m.http.writeProm(&b)
	out := b.String()
	want := `nervebus_http_requests_total{route="GET /a\"b\\c",code="200"} 1`
	if !strings.Contains(out, want) {
		t.Fatalf("label must be escaped exactly once; want %q in:\n%s", want, out)
	}
	if strings.Contains(out, `a\\\"b`) { // escaped twice, e.g. a\\\"b
		t.Fatalf("label double-escaped:\n%s", out)
	}
	if !strings.Contains(out, `nervebus_http_request_duration_seconds_count{route="GET /a\"b\\c"} 1`) {
		t.Fatalf("histogram label mismatch:\n%s", out)
	}
}

func consumerInfo(durable string, pending uint64, ackPending, redelivered int) *jetstream.ConsumerInfo {
	return &jetstream.ConsumerInfo{
		Config:         jetstream.ConsumerConfig{Durable: durable},
		NumPending:     pending,
		NumAckPending:  ackPending,
		NumRedelivered: redelivered,
	}
}

func TestConsumerLagWriter(t *testing.T) {
	t.Parallel()
	var b strings.Builder
	writeConsumerMetrics(&b, nil, false)
	if out := b.String(); !strings.Contains(out, "nervebus_consumer_metrics_up 0") || strings.Contains(out, "nervebus_consumer_pending{") {
		t.Fatalf("unavailable must emit up=0 only:\n%s", out)
	}

	b.Reset()
	writeConsumerMetrics(&b, nil, true)
	if out := b.String(); !strings.Contains(out, "nervebus_consumer_metrics_up 1") || strings.Contains(out, "{consumer=") {
		t.Fatalf("zero consumers: up=1 and no lag lines:\n%s", out)
	}

	b.Reset()
	odd := `hub_a"b\c`
	writeConsumerMetrics(&b, []*jetstream.ConsumerInfo{
		consumerInfo("hub_zed", 3, 2, 1),
		consumerInfo("hub_alpha", 7, 0, 0),
		{Config: jetstream.ConsumerConfig{}, NumPending: 99}, // ephemeral: skipped
		consumerInfo(odd, 1, 1, 1),
	}, true)
	out := b.String()
	for _, want := range []string{
		`nervebus_consumer_pending{consumer="hub_zed"} 3`,
		`nervebus_consumer_ack_pending{consumer="hub_zed"} 2`,
		`nervebus_consumer_redelivered{consumer="hub_zed"} 1`,
		`nervebus_consumer_pending{consumer="hub_alpha"} 7`,
		`nervebus_consumer_pending{consumer="hub_a\"b\\c"} 1`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in:\n%s", want, out)
		}
	}
	if strings.Contains(out, `kind=`) || strings.Contains(out, `owner=`) {
		t.Fatalf("legacy kind/owner labels must not be emitted:\n%s", out)
	}
	if strings.Contains(out, "99") {
		t.Fatalf("ephemeral consumer leaked:\n%s", out)
	}
	if strings.Index(out, `consumer="hub_alpha"`) > strings.Index(out, `consumer="hub_zed"`) {
		t.Fatalf("consumers must be sorted by name:\n%s", out)
	}
}

func TestConsumerLagScrape(t *testing.T) {
	t.Parallel()
	ts, _ := startBridgeTestServer(t, testBridgeOpts{})
	out := scrapeMetrics(t, ts.URL, "tok-board-operator")
	if !strings.Contains(out, "nervebus_consumer_metrics_up 1") || !strings.Contains(out, `nervebus_consumer_pending{consumer="hub"}`) {
		t.Fatalf("always-on hub consumer lag missing:\n%s", out)
	}
	for _, line := range strings.Split(out, "\n") { // the advisory counter legitimately has kind=
		if strings.HasPrefix(line, "nervebus_consumer_") && (strings.Contains(line, `kind=`) || strings.Contains(line, `owner=`)) {
			t.Fatalf("legacy kind/owner labels must not be emitted: %s", line)
		}
	}
	if out := (&Server{}).metricsBody(t); !strings.Contains(out, "nervebus_consumer_metrics_up 0") {
		t.Fatalf("nil stream must emit up=0:\n%s", out)
	}
}

// metricsBody renders /metrics for a zero-value server via the real handler.
func (s *Server) metricsBody(t *testing.T) string {
	t.Helper()
	rec := httptest.NewRecorder()
	s.handleMetrics(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil), nil)
	return rec.Body.String()
}
