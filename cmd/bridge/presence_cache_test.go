package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
)

func assertPresenceCount(t *testing.T, url string, want int) {
	t.Helper()
	code, body := doPresenceHTTP(t, http.MethodGet, url+"/api/presence", "", nil)
	if code != http.StatusOK {
		t.Fatalf("GET /api/presence: %d %v", code, body)
	}
	agents, _ := body["agents"].([]any)
	if len(agents) != want {
		t.Fatalf("presence agents count = %d, want %d", len(agents), want)
	}
}

func postHeartbeat(t *testing.T, url, agent string) {
	t.Helper()
	code, body := doPresenceHTTP(t, http.MethodPost, url+"/api/events", "", map[string]any{
		"team": "team-a", "ws": "ws_a", "from": agent, "kind": "event",
		"event_type": "heartbeat", "state": "idle", "summary": "hb",
	})
	if code != http.StatusAccepted {
		t.Fatalf("heartbeat %s: %d %v", agent, code, body)
	}
}

func assertPresenceCacheCleared(t *testing.T, s *Server, phase string) {
	t.Helper()
	if _, _, hit := s.presence.snapshotCache().Get(); hit {
		t.Fatalf("%s must clear presence cache", phase)
	}
}

// TestPresenceCacheScope verifies heartbeats keep the snapshot cache while recovery paths clear it.
func TestPresenceCacheScope(t *testing.T) {
	t.Parallel()
	natsURL := testutil.StartNATS(t)
	ctx := context.Background()
	nc, js, stream, err := bus.ConnectAndEnsureStream(ctx, natsURL, "bridge-presence-cache-test")
	if err != nil {
		t.Fatalf("connect stream: %v", err)
	}
	defer nc.Close()
	pres, err := bus.EnsurePresenceStream(ctx, js)
	if err != nil {
		t.Fatalf("ensure presence stream: %v", err)
	}
	srv := &Server{nc: nc, js: js, stream: stream, presence: presenceState{stream: pres}, auth: NewDisabledAuth(), shutdownCtx: ctx, metrics: newBridgeMetrics()}
	ts := httptest.NewServer(srv.newHandler([]string{"*"}))
	defer ts.Close()

	postHeartbeat(t, ts.URL, "a1")
	assertPresenceCount(t, ts.URL, 1)
	postHeartbeat(t, ts.URL, "a2")
	assertPresenceCount(t, ts.URL, 1)
	if got := srv.metrics.orderedConsumers.Load(); got != 0 {
		t.Fatalf("ordered consumer gauge leaked: %d", got)
	}

	if _, err := srv.ensurePresenceStream(ctx); err != nil {
		t.Fatalf("ensure: %v", err)
	}
	assertPresenceCacheCleared(t, srv, "ensurePresenceStream")
	assertPresenceCount(t, ts.URL, 2)

	if err := js.DeleteStream(ctx, bus.PresenceStreamName); err != nil {
		t.Fatalf("delete presence stream: %v", err)
	}
	if code, body := doPresenceHTTP(t, http.MethodGet, ts.URL+"/healthz", "", nil); code != http.StatusOK || body["presence_stream"] != "ok" {
		t.Fatalf("healthz recreate: %d %v", code, body)
	}
	assertPresenceCacheCleared(t, srv, "healthz recreate")
	assertPresenceCount(t, ts.URL, 0)

	if err := js.DeleteStream(ctx, bus.PresenceStreamName); err != nil {
		t.Fatalf("delete presence stream #2: %v", err)
	}
	postHeartbeat(t, ts.URL, "a3")
	assertPresenceCacheCleared(t, srv, "publish recreate")
	assertPresenceCount(t, ts.URL, 1)

	// Leave purge clears cached entry immediately even while TTL is active.
	code, body := doPresenceHTTP(t, http.MethodPost, ts.URL+"/api/events", "", map[string]any{
		"team": "team-a", "ws": "ws_a", "from": "a3", "kind": "event",
		"event_type": "leave", "state": "offline", "summary": "bye",
	})
	if code != http.StatusAccepted {
		t.Fatalf("leave event: %d %v", code, body)
	}
	assertPresenceCacheCleared(t, srv, "leave purge")
	assertPresenceCount(t, ts.URL, 0)

	// Snapshot-scan recovery recovers when cache misses and stream was lost.
	postHeartbeat(t, ts.URL, "a4")
	srv.presence.snapshotCache().Invalidate()
	assertPresenceCount(t, ts.URL, 1)
	srv.presence.snapshotCache().Invalidate()
	if err := js.DeleteStream(ctx, bus.PresenceStreamName); err != nil {
		t.Fatalf("delete presence stream #3: %v", err)
	}
	assertPresenceCount(t, ts.URL, 0)
}

func TestMetricsConsumerGauges(t *testing.T) {
	t.Parallel()
	m := newBridgeMetrics()
	doneSSE := m.trackSSE()
	doneScan := m.trackOrdered()
	srv := &Server{auth: NewDisabledAuth(), metrics: m}
	rec := serveMetricsReq(srv.newHandler(nil), http.MethodGet, "/metrics", "127.0.0.1:5000", "", nil)
	body := rec.Body.String()
	for _, want := range []string{"nervebus_sse_clients 1\n", "nervebus_ordered_consumers_inflight 2\n"} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %q in:\n%s", want, body)
		}
	}
	doneSSE()
	doneScan()
	if m.sseClients.Load() != 0 || m.orderedConsumers.Load() != 0 {
		t.Fatalf("gauges not released: sse=%d ordered=%d", m.sseClients.Load(), m.orderedConsumers.Load())
	}
	var nilMetrics *bridgeMetrics
	nilMetrics.trackOrdered()()
	nilMetrics.trackSSE()()
}
