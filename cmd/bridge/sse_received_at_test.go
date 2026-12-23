package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
)

// TestSSEReceivedAtAuthority verifies POST rejection, direct-NATS overwrite on SSE, and inbox exclusion.
func TestSSEReceivedAtAuthority(t *testing.T) {
	t.Parallel()
	natsURL := testutil.StartNATS(t)
	ctx := context.Background()
	nc, js, stream, err := bus.ConnectAndEnsureStream(ctx, natsURL, "bridge-received-at")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer nc.Close()

	srv := &Server{nc: nc, js: js, stream: stream, auth: NewDisabledAuth(), shutdownCtx: ctx}
	h := srv.newHandler([]string{"*"})
	ts := httptest.NewServer(h)
	defer ts.Close()

	// 1. Caller-supplied received_at (string, empty, null, or duplicate-null) is rejected on POST /api/events.
	for _, body := range []string{
		`{"team":"team-a","to_team":"team-b","ws":"ws_a","from":"pi_a","kind":"request","received_at":"2020-01-01T00:00:00.000Z","summary":"spoof"}`,
		`{"team":"team-a","to_team":"team-b","ws":"ws_a","from":"pi_a","kind":"request","received_at":null,"summary":"null spoof"}`,
		`{"team":"team-a","to_team":"team-b","ws":"ws_a","from":"pi_a","kind":"request","received_at":"2020-01-01T00:00:00.000Z","received_at":null,"summary":"dup spoof"}`,
	} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/events", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "received_at") {
			t.Fatalf("expected 400 rejecting received_at (%s), got %d %s", body, rec.Code, rec.Body.String())
		}
	}

	// 2. Direct NATS message with spoofed 2020 received_at is overwritten on SSE and omitted on /api/inbox.
	spoofed := `{"id":"evt_direct_spoof","ts":"2020-01-01T00:00:00.000Z","received_at":"2020-01-01T00:00:00.000Z","schema_version":1,"team":"team-a","to_team":"team-b","ws":"ws_a","from":"sim_a","kind":"request","summary":"direct spoof"}`
	if _, err := js.Publish(ctx, "agents.inbox.team-b.request", []byte(spoofed)); err != nil {
		t.Fatalf("direct publish: %v", err)
	}

	sseOut := testutil.ReadSSEPath(t, ts.URL, "/api/stream?since_seq=0", "", 500*time.Millisecond)
	var gotSSE api.SSEEnvelope
	for _, line := range strings.Split(sseOut, "\n") {
		if strings.HasPrefix(line, "data:") && strings.Contains(line, `"evt_direct_spoof"`) {
			_ = json.Unmarshal([]byte(strings.TrimPrefix(line, "data:")), &gotSSE)
			break
		}
	}
	parsedRecv, err := time.Parse("2006-01-02T15:04:05.000Z", gotSSE.ReceivedAt)
	if err != nil || time.Since(parsedRecv) > 10*time.Second {
		t.Fatalf("expected SSE received_at overwritten to server time, got %q (err=%v)", gotSSE.ReceivedAt, err)
	}
	if gotSSE.TS != "2020-01-01T00:00:00.000Z" {
		t.Fatalf("expected SSE ts preserved for audit, got %q", gotSSE.TS)
	}

	inboxRaw := expectJSON(t, http.MethodGet, ts.URL+"/api/inbox?team=team-b&consumer=c_recv&max=1&wait=1s", "", http.StatusOK)
	if strings.Contains(string(inboxRaw), `"received_at"`) {
		t.Fatalf("/api/inbox must never emit received_at: %s", inboxRaw)
	}
}
