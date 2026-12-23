package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
)

func TestBuildSendEnvelope(t *testing.T) {
	// Artifact auto-inferred when -review / -ref / -artifact-type is set.
	env, err := buildSendEnvelope("frontend-squad", "web_ui", "pi_fe", "Checkout spec", sendFlags{
		toTeam: "platform-team", artifactType: "openapi_spec", review: true,
		refs: stringSlice{"https://intranet/specs/checkout.yaml"},
	})
	if err != nil {
		t.Fatalf("buildSendEnvelope failed: %v", err)
	}
	if env.Kind != bus.KindArtifact || env.State != bus.StatePendingReview || len(env.Refs) != 1 || env.Refs[0].Title != "checkout.yaml" {
		t.Fatalf("unexpected artifact envelope: %+v", env)
	}

	// Default kind is request.
	req, err := buildSendEnvelope("frontend-squad", "web_ui", "pi_fe", "ping", sendFlags{toTeam: "platform-team"})
	if err != nil || req.Kind != bus.KindRequest {
		t.Fatalf("expected request kind, got %+v err=%v", req, err)
	}

	// Invalid payload JSON is rejected cleanly.
	if _, err := buildSendEnvelope("a", "b", "c", "bad", sendFlags{payloadJSON: "{not-json"}); err == nil {
		t.Fatalf("expected error for invalid payload json")
	}

	// Relay flags populate hop, max_hops and reply_to.
	relay, err := buildSendEnvelope("frontend-squad", "web_ui", "pi_fe", "relay", sendFlags{
		toTeam: "platform-team", hop: 1, maxHops: 8,
		replyToTeam: "frontend-squad", replyToWS: "web_ui", replyToAgent: "pi_fe", replyToCorr: "c_relay_1",
	})
	if err != nil {
		t.Fatalf("buildSendEnvelope relay failed: %v", err)
	}
	if relay.Hop != 1 || relay.MaxHops != 8 || relay.ReplyTo == nil {
		t.Fatalf("unexpected relay hop/reply_to: %+v", relay)
	}
	if relay.ReplyTo.Team != "frontend-squad" || relay.ReplyTo.WS != "web_ui" ||
		relay.ReplyTo.Agent != "pi_fe" || relay.ReplyTo.CorrID != "c_relay_1" {
		t.Fatalf("unexpected reply_to: %+v", relay.ReplyTo)
	}
	// No reply_to fields leaves ReplyTo nil.
	if req.ReplyTo != nil {
		t.Fatalf("expected nil reply_to, got %+v", req.ReplyTo)
	}
}

func TestLoadReplyOrigin(t *testing.T) {
	t.Setenv("MSGBUS_EVENT_ID", "evt_env_1")
	t.Setenv("MSGBUS_TRACE_ID", "trc_env_1")
	t.Setenv("MSGBUS_CORR_ID", "corr_env_1")
	t.Setenv("MSGBUS_FROM_TEAM", "frontend-squad")
	t.Setenv("MSGBUS_FROM_WS", "web_ui")
	t.Setenv("MSGBUS_FROM", "pi_fe")

	// Env fills missing flags.
	orig, err := loadReplyOrigin(replyFlags{}, strings.NewReader(""))
	if err != nil || orig.Team != "frontend-squad" || orig.CorrID != "corr_env_1" || orig.TraceID != "trc_env_1" {
		t.Fatalf("unexpected env origin: %+v err=%v", orig, err)
	}

	// -stdin populates missing values when env is cleared.
	t.Setenv("MSGBUS_FROM_TEAM", "")
	t.Setenv("MSGBUS_CORR_ID", "")
	raw := `{"id":"evt_s","trace_id":"trc_s","corr_id":"corr_s","team":"platform-team","ws":"core_api","from":"pi_api"}`
	orig2, err := loadReplyOrigin(replyFlags{readStdin: true}, strings.NewReader(raw))
	if err != nil || orig2.Team != "platform-team" || orig2.CorrID != "corr_s" {
		t.Fatalf("unexpected stdin origin: %+v err=%v", orig2, err)
	}
}

func TestWaitSSEFilter(t *testing.T) {
	q := client.InboxQuery{Team: "team-a"}
	// Cross-team event / pending_review / wrong team are ignored.
	for _, raw := range []string{
		`{"id":"e1","team":"team-b","to_team":"team-a","corr_id":"c_origin","ws":"w","from":"b","kind":"event","state":"idle"}`,
		`{"id":"e2","team":"team-b","to_team":"team-a","corr_id":"c_origin","ws":"w","from":"b","kind":"artifact","state":"pending_review"}`,
		`{"id":"e3","team":"team-b","to_team":"team-c","corr_id":"c_origin","ws":"w","from":"b","kind":"response"}`,
		`{"id":"e4","team":"team-b","to_team":"team-a","corr_id":"other","ws":"w","from":"b","kind":"response"}`,
	} {
		if matchWaitEvent(json.RawMessage(raw), q, "c_origin") {
			t.Fatalf("expected %s not to match", raw)
		}
	}
	// Direct corr_id and reply_to.corr_id both match target team.
	for _, raw := range []string{
		`{"id":"e5","team":"team-b","to_team":"team-a","corr_id":"c_origin","ws":"w","from":"b","kind":"response"}`,
		`{"id":"e6","team":"team-b","to_team":"team-a","corr_id":"c_bc","reply_to":{"team":"team-a","corr_id":"c_origin"},"ws":"w","from":"b","kind":"request"}`,
	} {
		if !matchWaitEvent(json.RawMessage(raw), q, "c_origin") {
			t.Fatalf("expected %s to match", raw)
		}
	}

	// Reconnects after transient 502 and delivers matching SSE event without touching /api/inbox.
	var (
		mu    sync.Mutex
		calls int
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/inbox" {
			t.Errorf("SSE wait must never pull /api/inbox")
		}
		if r.URL.Path != "/api/stream" {
			http.NotFound(w, r)
			return
		}
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n == 1 {
			http.Error(w, "temporary blip", http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("id: 10\nevent: msg\ndata: {\"id\":\"e1\",\"team\":\"team-b\",\"to_team\":\"team-a\",\"corr_id\":\"other\",\"ws\":\"w\",\"from\":\"b\",\"kind\":\"response\"}\n\n"))
		_, _ = w.Write([]byte("id: 11\nevent: msg\ndata: {\"id\":\"e2\",\"team\":\"team-b\",\"to_team\":\"team-a\",\"corr_id\":\"want\",\"ws\":\"w\",\"from\":\"b\",\"kind\":\"response\"}\n\n"))
	}))
	defer ts.Close()

	cli := client.New(ts.URL, "", 2*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	res, err := waitViaSSE(ctx, cli, q, "want", 9)
	if err != nil {
		t.Fatalf("waitViaSSE failed: %v", err)
	}
	if len(res.Messages) != 1 || res.Messages[0].Seq != 11 {
		t.Fatalf("expected seq 11, got %+v", res.Messages)
	}
	mu.Lock()
	defer mu.Unlock()
	if calls < 2 {
		t.Fatalf("expected SSE retry after 502, got %d calls", calls)
	}
}

func TestWaitSinceAgo(t *testing.T) {
	q := client.InboxQuery{Team: "agy-team"}
	now := time.Now().UTC()
	oldRaw := json.RawMessage(`{"id":"e1","ts":"` + now.Add(-10*time.Minute).Format(time.RFC3339Nano) + `","team":"team-a","to_team":"agy-team","corr_id":"c1","ws":"w","from":"a","kind":"response"}`)
	newRaw := json.RawMessage(`{"id":"e2","ts":"` + now.Add(-5*time.Second).Format(time.RFC3339Nano) + `","team":"team-a","to_team":"agy-team","corr_id":"c1","ws":"w","from":"a","kind":"response"}`)
	minTS := now.Add(-2 * time.Minute)
	if matchWaitEventSince(oldRaw, q, "c1", minTS) {
		t.Fatal("expected event older than -since-ago to be ignored")
	}
	if !matchWaitEventSince(newRaw, q, "c1", minTS) {
		t.Fatal("expected recent event within -since-ago to match immediately")
	}
}

func TestProtocolMismatchWarning(t *testing.T) {
	if warn := client.ProtocolMismatchWarning(0); warn != "" {
		t.Fatalf("expected omitted/0 to default to v1 with no warning, got %q", warn)
	}
	if warn := client.ProtocolMismatchWarning(1); warn != "" {
		t.Fatalf("expected matching v1 with no warning, got %q", warn)
	}
	if warn := client.ProtocolMismatchWarning(2); warn == "" {
		t.Fatal("expected warning for mismatched protocol_version=2")
	}
}
