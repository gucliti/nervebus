package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
)

func expectJSON(t *testing.T, method, url, token string, want int) []byte {
	t.Helper()
	resp := doJSONReq(t, method, url, token, "")
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if resp.StatusCode != want {
		t.Fatalf("%s %s = %d (want %d): %s", method, url, resp.StatusCode, want, body)
	}
	return body
}

func TestConsumerDeliverNew(t *testing.T) {
	t.Parallel()
	ts, stream, _ := startTestBridgeEnv(t)

	// Publish a message BEFORE creating any consumers.
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_pre_1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","summary":"historical"}`,
		http.StatusAccepted)

	// 1. Default consumer receives historical message (existing DeliverAll semantics preserved).
	bodyAll := expectJSON(t, http.MethodGet, ts.URL+"/api/inbox?team=platform-team&consumer=c_all&max=5&wait=1s", "tok-platform-agent", http.StatusOK)
	var resAll api.InboxResponse
	if err := json.Unmarshal(bodyAll, &resAll); err != nil || len(resAll.Messages) != 1 {
		t.Fatalf("expected 1 historical msg for default consumer, got %s (err=%v)", bodyAll, err)
	}

	// 2. Brand-new consumer with deliver_new=true skips historical message.
	bodyNew := expectJSON(t, http.MethodGet, ts.URL+"/api/inbox?team=platform-team&consumer=c_new&deliver_new=true&max=5&wait=200ms", "tok-platform-agent", http.StatusOK)
	var resNew api.InboxResponse
	if err := json.Unmarshal(bodyNew, &resNew); err != nil || len(resNew.Messages) != 0 {
		t.Fatalf("expected 0 msgs for deliver_new consumer, got %s (err=%v)", bodyNew, err)
	}

	// Verify InactiveThreshold is set on newly created durable consumers.
	consAll, err := stream.Consumer(context.Background(), teamInboxConsumerName("platform-team", "c_all"))
	if err != nil {
		t.Fatalf("lookup c_all: %v", err)
	}
	infoAll, err := consAll.Info(context.Background())
	if err != nil {
		t.Fatalf("info c_all: %v", err)
	}
	if infoAll.Config.InactiveThreshold <= 0 {
		t.Fatalf("expected InactiveThreshold set on new durable consumer, got %v", infoAll.Config.InactiveThreshold)
	}
	// Calling existing c_all with deliver_new=true leaves it intact without error.
	expectStatus(t, http.MethodGet, ts.URL+"/api/inbox?team=platform-team&consumer=c_all&deliver_new=true&max=5&wait=200ms", "tok-platform-agent", "", http.StatusOK)

	// 3. List scoping: platform agent sees only platform-team consumers; unauth gets 401.
	expectStatus(t, http.MethodGet, ts.URL+"/api/consumers", "", "", http.StatusUnauthorized)
	expectStatus(t, http.MethodGet, ts.URL+"/api/inbox?team=frontend-squad&consumer=c_fe&max=1&wait=100ms", "tok-frontend-agent", "", http.StatusOK)
	platListBody := expectJSON(t, http.MethodGet, ts.URL+"/api/consumers", "tok-platform-agent", http.StatusOK)
	var platList api.ConsumersResponse
	if err := json.Unmarshal(platListBody, &platList); err != nil {
		t.Fatalf("unmarshal platform consumers: %v", err)
	}
	if platList.StreamMaxConsumers != bus.MaxConsumers {
		t.Fatalf("stream_max_consumers = %d, want %d", platList.StreamMaxConsumers, bus.MaxConsumers)
	}
	for _, c := range platList.Consumers {
		if c.Owner != "platform-team" {
			t.Fatalf("platform agent leaked foreign consumer %+v", c)
		}
	}
	if len(platList.Consumers) != 2 {
		t.Fatalf("expected 2 platform consumers, got %d", len(platList.Consumers))
	}

	// 4. DELETE is operator-only (agent gets 403, operator gets 200, repeat gets 404).
	target := teamInboxConsumerName("platform-team", "c_new")
	expectStatus(t, http.MethodDelete, ts.URL+"/api/consumers/"+target, "tok-platform-agent", "", http.StatusForbidden)
	expectStatus(t, http.MethodDelete, ts.URL+"/api/consumers/"+target, "tok-board-operator", "", http.StatusOK)
	expectStatus(t, http.MethodDelete, ts.URL+"/api/consumers/"+target, "tok-board-operator", "", http.StatusNotFound)

	// 5. Enforce stream-level MaxConsumers configuration.
	sInfo, err := stream.Info(context.Background())
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	if sInfo.Config.MaxConsumers != bus.MaxConsumers {
		t.Fatalf("stream MaxConsumers = %d, want %d", sInfo.Config.MaxConsumers, bus.MaxConsumers)
	}
}

func TestConsumerQuota429(t *testing.T) {
	t.Parallel()
	ts, _, _ := startTestBridgeEnv(t)
	for i := 0; i < defaultMaxConsumersPerOwner; i++ {
		name := "q" + string(rune('a'+i))
		expectStatus(t, http.MethodGet, ts.URL+"/api/inbox?team=platform-team&consumer="+name+"&max=1&wait=50ms", "tok-platform-agent", "", http.StatusOK)
	}
	expectStatus(t, http.MethodGet, ts.URL+"/api/inbox?team=platform-team&consumer=overflow&max=1&wait=50ms", "tok-platform-agent", "", http.StatusTooManyRequests)
}

func TestConsumerDeleteAndCORS(t *testing.T) {
	t.Parallel()
	ts, stream, _ := startTestBridgeEnv(t)

	// Long valid managed consumer name (> 64 chars) must be deletable.
	longSuffix := strings.Repeat("x", 56)
	longName := teamInboxConsumerName("platform-team", longSuffix)
	if len(longName) <= 64 {
		t.Fatalf("expected managed consumer name > 64 chars, got len=%d (%s)", len(longName), longName)
	}
	expectStatus(t, http.MethodGet, ts.URL+"/api/inbox?team=platform-team&consumer="+longSuffix+"&max=1&wait=50ms", "tok-platform-agent", "", http.StatusOK)
	expectStatus(t, http.MethodDelete, ts.URL+"/api/consumers/"+longName, "tok-board-operator", "", http.StatusOK)

	// CORS preflight must advertise DELETE.
	req, err := http.NewRequest(http.MethodOptions, ts.URL+"/api/consumers/"+longName, nil)
	if err != nil {
		t.Fatalf("new options req: %v", err)
	}
	req.Header.Set("Origin", "http://127.0.0.1:5173")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("options req: %v", err)
	}
	_ = resp.Body.Close()
	if methods := resp.Header.Get("Access-Control-Allow-Methods"); !strings.Contains(methods, "DELETE") {
		t.Fatalf("expected DELETE in Allow-Methods, got %q", methods)
	}

	// Explicit 0 disables quota and InactiveThreshold.
	sZero := &Server{stream: stream, inbox: inboxState{maxConsumersPerOwner: 0, consumerInactiveTTL: 0}}
	cons, status, _, err := sZero.ensureInboxConsumer(context.Background(), teamInboxConsumerName("platform-team", "unlimited_zero"), "agents.inbox.platform-team.>", true)
	if err != nil || status != http.StatusOK {
		t.Fatalf("expected explicit-0 ensureInboxConsumer ok, got status=%d err=%v", status, err)
	}
	info, err := cons.Info(context.Background())
	if err != nil {
		t.Fatalf("consumer info: %v", err)
	}
	if info.Config.InactiveThreshold != 0 {
		t.Fatalf("expected InactiveThreshold=0 when disabled, got %v", info.Config.InactiveThreshold)
	}
}
