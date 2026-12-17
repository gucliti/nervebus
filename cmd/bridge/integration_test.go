package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"

	"github.com/nats-io/nats.go/jetstream"
)

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("free port: %v", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	return port
}

func startTestBridgeEnv(t *testing.T) (*httptest.Server, jetstream.Stream, jetstream.KeyValue) {
	t.Helper()
	natsBin := testutil.FindNATSServer(t)

	port := freePort(t)
	storeDir := t.TempDir()
	cmd := exec.Command(natsBin, "-a", "127.0.0.1", "-p", fmt.Sprintf("%d", port), "-js", "-sd", storeDir)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start nats-server: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	natsURL := fmt.Sprintf("nats://127.0.0.1:%d", port)
	nc, js, stream, err := bus.ConnectAndEnsureStream(ctx, natsURL, "bridge-test")
	if err != nil {
		t.Fatalf("connect nats: %v", err)
	}
	t.Cleanup(func() { nc.Close() })

	reviewKV, err := bus.EnsureReviewKV(ctx, js)
	if err != nil {
		t.Fatalf("ensure review kv: %v", err)
	}

	auth, err := LoadAuthFile(filepath.Join("..", "..", "auth.example.json"))
	if err != nil {
		t.Fatalf("load auth.example.json: %v", err)
	}

	srv := &Server{
		nc:          nc,
		js:          js,
		stream:      stream,
		reviewKV:    reviewKV,
		auth:        auth,
		shutdownCtx: ctx,
	}
	ts := httptest.NewServer(srv.newHandler([]string{"http://127.0.0.1:5173"}))
	t.Cleanup(ts.Close)
	return ts, stream, reviewKV
}

func startTestBridge(t *testing.T) *httptest.Server {
	t.Helper()
	ts, _, _ := startTestBridgeEnv(t)
	return ts
}

func doJSONReq(t *testing.T, method, url, token, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatalf("new req: %v", err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do %s %s: %v", method, url, err)
	}
	return resp
}

func expectStatus(t *testing.T, method, url, token, body string, want int) {
	t.Helper()
	resp := doJSONReq(t, method, url, token, body)
	defer resp.Body.Close()
	if resp.StatusCode != want {
		t.Fatalf("%s %s = %d, want %d", method, url, resp.StatusCode, want)
	}
}

func pullTeamInbox(t *testing.T, baseURL, team, token string) (int, []inboxMessage) {
	t.Helper()
	r := doJSONReq(t, http.MethodGet, baseURL+"/api/inbox?team="+team+"&max=5", token, "")
	defer r.Body.Close()
	if r.StatusCode != http.StatusOK {
		t.Fatalf("inbox get = %d, want 200", r.StatusCode)
	}
	var out struct {
		MaxDeliver int            `json:"max_deliver"`
		Messages   []inboxMessage `json:"messages"`
	}
	if err := json.NewDecoder(r.Body).Decode(&out); err != nil {
		t.Fatalf("decode inbox: %v", err)
	}
	return out.MaxDeliver, out.Messages
}

func assertSSEStream(t *testing.T, baseURL string) {
	t.Helper()
	sseCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, baseURL+"/api/stream?last_n=2", nil)
	req.Header.Set("Authorization", "Bearer tok-board-operator")
	sseResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("sse connect: %v", err)
	}
	defer sseResp.Body.Close()

	var buf bytes.Buffer
	scanner := bufio.NewScanner(sseResp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		buf.WriteString(line + "\n")
		if strings.HasPrefix(line, "data:") {
			break
		}
	}
	if !strings.Contains(buf.String(), ": connected") || !strings.Contains(buf.String(), "event: msg") {
		t.Fatalf("unexpected SSE output: %q", buf.String())
	}
}

func TestBridgeIntegration(t *testing.T) {
	ts := startTestBridge(t)

	expectStatus(t, http.MethodGet, ts.URL+"/healthz", "", "", http.StatusOK)
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"spec"}`,
		http.StatusForbidden)
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_int_draft_1","corr_id":"handoff_int_1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"spec","state":"pending_review","summary":"Spec v1"}`,
		http.StatusAccepted)
	expectStatus(t, http.MethodGet, ts.URL+"/api/reviews", "tok-board-operator", "", http.StatusOK)
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_int_draft_1/approve", "tok-board-operator", `{}`, http.StatusAccepted)
	// Decisions are final: repeat approve and opposite reject are both 409.
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_int_draft_1/approve", "tok-board-operator", `{}`, http.StatusConflict)
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_int_draft_1/reject", "tok-board-operator", `{"feedback":"too late"}`, http.StatusConflict)

	maxDeliver, msgs := pullTeamInbox(t, ts.URL, "platform-team", "tok-platform-agent")
	if maxDeliver != inboxMaxDeliver || len(msgs) != 1 || msgs[0].NumDelivered != 1 {
		t.Fatalf("expected max_deliver=%d, 1 msg with num_delivered=1; got max_deliver=%d msgs=%+v", inboxMaxDeliver, maxDeliver, msgs)
	}
	var promoted bus.Envelope
	if err := json.Unmarshal(msgs[0].Envelope, &promoted); err != nil {
		t.Fatalf("unmarshal promoted: %v", err)
	}
	if promoted.CorrID != "handoff_int_1" || promoted.DraftID != "evt_int_draft_1" {
		t.Fatalf("expected preserved corr_id=handoff_int_1 and draft_id=evt_int_draft_1, got corr=%q draft=%q", promoted.CorrID, promoted.DraftID)
	}

	wpiBody, _ := json.Marshal(map[string]string{"ack_token": msgs[0].AckToken, "action": "in_progress"})
	expectStatus(t, http.MethodPost, ts.URL+"/api/inbox/ack", "tok-platform-agent", string(wpiBody), http.StatusOK)

	nakBody, _ := json.Marshal(map[string]string{"ack_token": msgs[0].AckToken, "action": "nak"})
	expectStatus(t, http.MethodPost, ts.URL+"/api/inbox/ack", "tok-platform-agent", string(nakBody), http.StatusOK)

	_, msgs2 := pullTeamInbox(t, ts.URL, "platform-team", "tok-platform-agent")
	if len(msgs2) != 1 || msgs2[0].NumDelivered != 2 {
		t.Fatalf("expected redelivered message with num_delivered=2 after nak, got %+v", msgs2)
	}

	ackBody, _ := json.Marshal(map[string]string{"ack_token": msgs2[0].AckToken, "action": "ack"})
	expectStatus(t, http.MethodPost, ts.URL+"/api/inbox/ack", "tok-platform-agent", string(ackBody), http.StatusOK)
	if _, left := pullTeamInbox(t, ts.URL, "platform-team", "tok-platform-agent"); len(left) != 0 {
		t.Fatalf("expected 0 messages after ack, got %d", len(left))
	}

	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_int_draft_2","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","state":"pending_review","summary":"Bad"}`,
		http.StatusAccepted)
	// An agent cannot forge a rejection to cancel a pending draft.
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"team":"frontend-squad","ws":"web_ui","from":"pi_fe","to":"pi_qa","kind":"response","state":"rejected","corr_id":"evt_int_draft_2"}`,
		http.StatusForbidden)
	// pending_review drafts must target another team.
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"team":"frontend-squad","ws":"web_ui","from":"pi_fe","kind":"artifact","state":"pending_review"}`,
		http.StatusBadRequest)
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_int_draft_2/reject", "tok-board-operator", `{"feedback":"Fix schema"}`, http.StatusAccepted)
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_int_draft_2/reject", "tok-board-operator", `{"feedback":"changed"}`, http.StatusConflict)

	assertSSEStream(t, ts.URL)
}

func TestReviewAtomicCAS(t *testing.T) {
	ts, stream, _ := startTestBridgeEnv(t)

	// 1. Concurrent approve vs reject: JetStream KV Create CAS ensures exactly one wins (202) and all others get 409.
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_race_1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"spec","state":"pending_review","summary":"Race test"}`,
		http.StatusAccepted)

	const total = 8
	start := make(chan struct{})
	codes := make(chan int, total)
	var wg sync.WaitGroup
	for i := range total {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			url := ts.URL + "/api/reviews/evt_race_1/approve"
			body := `{}`
			if idx%2 == 1 {
				url = ts.URL + "/api/reviews/evt_race_1/reject"
				body = `{"feedback":"concurrent reject"}`
			}
			resp := doJSONReq(t, http.MethodPost, url, "tok-board-operator", body)
			_ = resp.Body.Close()
			codes <- resp.StatusCode
		}(i)
	}
	close(start)
	wg.Wait()
	close(codes)

	var accepted, conflicts int
	for code := range codes {
		switch code {
		case http.StatusAccepted:
			accepted++
		case http.StatusConflict:
			conflicts++
		default:
			t.Fatalf("unexpected concurrent review status: %d", code)
		}
	}
	if accepted != 1 || conflicts != total-1 {
		t.Fatalf("expected 1 accepted and %d conflicts, got accepted=%d conflicts=%d", total-1, accepted, conflicts)
	}

	// 2. Review draft survives AGENTS_STREAM eviction (simulated via Purge) because it lives in MSGBUS_REVIEWS KV.
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_survive_1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"spec","state":"pending_review","summary":"Survives stream purge"}`,
		http.StatusAccepted)
	if err := stream.Purge(context.Background()); err != nil {
		t.Fatalf("purge stream: %v", err)
	}

	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_survive_1/approve", "tok-board-operator", `{}`, http.StatusAccepted)
	_, msgs := pullTeamInbox(t, ts.URL, "platform-team", "tok-platform-agent")
	if len(msgs) != 1 {
		t.Fatalf("expected approved draft delivered after stream purge, got %d messages", len(msgs))
	}
}

func TestReviewOutboxHeal(t *testing.T) {
	ts, _, reviewKV := startTestBridgeEnv(t)

	// 1. Outbox self-healing: simulate crash after KV claim (PendingPublish=true) before publish.
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_stuck_1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"spec","state":"pending_review","summary":"Crash heal"}`,
		http.StatusAccepted)
	stuckRec, _ := json.Marshal(reviewDecisionRecord{
		Status:         "approved",
		PendingPublish: true,
		Event: bus.Envelope{
			ID: "evt_apv_evt_stuck_1", CorrID: "evt_stuck_1", Team: "frontend-squad", ToTeam: "platform-team",
			WS: "web_ui", From: "pi_fe", Kind: bus.KindArtifact, ArtifactType: "spec", ApprovedBy: "human_ops", Summary: "Crash heal",
		},
	})
	if _, err := reviewKV.Create(context.Background(), kvDecisionPrefix+"evt_stuck_1", stuckRec); err != nil {
		t.Fatalf("seed stuck claim: %v", err)
	}

	// 2. Legacy KV record without pending_publish field must NOT be replayed on read/upgrade.
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_legacy_1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"spec","state":"pending_review","summary":"Legacy"}`,
		http.StatusAccepted)
	legacyJSON := `{"status":"approved","event":{"id":"evt_apv_evt_legacy_1","corr_id":"evt_legacy_1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"spec","approved_by":"human_ops","summary":"Legacy"}}`
	if _, err := reviewKV.Create(context.Background(), kvDecisionPrefix+"evt_legacy_1", []byte(legacyJSON)); err != nil {
		t.Fatalf("seed legacy claim: %v", err)
	}

	expectStatus(t, http.MethodGet, ts.URL+"/api/reviews", "tok-board-operator", "", http.StatusOK)
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_stuck_1/approve", "tok-board-operator", `{}`, http.StatusConflict)
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_legacy_1/approve", "tok-board-operator", `{}`, http.StatusConflict)
	_, healed := pullTeamInbox(t, ts.URL, "platform-team", "tok-platform-agent")
	if len(healed) != 1 || !strings.Contains(string(healed[0].Envelope), "evt_apv_evt_stuck_1") {
		t.Fatalf("expected only healed evt_apv_evt_stuck_1 (not legacy replay), got %+v", healed)
	}
	entry, err := reviewKV.Get(context.Background(), kvDecisionPrefix+"evt_stuck_1")
	if err != nil {
		t.Fatalf("get healed kv: %v", err)
	}
	var after reviewDecisionRecord
	if err := json.Unmarshal(entry.Value(), &after); err != nil || after.PendingPublish {
		t.Fatalf("expected healed record PendingPublish=false, got %+v (err=%v)", after, err)
	}

	// 3. Out-of-band approved_by/rejected_by/draft_id/state=rejected on POST /api/events is rejected even for operators.
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-board-operator",
		`{"team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","approved_by":"human_ops","corr_id":"evt_stuck_1"}`,
		http.StatusForbidden)
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-board-operator",
		`{"team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","draft_id":"evt_stuck_1"}`,
		http.StatusForbidden)

	// 4. Long-poll FetchContext honors client cancellation without waiting for wait=25s.
	pollCtx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(pollCtx, http.MethodGet, ts.URL+"/api/inbox?team=frontend-squad&consumer=cancel-test&wait=25s", nil)
	req.Header.Set("Authorization", "Bearer tok-frontend-agent")
	start := time.Now()
	resp, err := http.DefaultClient.Do(req)
	if resp != nil {
		_ = resp.Body.Close()
	}
	if err == nil || time.Since(start) > 2*time.Second {
		t.Fatalf("expected quick context cancel on long-poll, err=%v elapsed=%s", err, time.Since(start))
	}
}
