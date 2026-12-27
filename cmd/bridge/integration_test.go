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
	"github.com/gucliti/nervebus/internal/testutil"

	"github.com/nats-io/nats.go/jetstream"
)

func startTestBridgeEnv(t *testing.T) (*httptest.Server, jetstream.Stream, jetstream.KeyValue) {
	t.Helper()
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})
	return ts, srv.stream, srv.reviewKV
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

func assertSSEStream(t *testing.T, baseURL string) {
	t.Helper()
	out := testutil.ReadSSE(t, baseURL, "tok-board-operator", 1*time.Second)
	if !strings.Contains(out, ": connected") || !strings.Contains(out, "event: msg") {
		t.Fatalf("unexpected SSE output: %q", out)
	}
}

func TestBridgeIntegration(t *testing.T) {
	t.Parallel()
	ts := startTestBridge(t)

	expectStatus(t, http.MethodGet, ts.URL+"/healthz", "", "", http.StatusOK)
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"spec","delivery":"queue"}`,
		http.StatusForbidden)
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_int_draft_1","corr_id":"handoff_int_1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"spec","state":"pending_review","summary":"Spec v1","delivery":"queue"}`,
		http.StatusAccepted)
	expectStatus(t, http.MethodGet, ts.URL+"/api/reviews", "tok-board-operator", "", http.StatusOK)
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_int_draft_1/approve", "tok-board-operator", `{}`, http.StatusAccepted)
	// Decisions are final: repeat approve and opposite reject are both 409.
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_int_draft_1/approve", "tok-board-operator", `{}`, http.StatusConflict)
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_int_draft_1/reject", "tok-board-operator", `{"feedback":"too late"}`, http.StatusConflict)

	out := testutil.ReadSSEPath(t, ts.URL, "/api/stream?since_seq=0", "tok-platform-agent", 500*time.Millisecond)
	if !strings.Contains(out, `"corr_id":"handoff_int_1"`) || !strings.Contains(out, `"draft_id":"evt_int_draft_1"`) {
		t.Fatalf("expected promoted draft on SSE stream with preserved corr_id/draft_id, got:\n%s", out)
	}

	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_int_draft_2","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","state":"pending_review","summary":"Bad","delivery":"queue"}`,
		http.StatusAccepted)
	// An agent cannot forge a rejection to cancel a pending draft.
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"team":"frontend-squad","ws":"web_ui","from":"pi_fe","to":"pi_qa","kind":"response","state":"rejected","corr_id":"evt_int_draft_2","delivery":"direct","to_team":"frontend-squad","to_ws":"web_ui"}`,
		http.StatusForbidden)
	// pending_review drafts must target another team.
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"team":"frontend-squad","ws":"web_ui","from":"pi_fe","kind":"artifact","state":"pending_review","delivery":"queue","to_team":"frontend-squad"}`,
		http.StatusBadRequest)
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_int_draft_2/reject", "tok-board-operator", `{"feedback":"Fix schema"}`, http.StatusAccepted)
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_int_draft_2/reject", "tok-board-operator", `{"feedback":"changed"}`, http.StatusConflict)

	assertSSEStream(t, ts.URL)
}

func TestReviewAtomicCAS(t *testing.T) {
	t.Parallel()
	ts, stream, _ := startTestBridgeEnv(t)

	// 1. Concurrent approve vs reject: JetStream KV Create CAS ensures exactly one wins (202) and all others get 409.
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_race_1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"spec","state":"pending_review","summary":"Race test","delivery":"queue"}`,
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
		`{"id":"evt_survive_1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"spec","state":"pending_review","summary":"Survives stream purge","delivery":"queue"}`,
		http.StatusAccepted)
	if err := stream.Purge(context.Background()); err != nil {
		t.Fatalf("purge stream: %v", err)
	}

	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_survive_1/approve", "tok-board-operator", `{}`, http.StatusAccepted)
	out := testutil.ReadSSEPath(t, ts.URL, "/api/stream?since_seq=0", "tok-platform-agent", 500*time.Millisecond)
	if !strings.Contains(out, `"draft_id":"evt_survive_1"`) {
		t.Fatalf("expected approved draft delivered on stream after purge, got:\n%s", out)
	}
}

func waitOutboxHealed(t *testing.T, reviewKV jetstream.KeyValue, draftID string) {
	t.Helper()
	tick := time.NewTicker(15 * time.Millisecond)
	defer tick.Stop()
	timeout := time.NewTimer(2 * time.Second)
	defer timeout.Stop()
	for {
		if entry, err := reviewKV.Get(context.Background(), kvDecisionPrefix+draftID); err == nil {
			var rec reviewDecisionRecord
			if json.Unmarshal(entry.Value(), &rec) == nil && !rec.PendingPublish {
				return
			}
		}
		select {
		case <-timeout.C:
			t.Fatalf("timed out waiting for outbox heal %s", draftID)
		case <-tick.C:
		}
	}
}

func TestReviewOutboxHeal(t *testing.T) {
	t.Parallel()
	ts, _, reviewKV := startTestBridgeEnv(t)

	// 1. Outbox self-healing: simulate crash after KV claim (PendingPublish=true) before publish.
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_stuck_1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"spec","state":"pending_review","summary":"Crash heal","delivery":"queue"}`,
		http.StatusAccepted)
	stuckRec, _ := json.Marshal(reviewDecisionRecord{
		Status:         "approved",
		PendingPublish: true,
		Event: bus.Envelope{
			ID: "evt_apv_evt_stuck_1", TS: time.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
			CorrID: "evt_stuck_1", Team: "frontend-squad", ToTeam: "platform-team",
			WS: "web_ui", From: "pi_fe", Kind: bus.KindArtifact, ArtifactType: "spec", ApprovedBy: "human_ops", Summary: "Crash heal",
			Delivery: bus.DeliveryQueue,
		},
	})
	if _, err := reviewKV.Create(context.Background(), kvDecisionPrefix+"evt_stuck_1", stuckRec); err != nil {
		t.Fatalf("seed stuck claim: %v", err)
	}

	// 2. Legacy KV record without pending_publish field must NOT be replayed on read/upgrade.
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_legacy_1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"spec","state":"pending_review","summary":"Legacy","delivery":"queue"}`,
		http.StatusAccepted)
	legacyJSON := `{"status":"approved","event":{"id":"evt_apv_evt_legacy_1","corr_id":"evt_legacy_1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"spec","approved_by":"human_ops","summary":"Legacy"},"delivery":"queue"}`
	if _, err := reviewKV.Create(context.Background(), kvDecisionPrefix+"evt_legacy_1", []byte(legacyJSON)); err != nil {
		t.Fatalf("seed legacy claim: %v", err)
	}

	expectStatus(t, http.MethodGet, ts.URL+"/api/reviews", "tok-board-operator", "", http.StatusOK)
	waitOutboxHealed(t, reviewKV, "evt_stuck_1")
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_stuck_1/approve", "tok-board-operator", `{}`, http.StatusConflict)
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_legacy_1/approve", "tok-board-operator", `{}`, http.StatusConflict)
	healed := testutil.ReadSSEPath(t, ts.URL, "/api/stream?since_seq=0", "tok-platform-agent", 500*time.Millisecond)
	if !strings.Contains(healed, "evt_apv_evt_stuck_1") || strings.Contains(healed, "evt_apv_evt_legacy_1") {
		t.Fatalf("expected only healed evt_apv_evt_stuck_1 (not legacy replay), got:\n%s", healed)
	}

	// 3. Out-of-band approved_by/rejected_by/draft_id/state=rejected on POST /api/events is rejected even for operators.
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-board-operator",
		`{"team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","approved_by":"human_ops","corr_id":"evt_stuck_1","delivery":"queue"}`,
		http.StatusForbidden)
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-board-operator",
		`{"team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","draft_id":"evt_stuck_1","delivery":"queue"}`,
		http.StatusForbidden)
}
