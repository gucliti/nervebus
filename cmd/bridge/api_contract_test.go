package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
)

func loadAPIContractMap(t *testing.T) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "internal", "api", "testdata", "api_contract.json"))
	if err != nil {
		t.Fatalf("read api_contract.json: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("unmarshal api_contract.json: %v", err)
	}
	return m
}

func assertKeyShape(t *testing.T, path string, got, want any) {
	t.Helper()
	switch w := want.(type) {
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok {
			t.Fatalf("%s: expected object, got %T", path, got)
		}
		for k, wv := range w {
			gv, exists := g[k]
			if !exists {
				t.Fatalf("%s: missing key %q (got keys=%v)", path, k, reflect.ValueOf(g).MapKeys())
			}
			assertKeyShape(t, path+"."+k, gv, wv)
		}
		for k := range g {
			if _, ok := w[k]; !ok {
				t.Fatalf("%s: unexpected key %q", path, k)
			}
		}
	case []any:
		g, ok := got.([]any)
		if !ok {
			t.Fatalf("%s: expected array, got %T", path, got)
		}
		if len(w) > 0 && len(g) > 0 {
			assertKeyShape(t, path+"[0]", g[0], w[0])
		}
	}
}

// TestBridgeHandlerAPIContracts verifies every bridge HTTP JSON response matches internal/api/testdata/api_contract.json.
func TestBridgeHandlerAPIContracts(t *testing.T) {
	t.Parallel()
	contracts := loadAPIContractMap(t)
	natsURL := testutil.StartNATS(t)
	ctx := context.Background()
	nc, js, stream, err := bus.ConnectAndEnsureStream(ctx, natsURL, "bridge-contract-test")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer nc.Close()
	pres, err := bus.EnsurePresenceStream(ctx, js)
	if err != nil {
		t.Fatalf("presence: %v", err)
	}
	kv, err := bus.EnsureReviewKV(ctx, js)
	if err != nil {
		t.Fatalf("kv: %v", err)
	}

	auth := newAuthStore(map[string]Principal{
		"tok_op":    {Token: "tok_op", Name: "human_op", Role: RoleOperator, AllowedWorkspaces: []string{"*"}},
		"tok_agent": {Token: "tok_agent", Name: "pi_a", Team: "team-a", Role: RoleAgent, AllowedWorkspaces: []string{"ws_a"}},
		"tok_recv":  {Token: "tok_recv", Name: "pi_b", Team: "team-b", Role: RoleAgent, AllowedWorkspaces: []string{"ws_b"}},
	})
	srv := &Server{
		nc: nc, js: js, stream: stream, reviewKV: kv,
		auth: auth, shutdownCtx: ctx,
		presence: presenceState{stream: pres},
		inbox: inboxState{
			ackWait: inboxAckWait, maxConsumersPerOwner: defaultMaxConsumersPerOwner, consumerInactiveTTL: defaultConsumerInactiveTTL,
		},
	}
	h := srv.newHandler([]string{"*"})
	ts := httptest.NewServer(h)
	defer ts.Close()

	assertContractCall(t, h, contracts, "error", http.MethodGet, "/api/whoami", "", "", http.StatusUnauthorized)
	assertContractCall(t, h, contracts, "whoami", http.MethodGet, "/api/whoami", "tok_agent", "", http.StatusOK)
	assertContractCall(t, h, contracts, "health", http.MethodGet, "/healthz", "", "", http.StatusOK)

	pubReq := `{"id":"evt_c1","team":"team-a","to_team":"team-b","ws":"ws_a","from":"pi_a","kind":"request","trace_id":"trc_1","corr_id":"c_1","summary":"Review"}`
	assertContractCall(t, h, contracts, "publish", http.MethodPost, "/api/events", "tok_agent", pubReq, http.StatusAccepted)

	// Inbox manual-ack (has ack_token) vs auto-ack (omits ack_token).
	inboxMan := assertContractCall(t, h, contracts, "inbox_manual_ack", http.MethodGet, "/api/inbox?team=team-b&consumer=c_man&max=1&wait=1s", "tok_recv", "", http.StatusOK)
	var parsedMan api.InboxResponse
	if err := json.Unmarshal(inboxMan, &parsedMan); err != nil || parsedMan.Messages[0].AckToken == "" {
		t.Fatalf("expected ack_token on manual pull: %s", inboxMan)
	}

	ackReq := `{"ack_token":"` + parsedMan.Messages[0].AckToken + `","action":"ack"}`
	assertContractCall(t, h, contracts, "inbox_ack", http.MethodPost, "/api/inbox/ack", "tok_recv", ackReq, http.StatusOK)

	// Create c_auto from live tail before publishing evt_c2 so auto_ack pulls only evt_c2.
	expectStatus(t, http.MethodGet, ts.URL+"/api/inbox?team=team-b&consumer=c_auto&deliver_new=true&max=1&wait=10ms", "tok_recv", "", http.StatusOK)
	pubReq2 := `{"id":"evt_c2","team":"team-a","to_team":"team-b","ws":"ws_a","from":"pi_a","kind":"request","summary":"Auto"}`
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok_agent", pubReq2, http.StatusAccepted)
	inboxAuto := assertContractCall(t, h, contracts, "inbox_auto_ack", http.MethodGet, "/api/inbox?team=team-b&consumer=c_auto&auto_ack=true&max=1&wait=1s", "tok_recv", "", http.StatusOK)
	if strings.Contains(string(inboxAuto), `"ack_token"`) {
		t.Fatalf("auto_ack response must omit ack_token: %s", inboxAuto)
	}

	assertContractCall(t, h, contracts, "consumers", http.MethodGet, "/api/consumers", "tok_op", "", http.StatusOK)
	delName := "inb_6_team-b_c_auto"
	assertContractCall(t, h, contracts, "delete_consumer", http.MethodDelete, "/api/consumers/"+delName, "tok_op", "", http.StatusOK)

	hbReq := `{"id":"evt_hb1","team":"team-a","ws":"ws_a","from":"pi_a","kind":"event","event_type":"heartbeat","state":"idle","summary":"ready"}`
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok_agent", hbReq, http.StatusAccepted)
	assertContractCall(t, h, contracts, "presence", http.MethodGet, "/api/presence", "tok_op", "", http.StatusOK)

	art1 := `{"id":"evt_art_c1","team":"team-a","to_team":"team-b","ws":"ws_a","from":"pi_a","kind":"artifact","artifact_type":"spec","state":"pending_review","trace_id":"trc_1","corr_id":"c_a1","summary":"Draft 1"}`
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok_agent", art1, http.StatusAccepted)
	assertContractCall(t, h, contracts, "reviews", http.MethodGet, "/api/reviews", "tok_op", "", http.StatusOK)

	art2 := `{"id":"evt_art_c2","team":"team-a","to_team":"team-b","ws":"ws_a","from":"pi_a","kind":"artifact","artifact_type":"spec","state":"pending_review","trace_id":"trc_2","corr_id":"c_a2","summary":"Draft 2"}`
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok_agent", art2, http.StatusAccepted)
	assertContractCall(t, h, contracts, "review_approve", http.MethodPost, "/api/reviews/evt_art_c1/approve", "tok_op", `{}`, http.StatusAccepted)
	assertContractCall(t, h, contracts, "review_reject", http.MethodPost, "/api/reviews/evt_art_c2/reject", "tok_op", `{"feedback":"Needs auth"}`, http.StatusAccepted)

	// Verify approved decision_event item shape regardless of map order.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/reviews", nil)
	req.Header.Set("Authorization", "Bearer tok_op")
	h.ServeHTTP(rec, req)
	var revList api.ReviewsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &revList); err != nil || len(revList.Reviews) != 2 {
		t.Fatalf("unexpected reviews response: %s", rec.Body.String())
	}
	var approvedDoc any
	_ = json.Unmarshal(rec.Body.Bytes(), &approvedDoc)
	wantApproved := contracts["reviews"].(map[string]any)["reviews"].([]any)[1]
	for _, item := range approvedDoc.(map[string]any)["reviews"].([]any) {
		if item.(map[string]any)["draft_id"] == "evt_art_c1" {
			assertKeyShape(t, "reviews.approved", item, wantApproved)
		}
	}

	assertSSEContractFrame(t, ts.URL, contracts, "/api/stream?since_seq=0", `"evt_c1"`, "sse_envelope")
	assertSSEContractFrame(t, ts.URL, contracts, "/api/stream?since_seq=99999", `"reason":"reset"`, "stream_reset")
}

func assertSSEContractFrame(t *testing.T, baseURL string, contracts map[string]any, path, needle, name string) {
	t.Helper()
	out := testutil.ReadSSEPath(t, baseURL, path, "tok_op", 500*time.Millisecond)
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(line, "data:") && strings.Contains(line, needle) {
			var got any
			_ = json.Unmarshal([]byte(strings.TrimPrefix(line, "data:")), &got)
			assertKeyShape(t, name, got, contracts[name])
			return
		}
	}
	t.Fatalf("missing %s (%s) in SSE output:\n%s", name, needle, out)
}

func assertContractCall(t *testing.T, h http.Handler, contracts map[string]any, name, method, path, token, body string, wantStatus int) []byte {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != wantStatus {
		t.Fatalf("%s status=%d want=%d (%s)", name, rec.Code, wantStatus, rec.Body.String())
	}
	var got any
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("%s decode: %v", name, err)
	}
	assertKeyShape(t, name, got, contracts[name])
	return rec.Body.Bytes()
}
