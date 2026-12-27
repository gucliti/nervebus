package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"testing"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
	"github.com/nats-io/nats.go/jetstream"
)

func historyGet(t *testing.T, baseURL, query, token string) (int, api.HistoryResponse) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, baseURL+"/api/history?"+query, nil)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("history GET: %v", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var out api.HistoryResponse
	if resp.StatusCode == http.StatusOK {
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("decode history: %v (%s)", err, raw)
		}
	}
	return resp.StatusCode, out
}

func historyPublish(t *testing.T, baseURL, id, extra string) {
	t.Helper()
	body := `{"id":"` + id + `","team":"team-a","ws":"ws_a","from":"pi_a","kind":"event","state":"idle","summary":"history"` + extra + `}`
	expectStatus(t, http.MethodPost, baseURL+"/api/events", "tok-board-operator", body, http.StatusAccepted)
}

func historyIDs(events []api.SSEEnvelope) []string {
	out := make([]string, 0, len(events))
	for _, ev := range events {
		out = append(out, ev.ID)
	}
	return out
}

func TestHistoryWindowMath(t *testing.T) {
	if first, last := historyWindow(jetstream.StreamState{FirstSeq: 1, LastSeq: 1_000_000, Msgs: 1_000_000}); first != 950_001 || last != 1_000_000 {
		t.Fatalf("1M stream 50k window = %d..%d", first, last)
	}
	if first, last := historyWindow(jetstream.StreamState{FirstSeq: 1, LastSeq: 50_000, Msgs: 50_000}); first != 1 || last != 50_000 {
		t.Fatalf("50k stream window = %d..%d", first, last)
	}
	if first, last := historyWindow(jetstream.StreamState{FirstSeq: 1, LastSeq: 100, Msgs: 100}); first != 1 || last != 100 {
		t.Fatalf("100 stream window = %d..%d", first, last)
	}
	start, end, asc, trunc, empty := historyRange(historyQuery{hasSince: true, sinceSeq: 0}, 950_001, 1_000_000)
	if empty || !asc || !trunc || start != 950_001 || end != 1_000_000 {
		t.Fatalf("below-window since = %d..%d asc=%v trunc=%v empty=%v", start, end, asc, trunc, empty)
	}
	if _, _, _, trunc, empty := historyRange(historyQuery{hasBefore: true, beforeSeq: 950_001}, 950_001, 1_000_000); !trunc || !empty {
		t.Fatalf("below-window before must truncate/empty: trunc=%v empty=%v", trunc, empty)
	}
}

func TestHistoryQueryParsing(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/api/history?limit=9999&since_seq=5", nil)
	q, err := parseHistoryQuery(req)
	if err != nil || q.limit != historyMaxLimit || !q.hasSince || q.sinceSeq != 5 {
		t.Fatalf("history query parse: %+v err=%v", q, err)
	}
	for _, raw := range []string{
		"/api/history?since_seq=1&before_seq=2",
		"/api/history?limit=0",
		"/api/history?limit=x",
		"/api/history?kind=bogus",
	} {
		if _, err := parseHistoryQuery(httptest.NewRequest(http.MethodGet, raw, nil)); err == nil {
			t.Fatalf("expected parse error for %s", raw)
		}
	}
}

func TestHistoryPagingAndAuth(t *testing.T) {
	ts, _ := startBridgeTestServer(t, testBridgeOpts{})
	for i := 1; i <= 25; i++ {
		historyPublish(t, ts.URL, "evt_hist_page_"+strconv.Itoa(i), "")
	}
	// Newest page (descending scan reversed to ascending output).
	code, newest := historyGet(t, ts.URL, "limit=5", "tok-board-operator")
	if code != 200 || newest.WindowFirstSeq != 1 || newest.WindowLastSeq != 25 || len(newest.Events) != 5 || !newest.HasMore || newest.Truncated {
		t.Fatalf("newest page: code=%d resp=%+v", code, newest)
	}
	if got := historyIDs(newest.Events); !reflect.DeepEqual(got, []string{"evt_hist_page_21", "evt_hist_page_22", "evt_hist_page_23", "evt_hist_page_24", "evt_hist_page_25"}) {
		t.Fatalf("newest ids = %v", got)
	}
	code, older := historyGet(t, ts.URL, "before_seq=21&limit=5", "tok-board-operator")
	if code != 200 || !older.HasMore || len(older.Events) != 5 || older.Events[0].ID != "evt_hist_page_16" || older.Events[4].ID != "evt_hist_page_20" {
		t.Fatalf("older page: code=%d resp=%+v", code, older)
	}
	code, since := historyGet(t, ts.URL, "since_seq=10&limit=5", "tok-board-operator")
	if code != 200 || !since.HasMore || len(since.Events) != 5 || since.Events[0].ID != "evt_hist_page_11" || since.Events[4].ID != "evt_hist_page_15" {
		t.Fatalf("since page: code=%d resp=%+v", code, since)
	}
	code, tail := historyGet(t, ts.URL, "since_seq=20&limit=5", "tok-board-operator")
	if code != 200 || tail.HasMore || len(tail.Events) != 5 || tail.Events[0].ID != "evt_hist_page_21" {
		t.Fatalf("since tail: code=%d resp=%+v", code, tail)
	}
	if code, _ := historyGet(t, ts.URL, "limit=1", ""); code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated history: %d", code)
	}
}

func TestHistoryFiltersAndScope(t *testing.T) {
	ts, _ := startBridgeTestServer(t, testBridgeOpts{})
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-board-operator",
		`{"id":"evt_hist_req_a","team":"team-a","to_team":"team-b","ws":"ws_a","from":"pi_a","kind":"request","delivery":"queue","summary":"a to b"}`, 202)
	historyPublish(t, ts.URL, "evt_hist_evt_b", `,"team":"team-b","ws":"ws_b","from":"pi_b"`)
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-board-operator",
		`{"id":"evt_hist_art","team":"team-a","to_team":"team-b","ws":"ws_a","from":"pi_a","kind":"artifact","artifact_type":"spec","state":"pending_review","delivery":"queue","summary":"draft"}`, 202)
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-board-operator",
		`{"id":"evt_hist_req_b","team":"team-b","to_team":"team-a","ws":"ws_b","from":"pi_b","kind":"request","delivery":"queue","summary":"b to a"}`, 202)
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-board-operator",
		`{"id":"evt_hist_cross","team":"platform-team","to_team":"frontend-squad","ws":"core_api","with_ws":"web_ui","from":"pi_api","kind":"request","delivery":"queue","summary":"cross"}`, 202)
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-board-operator",
		`{"id":"evt_hist_cross_pending","team":"platform-team","to_team":"frontend-squad","ws":"core_api","from":"pi_api","kind":"artifact","artifact_type":"spec","state":"pending_review","delivery":"queue","summary":"cross draft"}`, 202)

	code, got := historyGet(t, ts.URL, "team=team-a&limit=100", "tok-board-operator")
	if code != 200 {
		t.Fatalf("team filter: %d", code)
	}
	wantTeam := map[string]bool{"evt_hist_req_a": true, "evt_hist_art": true, "evt_hist_req_b": true}
	seen := map[string]bool{}
	for _, ev := range got.Events {
		seen[ev.ID] = true
	}
	for id := range wantTeam {
		if !seen[id] {
			t.Fatalf("team=team-a missing %s (got %v)", id, historyIDs(got.Events))
		}
	}
	if seen["evt_hist_evt_b"] || seen["evt_hist_cross"] {
		t.Fatalf("team filter included unrelated events: %v", historyIDs(got.Events))
	}
	_, byKind := historyGet(t, ts.URL, "kind=request&limit=100", "tok-board-operator")
	if byKind.Events[0].Kind != bus.KindRequest || byKind.Events[len(byKind.Events)-1].Kind != bus.KindRequest {
		t.Fatalf("kind filter returned non-requests: %v", historyIDs(byKind.Events))
	}
	_, byWS := historyGet(t, ts.URL, "ws=ws_a&limit=100", "tok-board-operator")
	for _, ev := range byWS.Events {
		if ev.WS != "ws_a" && ev.ToWS != "ws_a" {
			t.Fatalf("ws filter included %s (%s)", ev.ID, ev.WS)
		}
	}
	// Agent scope: cross-team deliveries visible, cross-team pending_review hidden.
	_, scoped := historyGet(t, ts.URL, "limit=100", "tok-frontend-agent")
	ids := map[string]bool{}
	for _, ev := range scoped.Events {
		ids[ev.ID] = true
	}
	if !ids["evt_hist_cross"] {
		t.Fatalf("agent scope missing cross-team delivery: %v", historyIDs(scoped.Events))
	}
	if ids["evt_hist_cross_pending"] || ids["evt_hist_req_a"] {
		t.Fatalf("agent scope leaked invisible events: %v", historyIDs(scoped.Events))
	}
}

func TestHistoryHotColdParity(t *testing.T) {
	natsURL := testutil.StartNATS(t)
	ts, srv := startBridgeTestServer(t, testBridgeOpts{natsURL: natsURL})
	for i := 1; i <= 12; i++ {
		historyPublish(t, ts.URL, "evt_hist_hot_"+strconv.Itoa(i), "")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if _, err := srv.ensureSSEShared(ctx); err != nil {
		t.Fatalf("start shared SSE: %v", err)
	}
	// Always-on hub + shared SSE = 2 consumers.
	waitConsumers(t, srv.stream, 2)
	hotCode, hot := historyGet(t, ts.URL, "limit=5", "tok-board-operator")
	if hotCode != 200 || len(hot.Events) != 5 {
		t.Fatalf("hot history: %d %+v", hotCode, hot)
	}
	// Disable the hot pointer for this test only to force the GetMsg path.
	saved := srv.sse.shared.Load()
	srv.sse.shared.Store(nil)
	defer srv.sse.shared.Store(saved)
	coldCode, cold := historyGet(t, ts.URL, "limit=5", "tok-board-operator")
	if coldCode != 200 {
		t.Fatalf("cold history: %d", coldCode)
	}
	if !reflect.DeepEqual(historyIDs(hot.Events), historyIDs(cold.Events)) || hot.HasMore != cold.HasMore || hot.WindowFirstSeq != cold.WindowFirstSeq || hot.WindowLastSeq != cold.WindowLastSeq {
		t.Fatalf("hot/cold mismatch hot=%+v cold=%+v", hot, cold)
	}
	waitConsumers(t, srv.stream, 2)
}

func TestHistoryColdNoConsumer(t *testing.T) {
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})
	historyPublish(t, ts.URL, "evt_hist_cold_1", "")
	historyPublish(t, ts.URL, "evt_hist_cold_2", "")
	// Always-on hub only = 1 consumer (no ephemeral history consumer).
	waitConsumers(t, srv.stream, 1)
	code, resp := historyGet(t, ts.URL, "limit=10", "tok-board-operator")
	if code != 200 || len(resp.Events) != 2 {
		t.Fatalf("cold history: code=%d resp=%+v", code, resp)
	}
	waitConsumers(t, srv.stream, 1)
}

func TestHistoryRestartPreservesStream(t *testing.T) {
	natsURL := testutil.StartNATS(t)
	ts1, _ := startBridgeTestServer(t, testBridgeOpts{natsURL: natsURL, connName: "history-before-restart"})
	historyPublish(t, ts1.URL, "evt_hist_restart_1", "")
	historyPublish(t, ts1.URL, "evt_hist_restart_2", "")
	ts1.Close()
	ts2, _ := startBridgeTestServer(t, testBridgeOpts{natsURL: natsURL, connName: "history-after-restart"})
	code, resp := historyGet(t, ts2.URL, "limit=10", "tok-board-operator")
	if code != 200 || len(resp.Events) != 2 || resp.Events[0].ID != "evt_hist_restart_1" || resp.Events[1].ID != "evt_hist_restart_2" {
		t.Fatalf("history after restart: code=%d resp=%+v", code, resp)
	}
}
