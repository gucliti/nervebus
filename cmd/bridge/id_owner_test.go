package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/gucliti/nervebus/internal/api"
)

func postEvent(t *testing.T, base, token, body string) (int, api.PublishResponse, string) {
	t.Helper()
	resp := doJSONReq(t, http.MethodPost, base+"/api/events", token, body)
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var out api.PublishResponse
	_ = json.Unmarshal(raw, &out)
	return resp.StatusCode, out, string(raw)
}

const (
	frontReq = `{"id":"evt_sq_1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"request","summary":"mine","delivery":"queue"}`
	platReq  = `{"id":"evt_sq_1","team":"platform-team","to_team":"frontend-squad","ws":"core_api","from":"pi_api","kind":"request","summary":"squat","delivery":"queue"}`
)

func TestMsgIDOwner(t *testing.T) {
	t.Parallel()
	ts, _ := startBridgeTestServer(t, testBridgeOpts{})
	code, first, body := postEvent(t, ts.URL, "tok-frontend-agent", frontReq)
	if code != http.StatusAccepted || first.Duplicate {
		t.Fatalf("first publish: %d %s", code, body)
	}
	if code, _, body := postEvent(t, ts.URL, "tok-platform-agent", platReq); code != http.StatusConflict {
		t.Fatalf("cross-team squat must be 409, got %d %s", code, body)
	}
	code, again, body := postEvent(t, ts.URL, "tok-frontend-agent", frontReq)
	if code != http.StatusAccepted || !again.Duplicate || again.Seq != first.Seq {
		t.Fatalf("same-owner retry must stay a 202 duplicate: %d %s", code, body)
	}
}

const draftBody = `{"id":"d_own_1","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"spec","state":"pending_review","summary":"draft","delivery":"queue"}`

func TestDraftIDOwner(t *testing.T) {
	t.Parallel()
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})
	if code, _, body := postEvent(t, ts.URL, "tok-frontend-agent", draftBody); code != http.StatusAccepted {
		t.Fatalf("draft: %d %s", code, body)
	}
	// Same owner may retry while pending.
	if code, _, body := postEvent(t, ts.URL, "tok-frontend-agent", draftBody); code != http.StatusAccepted {
		t.Fatalf("pending retry: %d %s", code, body)
	}
	other := strings.NewReplacer(`"frontend-squad"`, `"platform-team"`, `"platform-team","ws"`, `"frontend-squad","ws"`, "web_ui", "core_api", "pi_fe", "pi_api").Replace(draftBody)
	if code, _, body := postEvent(t, ts.URL, "tok-platform-agent", other); code != http.StatusConflict {
		t.Fatalf("other owner must be 409, got %d %s", code, body)
	}
	expectStatus(t, http.MethodDelete, ts.URL+"/api/reviews/d_own_1", "tok-frontend-agent", "", http.StatusOK)
	before, err := srv.stream.Info(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	code, _, body := postEvent(t, ts.URL, "tok-frontend-agent", draftBody)
	if code != http.StatusConflict || !strings.Contains(body, "withdrawn") {
		t.Fatalf("resubmit after withdraw must be 409 naming the status, got %d %s", code, body)
	}
	after, _ := srv.stream.Info(context.Background())
	if after.State.Msgs != before.State.Msgs {
		t.Fatalf("resubmit leaked a message to the stream: %d -> %d", before.State.Msgs, after.State.Msgs)
	}
}

func TestCorruptDecisionAgrees(t *testing.T) {
	t.Parallel()
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})
	ctx := context.Background()
	if _, err := srv.reviewKV.Create(ctx, kvDraftPrefix+"d_bad_1", []byte(strings.Replace(draftBody, "d_own_1", "d_bad_1", 1))); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.reviewKV.Put(ctx, kvDecisionPrefix+"d_bad_1", []byte("{not-json")); err != nil {
		t.Fatal(err)
	}
	srv.reviews.snapshotCache().Invalidate()
	var list api.ReviewsResponse
	if err := json.Unmarshal(expectJSON(t, http.MethodGet, ts.URL+"/api/reviews", "tok-board-operator", http.StatusOK), &list); err != nil {
		t.Fatal(err)
	}
	for _, rv := range list.Reviews {
		if rv.DraftID == "d_bad_1" {
			t.Fatal("corrupt record must be skipped in the list")
		}
	}
	for _, c := range []struct{ method, path, body string }{
		{http.MethodPost, "/api/reviews/d_bad_1/approve", `{}`},
		{http.MethodPost, "/api/reviews/d_bad_1/reject", `{"feedback":"x"}`},
		{http.MethodDelete, "/api/reviews/d_bad_1", ""},
	} {
		resp := doJSONReq(t, c.method, ts.URL+c.path, "tok-board-operator", c.body)
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusInternalServerError || !strings.Contains(string(raw), "d_bad_1") {
			t.Fatalf("%s %s: want 500 naming the draft, got %d %s", c.method, c.path, resp.StatusCode, raw)
		}
	}
}

func TestDraftOverMsgID(t *testing.T) {
	t.Parallel()
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})
	ctx := context.Background()
	if code, _, body := postEvent(t, ts.URL, "tok-frontend-agent", frontReq); code != http.StatusAccepted {
		t.Fatalf("seed message: %d %s", code, body)
	}
	asDraft := func(team, to, ws, from string) string {
		return `{"id":"evt_sq_1","team":"` + team + `","to_team":"` + to + `","ws":"` + ws + `","from":"` + from + `","kind":"artifact","delivery":"queue","artifact_type":"spec","state":"pending_review","summary":"d"}`
	}
	// Other team and same owner (non-review message id) are both refused with no ghost draft.
	for _, c := range []struct{ token, body string }{
		{"tok-platform-agent", asDraft("platform-team", "frontend-squad", "core_api", "pi_api")},
		{"tok-frontend-agent", asDraft("frontend-squad", "platform-team", "web_ui", "pi_fe")},
	} {
		if code, _, body := postEvent(t, ts.URL, c.token, c.body); code != http.StatusConflict {
			t.Fatalf("draft over a message id must be 409, got %d %s", code, body)
		}
		if _, err := srv.reviewKV.Get(ctx, kvDraftPrefix+"evt_sq_1"); err == nil {
			t.Fatal("rejected publish left a ghost draft in KV")
		}
	}
	var list api.ReviewsResponse
	if err := json.Unmarshal(expectJSON(t, http.MethodGet, ts.URL+"/api/reviews", "tok-board-operator", http.StatusOK), &list); err != nil || len(list.Reviews) != 0 {
		t.Fatalf("no draft may be listed: %v %+v", err, list.Reviews)
	}
}
