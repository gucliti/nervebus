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
	"github.com/gucliti/nervebus/internal/testutil"
)

func legacyEnvelope(id, kind, state string) string {
	deep := strings.Repeat("[", 9999) + strings.Repeat("]", 9999)
	return `{"id":"` + id + `","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"` + kind +
		`","delivery":"queue","artifact_type":"spec","state":"` + state + `","summary":"legacy","payload":` + deep + `}`
}

func TestWriteJSONEncodeFailure(t *testing.T) {
	t.Parallel()
	rec := httptest.NewRecorder()
	writeJSON(rec, http.StatusOK, map[string]any{"bad": make(chan int)})
	if rec.Code != http.StatusInternalServerError || !strings.Contains(rec.Body.String(), "internal encoding error") {
		t.Fatalf("want 500 JSON error, got %d %q", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("content-type %q", ct)
	}
}

func TestLegacyDeepPayloadEgress(t *testing.T) {
	t.Parallel()
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})
	ctx := context.Background()
	if _, err := srv.js.Publish(ctx, "agents.inbox.platform-team.request", []byte(legacyEnvelope("evt_deep_msg", "request", ""))); err != nil {
		t.Fatal(err)
	}

	// SSE: legacy record is still emitted, sanitized.
	out := testutil.ReadSSEPath(t, ts.URL, "/api/stream?since_seq=0", "tok-board-operator", 500*time.Millisecond)
	if !strings.Contains(out, `"evt_deep_msg"`) || !strings.Contains(out, `_truncated`) || strings.Contains(out, "[[[[[[[[") {
		t.Fatalf("SSE must emit sanitized legacy record, got %.300s", out)
	}
}

func TestLegacyDeepDraftReviews(t *testing.T) {
	t.Parallel()
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})
	ctx := context.Background()
	ids := []string{"evt_deep_apv", "evt_deep_rej", "evt_deep_wd"}
	for _, id := range ids {
		if _, err := srv.reviewKV.Create(ctx, kvDraftPrefix+id, []byte(legacyEnvelope(id, "artifact", "pending_review"))); err != nil {
			t.Fatal(err)
		}
	}
	srv.reviews.snapshotCache().Invalidate()

	body := expectJSON(t, http.MethodGet, ts.URL+"/api/reviews", "tok-board-operator", http.StatusOK)
	var list api.ReviewsResponse
	if err := json.Unmarshal(body, &list); err != nil || len(list.Reviews) != len(ids) {
		t.Fatalf("list: err=%v n=%d", err, len(list.Reviews))
	}
	for _, rv := range list.Reviews {
		if !strings.Contains(string(rv.Draft.Payload), "_truncated") {
			t.Fatalf("draft %s payload not sanitized: %.80s", rv.DraftID, rv.Draft.Payload)
		}
	}
	cached, err := srv.deriveReviews(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, rv := range cached {
		if len(rv.Draft.Payload) < 9999 {
			t.Fatalf("cache entry %s was mutated", rv.DraftID)
		}
	}

	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_deep_apv/approve", "tok-board-operator", `{}`, http.StatusBadRequest)
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_deep_rej/reject", "tok-board-operator", `{"feedback":"too deep"}`, http.StatusAccepted)
	expectStatus(t, http.MethodDelete, ts.URL+"/api/reviews/evt_deep_wd", "tok-board-operator", "", http.StatusOK)
}
