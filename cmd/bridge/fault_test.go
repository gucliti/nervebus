package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"

	"github.com/nats-io/nats.go/jetstream"
)

type failNextPublishJS struct {
	jetstream.JetStream
	failNext atomic.Bool
}

func (f *failNextPublishJS) Publish(ctx context.Context, subject string, payload []byte, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	if f.failNext.Swap(false) {
		return nil, errors.New("injected jetstream publish failure")
	}
	return f.JetStream.Publish(ctx, subject, payload, opts...)
}

func startLocalNATS(t *testing.T) string {
	t.Helper()
	return testutil.StartNATS(t)
}

func newReplicaBridge(t *testing.T, natsURL, name string) (*httptest.Server, *Server) {
	t.Helper()
	return startBridgeTestServer(t, testBridgeOpts{natsURL: natsURL, connName: name})
}

func TestMultiReplicaReviewCAS(t *testing.T) {
	t.Parallel()
	natsURL := startLocalNATS(t)
	ts1, _ := newReplicaBridge(t, natsURL, "bridge-replica-1")
	ts2, _ := newReplicaBridge(t, natsURL, "bridge-replica-2")

	expectStatus(t, http.MethodPost, ts1.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_mrep_1","corr_id":"handoff_mrep","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"spec","state":"pending_review","summary":"Multi replica race","delivery":"queue"}`,
		http.StatusAccepted)

	const total = 10
	start := make(chan struct{})
	codes := make(chan int, total)
	var wg sync.WaitGroup
	for i := range total {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			base := ts1.URL
			if idx%2 == 1 {
				base = ts2.URL
			}
			url, body := base+"/api/reviews/evt_mrep_1/approve", `{}`
			if idx >= total/2 {
				url, body = base+"/api/reviews/evt_mrep_1/reject", `{"feedback":"reject race"}`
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
			t.Fatalf("unexpected multi-replica status: %d", code)
		}
	}
	if accepted != 1 || conflicts != total-1 {
		t.Fatalf("expected 1 accepted and %d conflicts across 2 replicas, got accepted=%d conflicts=%d", total-1, accepted, conflicts)
	}
}

func setupFailedApproveDraft(t *testing.T, suffix, draftID, corrID string) (*httptest.Server, *Server) {
	t.Helper()
	natsURL := startLocalNATS(t)
	ts, srv := newReplicaBridge(t, natsURL, suffix)
	faultJS := &failNextPublishJS{JetStream: srv.js}
	srv.js = faultJS
	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"`+draftID+`","corr_id":"`+corrID+`","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","delivery":"queue","artifact_type":"spec","state":"pending_review","summary":"Fault test"}`,
		http.StatusAccepted)
	faultJS.failNext.Store(true)
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/"+draftID+"/approve", "tok-board-operator", `{}`, http.StatusServiceUnavailable)
	return ts, srv
}

func assertFailedApproveHeals(t *testing.T, suffix, draftID, corrID string, trigger func(*httptest.Server, *Server)) {
	t.Helper()
	ts, srv := setupFailedApproveDraft(t, suffix, draftID, corrID)
	trigger(ts, srv)
	waitOutboxHealed(t, srv.reviewKV, draftID)
	out := testutil.ReadSSEPath(t, ts.URL, "/api/stream?since_seq=0", "tok-platform-agent", 500*time.Millisecond)
	wantID := `"id":"evt_apv_` + draftID + `"`
	wantCorr := `"corr_id":"` + corrID + `"`
	var matches int
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(line, "data:") && strings.Contains(line, wantID) && strings.Contains(line, wantCorr) {
			matches++
		}
	}
	if matches != 1 {
		t.Fatalf("expected exactly 1 healed approval event (%s, %s), got %d:\n%s", wantID, wantCorr, matches, out)
	}
}

func TestPublishFailOutboxRetry(t *testing.T) {
	t.Parallel()
	t.Run("get_reviews_heals", func(t *testing.T) {
		assertFailedApproveHeals(t, "bridge-fault", "evt_fault_1", "handoff_fault", func(ts *httptest.Server, _ *Server) {
			expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_fault_1/reject", "tok-board-operator", `{"feedback":"rival"}`, http.StatusConflict)
			expectStatus(t, http.MethodGet, ts.URL+"/api/reviews", "tok-board-operator", "", http.StatusOK)
		})
	})
	t.Run("background_retry_heals", func(t *testing.T) {
		assertFailedApproveHeals(t, "bridge-fault-bg", "evt_fault_bg_1", "handoff_bg", func(_ *httptest.Server, srv *Server) {
			srv.reconcileDueRetries(context.Background(), time.Now())
			srv.reviews.reconcileWG.Wait()
		})
	})
}

func TestDraftKVFirst(t *testing.T) {
	t.Parallel()
	natsURL := startLocalNATS(t)
	_, srv := newReplicaBridge(t, natsURL, "bridge-draft-kv")
	faultJS := &failNextPublishJS{JetStream: srv.js}
	srv.js = faultJS
	faultJS.failNext.Store(true)

	// Stream failure after KV persist keeps the draft safely in KV (no TOCTOU delete,
	// no ghost draft) and returns the draft ID so retry or withdraw works cleanly.
	draft := &bus.Envelope{Team: "frontend-squad", ToTeam: "platform-team", WS: "web_ui", From: "pi_fe", Kind: bus.KindArtifact, State: bus.StatePendingReview, Summary: "retry me", Delivery: bus.DeliveryQueue}
	_, _, err := srv.routeAndPublishEvent(context.Background(), draft)
	if err == nil || !strings.Contains(err.Error(), draft.ID) {
		t.Fatalf("expected publish error naming draft ID %q, got %v", draft.ID, err)
	}
	if _, gerr := srv.reviewKV.Get(context.Background(), kvDraftPrefix+draft.ID); gerr != nil {
		t.Fatalf("expected KV draft retained after ambiguous publish failure, got err=%v", gerr)
	}

	// Retrying with the same draft ID is idempotent in KV and delivers once on stream.
	if _, ack, rerr := srv.routeAndPublishEvent(context.Background(), draft); rerr != nil || ack.Sequence == 0 {
		t.Fatalf("expected idempotent retry success, got ack=%v err=%v", ack, rerr)
	}
}
