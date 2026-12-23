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
		`{"id":"evt_mrep_1","corr_id":"handoff_mrep","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"spec","state":"pending_review","summary":"Multi replica race"}`,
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

func TestPublishFailOutboxRetry(t *testing.T) {
	t.Parallel()
	natsURL := startLocalNATS(t)
	ts, srv := newReplicaBridge(t, natsURL, "bridge-fault")
	faultJS := &failNextPublishJS{JetStream: srv.js}
	srv.js = faultJS

	expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok-frontend-agent",
		`{"id":"evt_fault_1","corr_id":"handoff_fault","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"pi_fe","kind":"artifact","artifact_type":"spec","state":"pending_review","summary":"Fault test"}`,
		http.StatusAccepted)

	// Inject publish failure after KV claim succeeds: bridge returns 503 and preserves outbox claim.
	faultJS.failNext.Store(true)
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_fault_1/approve", "tok-board-operator", `{}`, http.StatusServiceUnavailable)

	// Claim is still intact (not deleted), so a rival reject gets 409 Conflict.
	expectStatus(t, http.MethodPost, ts.URL+"/api/reviews/evt_fault_1/reject", "tok-board-operator", `{"feedback":"rival"}`, http.StatusConflict)

	// Subsequent GET /api/reviews triggers async outbox healing and delivers once.
	expectStatus(t, http.MethodGet, ts.URL+"/api/reviews", "tok-board-operator", "", http.StatusOK)
	waitOutboxHealed(t, srv.reviewKV, "evt_fault_1")
	_, msgs := pullTeamInbox(t, ts.URL, "platform-team", "tok-platform-agent")
	if len(msgs) != 1 || !strings.Contains(string(msgs[0].Envelope), `"corr_id":"handoff_fault"`) {
		t.Fatalf("expected 1 outbox-healed message with handoff_fault, got %+v", msgs)
	}
}
