package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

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
	natsBin := testutil.FindNATSServer(t)
	port := freePort(t)
	cmd := exec.Command(natsBin, "-a", "127.0.0.1", "-p", fmt.Sprintf("%d", port), "-js", "-sd", t.TempDir())
	if err := cmd.Start(); err != nil {
		t.Fatalf("start nats-server: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	return fmt.Sprintf("nats://127.0.0.1:%d", port)
}

func newReplicaBridge(t *testing.T, natsURL, name string) (*httptest.Server, *Server) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	nc, js, stream, err := bus.ConnectAndEnsureStream(ctx, natsURL, name)
	if err != nil {
		t.Fatalf("connect %s: %v", name, err)
	}
	t.Cleanup(func() { nc.Close() })

	reviewKV, err := bus.EnsureReviewKV(ctx, js)
	if err != nil {
		t.Fatalf("ensure review kv %s: %v", name, err)
	}
	auth, err := LoadAuthFile(filepath.Join("..", "..", "auth.example.json"))
	if err != nil {
		t.Fatalf("load auth: %v", err)
	}
	srv := &Server{nc: nc, js: js, stream: stream, reviewKV: reviewKV, auth: auth, shutdownCtx: ctx}
	ts := httptest.NewServer(srv.newHandler([]string{"http://127.0.0.1:5173"}))
	t.Cleanup(ts.Close)
	return ts, srv
}

func TestMultiReplicaReviewCAS(t *testing.T) {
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

	// Subsequent GET /api/reviews heals the pending_publish claim and delivers exactly once.
	expectStatus(t, http.MethodGet, ts.URL+"/api/reviews", "tok-board-operator", "", http.StatusOK)
	_, msgs := pullTeamInbox(t, ts.URL, "platform-team", "tok-platform-agent")
	if len(msgs) != 1 || !strings.Contains(string(msgs[0].Envelope), `"corr_id":"handoff_fault"`) {
		t.Fatalf("expected 1 outbox-healed message with handoff_fault, got %+v", msgs)
	}
	entry, err := srv.reviewKV.Get(context.Background(), kvDecisionPrefix+"evt_fault_1")
	if err != nil {
		t.Fatalf("get kv: %v", err)
	}
	var dec reviewDecisionRecord
	if err := json.Unmarshal(entry.Value(), &dec); err != nil || dec.PendingPublish {
		t.Fatalf("expected PendingPublish=false after outbox retry, got %+v (err=%v)", dec, err)
	}
}
