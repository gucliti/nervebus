package main

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
	"github.com/nats-io/nats.go/jetstream"
)

type orderedEnv struct {
	ts     *httptest.Server
	srv    *Server
	stream jetstream.Stream
	js     jetstream.JetStream
}

func newOrderedEnv(t *testing.T) orderedEnv {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	nc, js, stream, err := bus.ConnectAndEnsureStream(ctx, testutil.StartNATS(t), "bridge-ordered")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)
	srv := &Server{nc: nc, js: js, stream: stream, auth: NewDisabledAuth(), shutdownCtx: ctx, metrics: newBridgeMetrics()}
	ts := httptest.NewServer(srv.newHandler([]string{"*"}))
	t.Cleanup(ts.Close)
	return orderedEnv{ts: ts, srv: srv, stream: stream, js: js}
}

func waitConsumers(t *testing.T, st jetstream.Stream, want int) {
	t.Helper()
	testutil.WaitUntil(t, 5*time.Second, "consumers to reach target", func() bool {
		n, err := consumerTotal(st)
		return err == nil && n == want
	})
}

func consumerTotal(st jetstream.Stream) (int, error) {
	info, err := st.Info(context.Background())
	if err != nil {
		return 0, err
	}
	return info.State.Consumers, nil
}

// openSSE connects to /api/stream and waits for the ": connected" preamble.
func openSSE(t *testing.T, base, token string) (*http.Response, *bufio.Reader, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/stream?since_seq=0", nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		cancel()
		t.Fatalf("open stream: %v", err)
	}
	t.Cleanup(cancel)
	if resp.StatusCode != http.StatusOK {
		return resp, nil, cancel
	}
	br := bufio.NewReader(resp.Body)
	if line, err := br.ReadString('\n'); err != nil || !strings.HasPrefix(line, ": connected") {
		cancel()
		t.Fatalf("expected connected preamble, got %q err=%v", line, err)
	}
	return resp, br, cancel
}

func TestWarmHopCleanup(t *testing.T) {
	t.Parallel()
	e := newOrderedEnv(t)
	raw := `{"id":"evt_warm_del","kind":"request","team":"a","to_team":"b","ws":"w1","from":"x","delivery":"queue"}`
	if _, err := e.js.Publish(context.Background(), "agents.inbox.b.request", []byte(raw)); err != nil {
		t.Fatalf("publish: %v", err)
	}
	e.srv.warmHopIndex(context.Background())
	if _, ok := e.srv.hops.lookup("evt_warm_del"); !ok {
		t.Fatal("warm did not load event")
	}
	waitConsumers(t, e.stream, 0)
}
func publishSSERequest(t *testing.T, js jetstream.JetStream, br *bufio.Reader, id string) bool {
	t.Helper()
	raw := `{"id":"` + id + `","kind":"request","delivery":"queue","team":"a","to_team":"b","ws":"w1","from":"x","summary":"s"}`
	if _, err := js.Publish(context.Background(), "agents.inbox.b.request", []byte(raw)); err != nil {
		t.Fatalf("publish %s: %v", id, err)
	}
	return sseDelivers(t, br, id, 5*time.Second)
}

// sseDelivers reports whether needle arrives on br within timeout (false on stream close/timeout).
func sseDelivers(t *testing.T, br *bufio.Reader, needle string, timeout time.Duration) bool {
	t.Helper()
	got := make(chan bool, 1)
	go func() {
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				got <- false
				return
			}
			if strings.Contains(line, needle) {
				got <- true
				return
			}
		}
	}()
	select {
	case ok := <-got:
		return ok
	case <-time.After(timeout):
		return false
	}
}
