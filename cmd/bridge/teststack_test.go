package main

import (
	"context"
	"io"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
)

type testBridgeOpts struct {
	natsURL  string
	connName string
	// hubConfig overrides the default always-on hub settings for the test server.
	hubConfig *hubConfig
}

func startBridgeTestServer(t *testing.T, opts testBridgeOpts) (*httptest.Server, *Server) {
	t.Helper()
	natsURL := opts.natsURL
	if natsURL == "" {
		natsURL = testutil.StartNATS(t)
	}
	connName := opts.connName
	if connName == "" {
		connName = "bridge-test"
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	nc, js, stream, err := bus.ConnectAndEnsureStream(ctx, natsURL, connName)
	if err != nil {
		t.Fatalf("connect %s: %v", connName, err)
	}
	t.Cleanup(func() { nc.Close() })

	reviewKV, err := bus.EnsureReviewKV(ctx, js)
	if err != nil {
		t.Fatalf("ensure review kv %s: %v", connName, err)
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
		metrics:     newBridgeMetrics(),
	}
	hubCfg := hubConfig{}
	if opts.hubConfig != nil {
		hubCfg = *opts.hubConfig
	}
	if hubCfg.ledgerPath == "" {
		dir := t.TempDir()
		hubCfg.ledgerPath = filepath.Join(dir, "ledger.log")
		hubCfg.checkpointPath = filepath.Join(dir, "checkpoint.json")
	}
	h, err := newHub(srv, hubCfg)
	if err != nil {
		t.Fatalf("new hub: %v", err)
	}
	srv.hub = h
	ts := httptest.NewServer(srv.newHandler([]string{"http://127.0.0.1:5173"}))
	t.Cleanup(ts.Close)
	t.Cleanup(func() {
		if err := h.Close(); err != nil {
			t.Logf("hub close: %v", err)
		}
	})
	return ts, srv
}

func expectJSON(t *testing.T, method, url, token string, want int) []byte {
	t.Helper()
	resp := doJSONReq(t, method, url, token, "")
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if resp.StatusCode != want {
		t.Fatalf("%s %s = %d (want %d): %s", method, url, resp.StatusCode, want, body)
	}
	return body
}
