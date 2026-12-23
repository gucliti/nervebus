package main

import (
	"context"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
)

type testBridgeOpts struct {
	natsURL              string
	connName             string
	maxConsumersPerOwner int
	consumerInactiveTTL  time.Duration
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
		inbox: inboxState{
			maxConsumersPerOwner: opts.maxConsumersPerOwner,
			consumerInactiveTTL:  opts.consumerInactiveTTL,
		},
	}
	ts := httptest.NewServer(srv.newHandler([]string{"http://127.0.0.1:5173"}))
	t.Cleanup(ts.Close)
	return ts, srv
}
