package main

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
)

func healthEpoch(t *testing.T, baseURL string) string {
	t.Helper()
	var h map[string]any
	if err := json.Unmarshal(expectJSON(t, http.MethodGet, baseURL+"/healthz", "", http.StatusOK), &h); err != nil {
		t.Fatalf("unmarshal healthz: %v", err)
	}
	epoch, _ := h["stream_epoch"].(string)
	if epoch == "" {
		t.Fatalf("healthz has no stream_epoch: %+v", h)
	}
	return epoch
}

// stream_epoch is the JetStream stream creation time: stable across a bridge restart on the
// same store, and different once AGENTS_STREAM is deleted and recreated.
func TestHealthzStreamEpoch(t *testing.T) {
	natsURL := testutil.StartNATS(t)
	ts1, _ := startBridgeTestServer(t, testBridgeOpts{natsURL: natsURL, connName: "epoch-1"})
	first := healthEpoch(t, ts1.URL)
	ts1.Close()

	ts2, _ := startBridgeTestServer(t, testBridgeOpts{natsURL: natsURL, connName: "epoch-2"})
	if again := healthEpoch(t, ts2.URL); again != first {
		t.Fatalf("stream_epoch changed across restart on the same store: %q -> %q", first, again)
	}
	ts2.Close()

	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatalf("nats connect: %v", err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	ctx := context.Background()
	if err := js.DeleteStream(ctx, bus.StreamName); err != nil {
		t.Fatalf("delete stream: %v", err)
	}
	if _, err := js.CreateOrUpdateStream(ctx, bus.StreamConfig()); err != nil {
		t.Fatalf("recreate stream: %v", err)
	}

	ts3, _ := startBridgeTestServer(t, testBridgeOpts{natsURL: natsURL, connName: "epoch-3"})
	if recreated := healthEpoch(t, ts3.URL); recreated == first {
		t.Fatalf("stream_epoch did not change after delete+recreate: %q", recreated)
	}
}
