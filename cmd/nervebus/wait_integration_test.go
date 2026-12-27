package main

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
	"github.com/gucliti/nervebus/internal/testutil"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func TestMain(m *testing.M) {
	testutil.ClearTestEnv()
	code := m.Run()
	testutil.CleanupTestArtifacts()
	os.Exit(code)
}

func startWaitBridgeProcess(t *testing.T, natsURL string) (string, *client.Client) {
	t.Helper()
	return startBridgeProcess(t, natsURL, "-no-auth")
}

func startBridgeProcess(t *testing.T, natsURL string, extraArgs ...string) (string, *client.Client) {
	t.Helper()
	addr := testutil.StartBridge(t, append([]string{"-nats", natsURL, "-hub-ledger", filepath.Join(t.TempDir(), "hub.log")}, extraArgs...)...).Addr
	return addr, client.New("http://"+addr, "", 5*time.Second)
}

func assertNoClientDurableConsumers(t *testing.T, js jetstream.JetStream) {
	t.Helper()
	stream, err := js.Stream(context.Background(), bus.StreamName)
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	lister := stream.ListConsumers(context.Background())
	for c := range lister.Info() {
		// The bridge's own hub consumer ("hub", the -hub-durable default) is always present;
		// SSE wait/watch must add no durable consumer of their own.
		if c.Config.Durable != "" && c.Config.Durable != "hub" {
			t.Fatalf("expected no durable consumers after SSE waits, found %q", c.Config.Durable)
		}
	}
	if err := lister.Err(); err != nil {
		t.Fatalf("list consumers: %v", err)
	}
}

func TestWaitSSEConcurrent(t *testing.T) {
	natsURL := testutil.StartNATS(t)
	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatalf("connect nats: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}

	addr, cli := startWaitBridgeProcess(t, natsURL)
	startSeq, err := currentLastSeq(context.Background(), cli)
	if err != nil {
		t.Fatalf("currentLastSeq: %v", err)
	}

	waitCtx, waitCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer waitCancel()
	q := waitTarget{Team: "agy-team"}

	var wg sync.WaitGroup
	errs := make([]error, 2)
	got := make([]waitResult, 2)
	for i := range 2 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			got[idx], errs[idx] = waitViaSSE(waitCtx, cli, q, "corr_conc_1", startSeq)
		}(i)
	}
	time.Sleep(150 * time.Millisecond)

	for _, env := range []*bus.Envelope{
		{Team: "team-b", ToTeam: "agy-team", WS: "team-b", From: "pi_b", Kind: bus.KindResponse, CorrID: "other_corr", Summary: "ignore", Delivery: bus.DeliveryQueue},
		{Team: "team-b", ToTeam: "agy-team", WS: "team-b", From: "pi_b", Kind: bus.KindResponse, CorrID: "corr_conc_1", Summary: "both waiters see this", Delivery: bus.DeliveryQueue},
	} {
		if _, err := cli.PublishEvent(context.Background(), env); err != nil {
			t.Fatalf("publish %s: %v", env.CorrID, err)
		}
	}
	wg.Wait()

	for i := range 2 {
		if errs[i] != nil || len(got[i].Messages) != 1 {
			t.Fatalf("waiter %d err=%v got=%+v", i, errs[i], got[i])
		}
		var env bus.Envelope
		if err := json.Unmarshal(got[i].Messages[0].Envelope, &env); err != nil || env.CorrID != "corr_conc_1" {
			t.Fatalf("waiter %d env=%+v err=%v", i, env, err)
		}
	}

	assertNoClientDurableConsumers(t, js)
	if resp, err := http.Get("http://" + addr + "/healthz"); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("healthz check failed: err=%v resp=%v", err, resp)
	} else {
		_ = resp.Body.Close()
	}
}
