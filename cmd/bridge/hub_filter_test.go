package main

import (
	"context"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
	"github.com/nats-io/nats.go/jetstream"
)

// A durable hub consumer created with the old single filter "agents.>" is updated in place to
// the mail filters: its unacked message is redelivered, the unread mail still arrives, and a
// state event is never delivered.
func TestHubFilterUpgrade(t *testing.T) {
	ctx := context.Background()
	nc, js, _, err := bus.ConnectAndEnsureStream(ctx, testutil.StartNATS(t), "hub-filter-upgrade")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	cfg := jetstream.ConsumerConfig{Durable: "hub", FilterSubject: "agents.>", AckPolicy: jetstream.AckExplicitPolicy, AckWait: time.Second, MaxAckPending: 1000, DeliverPolicy: jetstream.DeliverAllPolicy}
	old, err := js.CreateOrUpdateConsumer(ctx, bus.StreamName, cfg)
	if err != nil {
		t.Fatal(err)
	}
	subjects := []string{"agents.inbox.t.request", "agents.w.evt.a.working", "agents.direct.t.w.a.request", "agents.bcast.t.request", "agents.inbox.t.response"}
	for _, s := range subjects {
		if _, err := js.Publish(ctx, s, []byte("{}")); err != nil {
			t.Fatal(err)
		}
	}
	batch, err := old.Fetch(3, jetstream.FetchMaxWait(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	for m := range batch.Messages() { // ack the first two (inbox, event); leave the direct one unacked
		if m.Subject() != "agents.direct.t.w.a.request" {
			_ = m.Ack()
		}
	}
	cfg.FilterSubject, cfg.FilterSubjects = "", hubFilterSubjects
	upgraded, err := js.CreateOrUpdateConsumer(ctx, bus.StreamName, cfg)
	if err != nil {
		t.Fatalf("in-place filter upgrade must succeed: %v", err)
	}
	got := map[string]bool{}
	deadline := time.Now().Add(4 * time.Second)
	for len(got) < 3 && time.Now().Before(deadline) {
		next, err := upgraded.Fetch(5, jetstream.FetchMaxWait(500*time.Millisecond))
		if err != nil {
			continue
		}
		for m := range next.Messages() {
			got[m.Subject()] = true
			_ = m.Ack()
		}
	}
	for _, want := range []string{"agents.direct.t.w.a.request", "agents.bcast.t.request", "agents.inbox.t.response"} {
		if !got[want] {
			t.Errorf("after the upgrade %s was not delivered: %v", want, got)
		}
	}
	if got["agents.w.evt.a.working"] {
		t.Errorf("a state event must not reach the hub consumer: %v", got)
	}
}
