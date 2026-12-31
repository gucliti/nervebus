package main

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
	"github.com/nats-io/nats.go/jetstream"
)

func metricsServer(t *testing.T) (*Server, http.Handler, jetstream.JetStream) {
	t.Helper()
	ctx := context.Background()
	nc, js, stream, err := bus.ConnectAndEnsureStream(ctx, testutil.StartNATS(t), "metrics-js-test")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)
	auth := newAuthStore(map[string]Principal{"tok_op": {Token: "tok_op", Name: "human_op", Role: RoleOperator, AllowedWorkspaces: []string{"*"}}})
	srv := &Server{nc: nc, js: js, stream: stream, auth: auth, shutdownCtx: ctx, metrics: newBridgeMetrics()}
	h := srv.newHandler(nil)
	return srv, h, js
}

func scrape(h http.Handler) string {
	return serveMetricsReq(h, http.MethodGet, "/metrics", "192.0.2.1:9", "tok_op", nil).Body.String()
}

// The gauge is 0 for a caught-up consumer, grows while a message waits unacked, and drops to
// 0 once it is acknowledged. It is read at scrape time.
func TestOldestUnackedAgeGauge(t *testing.T) {
	ctx := context.Background()
	_, h, js := metricsServer(t)
	cons, err := js.CreateOrUpdateConsumer(ctx, bus.StreamName, jetstream.ConsumerConfig{Durable: "age_probe", FilterSubjects: []string{"agents.inbox.>"}, AckPolicy: jetstream.AckExplicitPolicy})
	if err != nil {
		t.Fatal(err)
	}
	const idle = `nervebus_consumer_oldest_unacked_age_seconds{consumer="age_probe"} 0.000`
	if out := scrape(h); !strings.Contains(out, idle) {
		t.Fatalf("a caught-up consumer must report 0:\n%s", out)
	}
	if _, err := js.Publish(ctx, "agents.w.evt.a.working", []byte("{}")); err != nil { // not in the filter
		t.Fatal(err)
	}
	if _, err := js.Publish(ctx, "agents.inbox.t.request", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1200 * time.Millisecond)
	out := scrape(h)
	if strings.Contains(out, idle) || !strings.Contains(out, `nervebus_consumer_oldest_unacked_age_seconds{consumer="age_probe"} `) {
		t.Fatalf("an unacked message must give a positive age:\n%s", out)
	}
	batch, err := cons.Fetch(1, jetstream.FetchMaxWait(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	for m := range batch.Messages() {
		_ = m.DoubleAck(ctx)
	}
	if out := scrape(h); !strings.Contains(out, idle) {
		t.Fatalf("after the ack the gauge must return to 0:\n%s", out)
	}
}

// Advisories are counted from a passive subscription, and unsubscribing stops the count.
func TestAdvisoryCounter(t *testing.T) {
	srv, h, _ := metricsServer(t)
	stop := srv.watchAdvisories()
	if out := scrape(h); !strings.Contains(out, `nervebus_stream_advisory_total{kind="msg_deleted"} 0`) || !strings.Contains(out, `nervebus_stream_advisory_total{kind="max_deliveries"} 0`) {
		t.Fatalf("both series must exist at 0:\n%s", out)
	}
	for subject, want := range map[string]string{
		"$JS.EVENT.ADVISORY.STREAM.MSG_DELETED.AGENTS_STREAM":          `nervebus_stream_advisory_total{kind="msg_deleted"} 1`,
		"$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.AGENTS_STREAM.hub": `nervebus_stream_advisory_total{kind="max_deliveries"} 1`,
	} {
		if err := srv.nc.Publish(subject, []byte(`{"secret":"never logged"}`)); err != nil {
			t.Fatal(err)
		}
		testutil.WaitUntil(t, 3*time.Second, "advisory "+subject, func() bool { return strings.Contains(scrape(h), want) })
	}
	stop()
	_ = srv.nc.Flush()
	if err := srv.nc.Publish("$JS.EVENT.ADVISORY.STREAM.MSG_DELETED.AGENTS_STREAM", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	_ = srv.nc.Flush()
	time.Sleep(200 * time.Millisecond)
	if out := scrape(h); !strings.Contains(out, `nervebus_stream_advisory_total{kind="msg_deleted"} 1`) {
		t.Fatalf("no count after unsubscribe:\n%s", out)
	}
}
