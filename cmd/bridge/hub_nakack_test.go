package main

import (
	"context"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
)

// ackPending reads the hub durable's ack-pending count from the JetStream server.
func ackPending(t *testing.T, st *hubTestStack) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	c, err := st.srv.js.Consumer(ctx, bus.StreamName, st.durable)
	if err != nil {
		t.Fatalf("consumer: %v", err)
	}
	info, err := c.Info(ctx)
	if err != nil {
		t.Fatalf("consumer info: %v", err)
	}
	return info.NumAckPending
}

// TestNakedDirectAck: a direct message naked while its agent is offline is redriven the
// moment the agent joins. The agent's ack must clear it from JetStream at once, instead of
// leaving it pending until the 30s NAK delay expires and the server redelivers it.
func TestNakedDirectAck(t *testing.T) {
	t.Parallel()
	opts := newRestartOpts(t, "nakack", 5*time.Second)
	opts.ownerlessNakDelay = 30 * time.Second
	st := startHubTest(t, opts)
	publishMail(t, st, bus.DeliveryDirect, "evt_nak_d")
	testutil.WaitUntil(t, 5*time.Second, "direct mail naked", func() bool { return st.hub.naks.Load() >= 1 })

	s := openHubStream(t, st.ts.URL, opts.agents[0].token)
	f := nextHubFrame(t, s, time.Second)
	if f.ID != "evt_nak_d" {
		t.Fatalf("frame = %s", f.ID)
	}
	if _, err := s.st.Ack(context.Background(), []string{"evt_nak_d"}); err != nil {
		t.Fatalf("ack: %v", err)
	}
	testutil.WaitUntil(t, 3*time.Second, "agent ack counted", func() bool { return st.hub.ackedD.Load() >= 1 })
	testutil.WaitUntil(t, 3*time.Second, "JetStream ack-pending cleared", func() bool { return ackPending(t, st) == 0 })
}
