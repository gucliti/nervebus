package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
)

func whoamiClient(t *testing.T, body string) *client.Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/whoami" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return client.New(srv.URL, "tok", 2*time.Second)
}

func TestWaitAutoIdentity(t *testing.T) {
	const agent = `{"auth_enabled":true,"role":"agent","name":"a1","team":"team-a","allowed_workspaces":["wa"],"default_ws":"wa"}`
	cases := []struct {
		name string
		who  string
		opts commonOpts
		want waitTarget
	}{
		{"single-ws agent", agent, commonOpts{}, waitTarget{Team: "team-a", AgentTeam: "team-a", WS: "wa", Agent: "a1"}},
		{"multi-ws agent without default_ws", `{"role":"agent","name":"a1","team":"team-a","allowed_workspaces":["wa","wb"]}`, commonOpts{}, waitTarget{Team: "team-a"}},
		{"agent without name", `{"role":"agent","team":"team-a","default_ws":"wa","allowed_workspaces":["wa"]}`, commonOpts{}, waitTarget{Team: "team-a"}},
		{"operator", `{"role":"operator","name":"human","team":"team-a","default_ws":"wa","allowed_workspaces":["*"]}`, commonOpts{}, waitTarget{Team: "team-a"}},
		{"observer", `{"role":"observer","name":"obs","team":"team-a","default_ws":"wa","allowed_workspaces":["*"]}`, commonOpts{}, waitTarget{Team: "team-a"}},
		{"explicit -team stays team-only", agent, commonOpts{team: "team-b"}, waitTarget{Team: "team-b"}},
	}
	for _, tc := range cases {
		got, err := resolveWaitQuery(context.Background(), whoamiClient(t, tc.who), &tc.opts, waitTarget{})
		if err != nil || got != tc.want {
			t.Errorf("%s: got %+v err=%v, want %+v", tc.name, got, err, tc.want)
		}
	}
}

func TestWaitAutoIdentityMatches(t *testing.T) {
	q := waitTarget{Team: "team-a", AgentTeam: "team-a", WS: "wa", Agent: "a1"}
	mk := func(delivery, toTeam, toWS, to string) *bus.Envelope {
		return &bus.Envelope{Kind: bus.KindRequest, Delivery: delivery, ToTeam: toTeam, ToWS: toWS, To: to}
	}
	for name, env := range map[string]*bus.Envelope{
		"direct":    mk(bus.DeliveryDirect, "team-a", "wa", "a1"),
		"queue":     mk(bus.DeliveryQueue, "team-a", "", ""),
		"broadcast": mk(bus.DeliveryBroadcast, "team-a", "", ""),
	} {
		if !matchWaitTarget(env, q) {
			t.Errorf("%s should match auto identity", name)
		}
	}
	if matchWaitTarget(mk(bus.DeliveryDirect, "team-a", "wa", "other"), q) {
		t.Error("direct to another agent must not match")
	}
}

func TestWaitHeartbeatImmediate(t *testing.T) {
	srv, got := newHeartbeatTestServer(t, http.StatusOK)
	_ = cmdWait(context.Background(), []string{
		"-url", srv.URL, "-team", "team-a", "-ws", "wa", "-agent", "a1",
		"-since", "1", "-presence-interval", "1h", "-timeout", "400ms",
	})
	if n := len(got()); n != 1 {
		t.Fatalf("want exactly 1 immediate heartbeat before the 1h interval, got %d", n)
	}
}

func TestWaitPresenceLoopCancel(t *testing.T) {
	srv, _ := newHeartbeatTestServer(t, http.StatusOK)
	cli := client.New(srv.URL, "tok", 2*time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	stop, err := waitPresenceLoop(ctx, cli, waitTarget{Team: "t", AgentTeam: "t", WS: "w", Agent: "a"}, time.Hour, false)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	done := make(chan struct{})
	go func() { stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("stop hung after immediate cancel")
	}
}

func TestWaitHeartbeatPeriodic(t *testing.T) {
	srv, got := newHeartbeatTestServer(t, http.StatusOK)
	_ = cmdWait(context.Background(), []string{
		"-url", srv.URL, "-team", "team-a", "-ws", "wa", "-agent", "a1",
		"-since", "1", "-presence-interval", "50ms", "-timeout", "400ms",
	})
	if n := len(got()); n < 3 {
		t.Fatalf("want immediate plus periodic heartbeats (>=3), got %d", n)
	}
}
