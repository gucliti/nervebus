package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
)

// rejoinServer answers heartbeats like the bridge: gen0 is rejected after a leave or once a
// rejoin opened a generation, and a rejoin returns sequence 42 as the new generation.
type rejoinServer struct {
	*httptest.Server
	mu       sync.Mutex
	events   []bus.Envelope
	hubOwned bool
}

func newRejoinServer(t *testing.T, hubOwned bool) *rejoinServer {
	t.Helper()
	s := &rejoinServer{hubOwned: hubOwned}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var env bus.Envelope
		_ = json.Unmarshal(raw, &env)
		s.mu.Lock()
		s.events = append(s.events, env)
		gen := uint64(42)
		s.mu.Unlock()
		switch env.EventType {
		case bus.EventTypeRejoin:
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"id":"evt_rj","subject":"s","seq":42}`)
		default:
			if s.hubOwned || env.PresenceGen != gen {
				http.Error(w, `{"error":"presence lease was released (agent left); send event_type=join or rejoin"}`, http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"id":"evt_hb","subject":"s","seq":43}`)
		}
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *rejoinServer) snapshot() []bus.Envelope {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]bus.Envelope(nil), s.events...)
}

// wait -rejoin recovers once, retries with the returned seq and keeps using it.
func TestWaitRejoinRecovers(t *testing.T) {
	s := newRejoinServer(t, false)
	cli := client.New(s.URL, "tok", 2*time.Second)
	q := waitTarget{Team: "t", AgentTeam: "t", WS: "w", Agent: "a", AutoRejoin: true}
	ctx, cancel := context.WithCancel(context.Background())
	var stop func()
	stderr := runWithStderrFile(t, func() {
		var err error
		stop, err = waitPresenceLoop(ctx, cli, q, 25*time.Millisecond, false)
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(120 * time.Millisecond)
		cancel()
		stop()
	})
	var rejoins, gen42, gen0 int
	for _, e := range s.snapshot() {
		switch {
		case e.EventType == bus.EventTypeRejoin && e.Kind == bus.KindEvent && e.State == bus.StateIdle:
			rejoins++
			if e.Summary != "agent rejoined" || e.Team != "t" || e.WS != "w" || e.From != "a" {
				t.Fatalf("unexpected rejoin envelope: %+v", e)
			}
		case e.EventType == bus.EventTypeHeartbeat && e.PresenceGen == 42:
			gen42++
		case e.EventType == bus.EventTypeHeartbeat && e.PresenceGen == 0:
			gen0++
		}
	}
	if rejoins != 1 || gen0 != 1 || gen42 < 2 {
		t.Fatalf("want one rejoin, one failed gen0 attempt and periodic gen42 heartbeats; got rejoins=%d gen0=%d gen42=%d", rejoins, gen0, gen42)
	}
	if !strings.Contains(stderr, "notice: wait rejoined") || !strings.Contains(stderr, "presence_gen 42") {
		t.Fatalf("missing rejoin notice: %q", stderr)
	}
	if strings.Contains(stderr, "hint:") {
		t.Fatalf("-rejoin must not print the manual hint: %q", stderr)
	}
}

// A hub-owned lease that still rejects heartbeats after one auto-rejoin stops cleanly.
func TestWaitRejoinOwnedStops(t *testing.T) {
	s := newRejoinServer(t, true)
	cli := client.New(s.URL, "tok", 2*time.Second)
	q := waitTarget{Team: "t", AgentTeam: "t", WS: "w", Agent: "a", AutoRejoin: true}
	ctx, cancel := context.WithCancel(context.Background())
	stop, err := waitPresenceLoop(ctx, cli, q, time.Hour, false)
	if err != nil {
		t.Fatal(err)
	}
	// The loop stops by itself after the single rejoin; give it time to prove it does not tick again.
	time.Sleep(150 * time.Millisecond)
	cancel()
	stop()
	events := s.snapshot()
	var rejoins int
	for _, e := range events {
		if e.EventType == bus.EventTypeRejoin {
			rejoins++
		}
	}
	if rejoins != 1 || len(events) != 3 {
		t.Fatalf("want 1 rejoin and 2 heartbeat attempts total, got %d events %+v", len(events), events)
	}
}

func TestWaitRejoinFlagValidation(t *testing.T) {
	ctx := context.Background()
	if err := cmdWait(ctx, []string{"-rejoin", "-presence-gen", "3"}); err == nil || !strings.Contains(err.Error(), "presence-gen") {
		t.Fatalf("-rejoin with -presence-gen must be rejected, got %v", err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/whoami" {
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, `{"role":"operator","name":"op","team":"team-a","allowed_workspaces":["*"]}`)
	}))
	defer srv.Close()
	err := cmdWait(ctx, []string{"-url", srv.URL, "-token", "tok", "-rejoin", "-team", "team-a", "-since", "1"})
	if err == nil || !strings.Contains(err.Error(), "direct identity") {
		t.Fatalf("-rejoin without direct identity must be rejected, got %v", err)
	}
}

// reply -stdin with a direct target override keeps the incoming trace_id and corr_id.
func TestReplyStdinIDs(t *testing.T) {
	var got bus.Envelope
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/whoami":
			_, _ = io.WriteString(w, `{"role":"agent","name":"me","team":"me-team","allowed_workspaces":["mw"],"default_ws":"mw"}`)
		case "/api/events":
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &got)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"id":"evt_reply","subject":"s","seq":9}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	for _, k := range []string{"MSGBUS_TRACE_ID", "MSGBUS_CORR_ID", "MSGBUS_EVENT_ID", "MSGBUS_FROM_TEAM", "MSGBUS_FROM_WS", "MSGBUS_FROM", "MSGBUS_DELIVERY", "MSGBUS_REPLY_TO_MODE"} {
		t.Setenv(k, "")
	}
	origin := `{"id":"evt_orig","team":"target-t","ws":"target-w","from":"target-a","kind":"request","delivery":"queue","trace_id":"trc_keep","corr_id":"corr_keep"}`
	err := cmdReplyFrom(context.Background(), []string{
		"-url", srv.URL, "-token-file", "", "-stdin", "-delivery", "direct",
		"-to-team", "target-t", "-to-ws", "target-w", "-to", "target-a", "-trace", "", "-corr", "", "APPROVE ok",
	}, strings.NewReader(origin))
	if err != nil {
		t.Fatalf("reply: %v", err)
	}
	if got.TraceID != "trc_keep" || got.CorrID != "corr_keep" {
		t.Fatalf("trace_id/corr_id lost: %+v", got)
	}
	if got.Kind != bus.KindResponse || got.Delivery != bus.DeliveryDirect || got.ToTeam != "target-t" || got.ToWS != "target-w" || got.To != "target-a" {
		t.Fatalf("target override not applied: %+v", got)
	}
	if got.ParentID != "evt_orig" || got.Summary != "APPROVE ok" {
		t.Fatalf("reply envelope fields wrong: %+v", got)
	}
}
