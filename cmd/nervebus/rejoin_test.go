package main

import (
	"context"
	"encoding/json"
	"fmt"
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

// presenceBridge is a minimal lease model of the bridge: gen0 until leave, then a rejoin opens a
// generation equal to its seq, and only that generation may heartbeat.
type presenceBridge struct {
	*httptest.Server
	mu       sync.Mutex
	seq      uint64
	gen      uint64
	released bool
	posts    []bus.Envelope
}

func newPresenceBridge(t *testing.T) *presenceBridge {
	t.Helper()
	b := &presenceBridge{seq: 10}
	b.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/events" {
			http.NotFound(w, r)
			return
		}
		raw, _ := io.ReadAll(r.Body)
		var env bus.Envelope
		if err := json.Unmarshal(raw, &env); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		b.mu.Lock()
		defer b.mu.Unlock()
		b.posts = append(b.posts, env)
		b.seq++
		switch env.EventType {
		case bus.EventTypeLeave:
			b.released = true
		case bus.EventTypeRejoin:
			b.released, b.gen = false, b.seq
		case bus.EventTypeHeartbeat:
			if b.released || env.PresenceGen != b.gen {
				http.Error(w, `{"error":"presence lease was released (agent left); send event_type=join or rejoin"}`, http.StatusBadRequest)
				return
			}
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = fmt.Fprintf(w, `{"id":"evt_%d","subject":"s","seq":%d}`, b.seq, b.seq)
	}))
	t.Cleanup(b.Close)
	return b
}

// last returns the newest envelope received, or the zero value before the first request.
func (b *presenceBridge) last() (env bus.Envelope) {
	b.mu.Lock()
	n := len(b.posts)
	if n > 0 {
		env = b.posts[n-1]
	}
	b.mu.Unlock()
	return env
}

func idArgs(b *presenceBridge, rest ...string) []string {
	return append([]string{"-url", b.URL, "-team", "team-a", "-ws", "ws", "-agent", "agent"}, rest...)
}

func TestRejoinPayload(t *testing.T) {
	for _, tc := range []struct {
		name         string
		pos          []string
		state, sum   string
		wantErrState string
	}{
		{"defaults", nil, "idle", "agent rejoined", ""},
		{"working with summary", []string{"working", "back", "online"}, "working", "back online", ""},
		{"idle with summary", []string{"idle", "ready"}, "idle", "ready", ""},
		{"invalid state", []string{"blocked"}, "", "", "blocked"},
	} {
		b := newPresenceBridge(t)
		err := error(nil)
		_ = captureStdout(t, func() error {
			err = cmdRejoin(context.Background(), idArgs(b, tc.pos...))
			return nil
		})
		if tc.wantErrState != "" {
			if err == nil || !strings.Contains(err.Error(), tc.wantErrState) || len(b.posts) != 0 {
				t.Fatalf("%s: want rejection of %q before any request, err=%v posts=%d", tc.name, tc.wantErrState, err, len(b.posts))
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		got := b.last()
		if got.Kind != bus.KindEvent || got.EventType != bus.EventTypeRejoin || got.State != tc.state || got.Summary != tc.sum ||
			got.Team != "team-a" || got.WS != "ws" || got.From != "agent" || got.PresenceGen != 0 {
			t.Fatalf("%s: unexpected envelope %+v", tc.name, got)
		}
	}
}

func TestHeartbeatGenFlag(t *testing.T) {
	b := newPresenceBridge(t)
	b.gen = 0
	_ = captureStdout(t, func() error { return cmdHeartbeat(context.Background(), idArgs(b)) })
	if got := b.last(); got.PresenceGen != 0 || got.EventType != bus.EventTypeHeartbeat || got.State != "idle" || got.Summary != "agent heartbeat" {
		t.Fatalf("default heartbeat must stay gen0: %+v", got)
	}
	b.gen = 7
	_ = captureStdout(t, func() error { return cmdHeartbeat(context.Background(), idArgs(b, "-gen", "7", "working")) })
	if got := b.last(); got.PresenceGen != 7 || got.State != "working" || got.Summary != "working heartbeat" {
		t.Fatalf("-gen 7 must be sent as presence_gen: %+v", got)
	}
	b.mu.Lock()
	raw, _ := json.Marshal(b.posts[0])
	b.mu.Unlock()
	if strings.Contains(string(raw), "presence_gen") {
		t.Fatalf("gen0 must omit presence_gen: %s", raw)
	}
}

// leave -> gen0 heartbeat 400 -> rejoin (seq=N) -> heartbeat -gen N succeeds.
func TestLeaveRejoinHeartbeatFlow(t *testing.T) {
	b := newPresenceBridge(t)
	ctx := context.Background()
	_ = captureStdout(t, func() error { return cmdLeave(ctx, idArgs(b)) })
	if err := cmdHeartbeat(ctx, idArgs(b)); err == nil || !strings.Contains(err.Error(), "400") {
		t.Fatalf("heartbeat after leave must fail with 400, got %v", err)
	}
	out := captureStdout(t, func() error { return cmdRejoin(ctx, idArgs(b)) })
	var resp struct{ Seq uint64 }
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &resp); err != nil || resp.Seq == 0 {
		t.Fatalf("rejoin must print the seq, out=%q err=%v", out, err)
	}
	if err := cmdHeartbeat(ctx, idArgs(b)); err == nil {
		t.Fatal("gen0 heartbeat after rejoin must still fail")
	}
	if err := cmdHeartbeat(ctx, idArgs(b, "-gen", fmt.Sprint(resp.Seq))); err != nil {
		t.Fatalf("heartbeat -gen %d must succeed: %v", resp.Seq, err)
	}
}

func TestWaitHeartbeatLeaseHint(t *testing.T) {
	b := newPresenceBridge(t)
	cli := client.New(b.URL, "", 2*time.Second)
	q := waitTarget{AgentTeam: "team-a", WS: "ws", Agent: "agent", PresenceGen: 5}
	var out strings.Builder

	b.gen = 5
	if !sendWaitHeartbeat(context.Background(), cli, q, &out) || b.last().PresenceGen != 5 || out.Len() != 0 {
		t.Fatalf("matching generation must succeed silently: %+v %q", b.last(), out.String())
	}
	q.PresenceGen = 0
	if sendWaitHeartbeat(context.Background(), cli, q, &out) {
		t.Fatal("a rejected lease must stop the presence loop")
	}
	for _, want := range []string{"400", "nervebus rejoin", "-presence-gen <seq>"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("stderr lacks %q: %q", want, out.String())
		}
	}
	if strings.Count(out.String(), "hint:") != 1 {
		t.Fatalf("exactly one hint line expected: %q", out.String())
	}

	// A permanent 4xx unrelated to the lease stops the loop without the rejoin hint.
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "bad", http.StatusBadRequest) }))
	defer other.Close()
	out.Reset()
	if sendWaitHeartbeat(context.Background(), client.New(other.URL, "", 2*time.Second), q, &out) || strings.Contains(out.String(), "hint:") {
		t.Fatalf("non-lease 400 must stop without a hint: %q", out.String())
	}
}

// wait -presence-gen reaches the startup heartbeat.
func TestWaitPresenceGenFlag(t *testing.T) {
	var (
		mu   sync.Mutex
		seen []bus.Envelope
		once sync.Once
	)
	hb := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz":
			_, _ = io.WriteString(w, `{"ok":true,"last_seq":3}`)
		case "/api/events":
			var env bus.Envelope
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &env)
			mu.Lock()
			seen = append(seen, env)
			mu.Unlock()
			once.Do(func() { close(hb) })
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"id":"evt_hb","subject":"s","seq":4}`)
		case "/api/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, ": connected\n\n")
			w.(http.Flusher).Flush()
			select {
			case <-hb: // deliver the match only after the heartbeat arrived
			case <-r.Context().Done():
				return
			}
			_, _ = io.WriteString(w, msgEvent(4, "e4").chunk)
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	out := captureStdout(t, func() error {
		return cmdWait(context.Background(), []string{"-url", srv.URL, "-team", "team-a", "-ws", "ws", "-agent", "agent", "-corr", "c1", "-presence-gen", "9", "-timeout", "3s"})
	})
	mu.Lock()
	defer mu.Unlock()
	if !strings.Contains(out, "e4") || len(seen) == 0 {
		t.Fatalf("wait must match after one heartbeat: out=%s heartbeats=%d", out, len(seen))
	}
	if seen[0].PresenceGen != 9 || seen[0].EventType != bus.EventTypeHeartbeat {
		t.Fatalf("startup heartbeat must carry presence_gen 9: %+v", seen[0])
	}
}
