package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
)

func runWithStderrFile(t *testing.T, fn func()) string {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "stderr-*")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	orig := os.Stderr
	os.Stderr = f
	defer func() { os.Stderr = orig }()
	fn()
	if _, err := f.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(f); err != nil {
		t.Fatal(err)
	}
	return buf.String()
}

// TestWaitStartupClamp covers Gap 2: startup clamp of future -since / cursor to /healthz last_seq.
func TestWaitStartupClamp(t *testing.T) {
	f := newWaitFixture(t, msgEvent(5, "e5"), msgEvent(11, "e11"))
	f.lastSeq = 10

	var out string
	stderr := runWithStderrFile(t, func() {
		out = captureStdout(t, func() error {
			return cmdWait(context.Background(), []string{"-url", f.URL, "-team", "team-a", "-corr", "c1", "-since", "99", "-timeout", "2s"})
		})
	})
	if !strings.Contains(stderr, "clamping to 10") || !strings.Contains(f.streamQuery(), "since_seq=10") {
		t.Fatalf("expected clamp warning and since_seq=10, stderr=%q query=%q", stderr, f.streamQuery())
	}
	if strings.Contains(out, "e5") || !strings.Contains(out, "e11") {
		t.Fatalf("clamped wait must skip e5 and return e11, got:\n%s", out)
	}

	// Cursor file > last_seq also clamps and warns.
	f2 := newWaitFixture(t, msgEvent(5, "e5"), msgEvent(11, "e11"))
	f2.lastSeq = 10
	cur := filepath.Join(t.TempDir(), "cursor")
	if err := os.WriteFile(cur, []byte("99\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	stderr2 := runWithStderrFile(t, func() {
		out = captureStdout(t, func() error {
			return cmdWait(context.Background(), []string{"-url", f2.URL, "-team", "team-a", "-corr", "c1", "-cursor-file", cur, "-timeout", "2s"})
		})
	})
	if !strings.Contains(stderr2, "clamping to 10") || !strings.Contains(f2.streamQuery(), "since_seq=10") || !strings.Contains(out, "e11") {
		t.Fatalf("cursor clamp failed: stderr=%q query=%q out=%s", stderr2, f2.streamQuery(), out)
	}

	// Missing last_seq or /healthz error fails before SSE.
	var sawStream bool
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/stream" {
			sawStream = true
		}
		if r.URL.Path == "/healthz" {
			_, _ = w.Write([]byte(`{"ok":true}`))
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(bad.Close)
	if err := cmdWait(context.Background(), []string{"-url", bad.URL, "-team", "team-a", "-since", "5", "-timeout", "500ms"}); err == nil || sawStream {
		t.Fatalf("missing last_seq must fail before SSE, err=%v sawStream=%v", err, sawStream)
	}
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/stream" {
			sawStream = true
		}
		http.Error(w, "down", http.StatusServiceUnavailable)
	}))
	t.Cleanup(down.Close)
	if err := cmdWait(context.Background(), []string{"-url", down.URL, "-team", "team-a", "-since", "5", "-timeout", "500ms"}); err == nil || sawStream {
		t.Fatalf("healthz 503 must fail before SSE, err=%v sawStream=%v", err, sawStream)
	}
}

func newHeartbeatTestServer(t *testing.T, status int) (*httptest.Server, func() []bus.Envelope) {
	t.Helper()
	var (
		mu     sync.Mutex
		events []bus.Envelope
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz":
			_, _ = w.Write([]byte(`{"ok":true,"last_seq":1}`))
		case "/api/events":
			var env bus.Envelope
			if err := json.NewDecoder(r.Body).Decode(&env); err == nil {
				mu.Lock()
				events = append(events, env)
				mu.Unlock()
			}
			if status != http.StatusOK {
				http.Error(w, "rejected", status)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"evt_hb","subject":"presence.wa.a1","seq":1}`))
		case "/api/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte(": connected\n\n"))
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		case "/api/inbox":
			t.Errorf("wait must never pull /api/inbox")
			http.NotFound(w, r)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, func() []bus.Envelope {
		mu.Lock()
		defer mu.Unlock()
		return append([]bus.Envelope(nil), events...)
	}
}

// TestWaitHeartbeat covers Gap 3: gen0 idle heartbeats during direct wait and stop conditions.
func TestWaitHeartbeat(t *testing.T) {
	srv, gotEvents := newHeartbeatTestServer(t, http.StatusOK)
	_ = cmdWait(context.Background(), []string{
		"-url", srv.URL, "-team", "team-a", "-ws", "wa", "-agent", "a1",
		"-since", "1", "-presence-interval", "40ms", "-timeout", "160ms",
	})
	evs := gotEvents()
	if len(evs) < 1 {
		t.Fatalf("expected >=1 gen0 idle heartbeat, got %d", len(evs))
	}
	for _, ev := range evs {
		if ev.Kind != bus.KindEvent || ev.EventType != bus.EventTypeHeartbeat || ev.State != bus.StateIdle || ev.Team != "team-a" || ev.WS != "wa" || ev.From != "a1" {
			t.Fatalf("unexpected heartbeat envelope: %+v", ev)
		}
	}
	// Allow any already-dispatched server handler from the final tick to finish decoding.
	time.Sleep(20 * time.Millisecond)
	countAtExit := len(gotEvents())
	time.Sleep(120 * time.Millisecond)
	if len(gotEvents()) != countAtExit {
		t.Fatalf("heartbeats kept firing after wait exit: before=%d after=%d", countAtExit, len(gotEvents()))
	}

	// Disabled with -presence-interval 0.
	srv0, got0 := newHeartbeatTestServer(t, http.StatusOK)
	_ = cmdWait(context.Background(), []string{
		"-url", srv0.URL, "-team", "team-a", "-ws", "wa", "-agent", "a1",
		"-since", "1", "-presence-interval", "0", "-timeout", "120ms",
	})
	if len(got0()) != 0 {
		t.Fatalf("expected 0 heartbeats with -presence-interval 0, got %d", len(got0()))
	}

	// Team-only with explicit -presence-interval errors.
	if err := cmdWait(context.Background(), []string{
		"-url", srv0.URL, "-team", "team-a", "-since", "1", "-presence-interval", "40ms", "-timeout", "80ms",
	}); err == nil || !strings.Contains(err.Error(), "direct identity") {
		t.Fatalf("expected direct identity error, got %v", err)
	}

	// Permanent 4xx stops heartbeat loop without failing wait beyond its normal timeout.
	srv4xx, got4xx := newHeartbeatTestServer(t, http.StatusConflict)
	err := cmdWait(context.Background(), []string{
		"-url", srv4xx.URL, "-team", "team-a", "-ws", "wa", "-agent", "a1",
		"-since", "1", "-presence-interval", "30ms", "-timeout", "180ms",
	})
	if err == nil || !strings.Contains(err.Error(), "deadline exceeded") {
		t.Fatalf("4xx heartbeat must not fail wait with HTTP error, got %v", err)
	}
	if n := len(got4xx()); n != 1 {
		t.Fatalf("4xx must stop heartbeat loop after first rejection, got %d attempts", n)
	}
}
