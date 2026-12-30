package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/client"
)

// epochBridge is a fake bridge whose /healthz epoch and last_seq can change mid-test, and
// whose /api/stream hands each connection to serve (n counts connections from 0).
type epochBridge struct {
	*httptest.Server
	epoch   atomic.Value // string
	lastSeq atomic.Uint64
	health  atomic.Int64 // /healthz requests
	streams atomic.Int64
	status  int // when set, /healthz fails with it
}

func newEpochBridge(t *testing.T, epoch string, lastSeq uint64, serve func(b *epochBridge, n int, w http.ResponseWriter)) *epochBridge {
	t.Helper()
	b := &epochBridge{}
	b.epoch.Store(epoch)
	b.lastSeq.Store(lastSeq)
	b.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz":
			b.health.Add(1)
			if b.status != 0 {
				http.Error(w, "down", b.status)
				return
			}
			out := `{"ok":true,"last_seq":` + strconv.FormatUint(b.lastSeq.Load(), 10)
			if epoch := b.epoch.Load().(string); epoch != "" {
				out += `,"stream_epoch":"` + epoch + `"`
			}
			_, _ = w.Write([]byte(out + `}`))
		case "/api/stream":
			sseOpen(w)
			serve(b, int(b.streams.Add(1)-1), w)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(b.Close)
	return b
}

func waitOnce(t *testing.T, b *epochBridge, cursor string) {
	t.Helper()
	out := captureStdout(t, func() error {
		return cmdWait(context.Background(), []string{"-url", b.URL, "-team", "team-a", "-corr", "c1", "-cursor-file", cursor, "-timeout", "5s"})
	})
	if !strings.Contains(out, `"seq"`) {
		t.Fatalf("wait printed no match: %q", out)
	}
}

// A store reset while waiting (reconnect + reset frame) stamps the new epoch on the cursor,
// so the next wait resumes instead of replaying from 0 again.
func TestWaitEpochAfterReset(t *testing.T) {
	b := newEpochBridge(t, "e1", 5, func(b *epochBridge, n int, w http.ResponseWriter) {
		if n == 0 {
			b.epoch.Store("e2") // the stream is recreated, then the connection drops
			b.lastSeq.Store(2)
			return
		}
		_, _ = w.Write([]byte(sseReset(1) + sseMsg(2, "team-b", "c1")))
		w.(http.Flusher).Flush()
	})
	cur := filepath.Join(t.TempDir(), "cursor")
	if err := writeWaitCursor(cur, "e1", 5); err != nil {
		t.Fatal(err)
	}
	waitOnce(t, b, cur)
	epoch, seq, found, err := readWaitCursor(cur)
	if err != nil || !found || epoch != "e2" || seq != 2 {
		t.Fatalf("cursor = %q %d (found=%v err=%v), want the refreshed epoch e2 and seq 2", epoch, seq, found, err)
	}
	if n := b.health.Load(); n != 2 {
		t.Fatalf("healthz calls = %d, want startup + one refresh", n)
	}
}

// A plain match (no reconnect, no reset, seq above the start) keeps the startup epoch and
// makes no extra /healthz request.
func TestWaitEpochPlainMatch(t *testing.T) {
	b := newEpochBridge(t, "e1", 5, func(_ *epochBridge, _ int, w http.ResponseWriter) {
		_, _ = w.Write([]byte(sseMsg(6, "team-b", "c1")))
		w.(http.Flusher).Flush()
	})
	cur := filepath.Join(t.TempDir(), "cursor")
	if err := writeWaitCursor(cur, "e1", 5); err != nil {
		t.Fatal(err)
	}
	waitOnce(t, b, cur)
	if epoch, seq, _, err := readWaitCursor(cur); err != nil || epoch != "e1" || seq != 6 {
		t.Fatalf("cursor = %q %d err=%v, want e1 6", epoch, seq, err)
	}
	if n := b.health.Load(); n != 1 {
		t.Fatalf("healthz calls = %d, want only the startup read", n)
	}
}

func TestEpochAfterWaitCases(t *testing.T) {
	matchAt := func(seq uint64) waitResult { return waitResult{Messages: []waitItem{{Seq: seq}}} }
	for _, tc := range []struct {
		name   string
		cursor string
		res    waitResult
		info   waitStreamInfo
		status int
		epoch  string // epoch the bridge reports now
		want   string
		calls  int
	}{
		{"no cursor file", "", matchAt(2), waitStreamInfo{reconnects: 1}, 0, "e2", "e1", 0},
		{"no match", "c", waitResult{}, waitStreamInfo{reconnects: 1}, 0, "e2", "e1", 0},
		{"plain match", "c", matchAt(9), waitStreamInfo{}, 0, "e2", "e1", 0},
		{"reconnect", "c", matchAt(9), waitStreamInfo{reconnects: 1}, 0, "e2", "e2", 1},
		{"reset frame", "c", matchAt(9), waitStreamInfo{resets: 1}, 0, "e2", "e2", 1},
		{"seq at or below start", "c", matchAt(5), waitStreamInfo{}, 0, "e2", "e2", 1},
		{"healthz error keeps startup", "c", matchAt(9), waitStreamInfo{reconnects: 1}, http.StatusInternalServerError, "e2", "e1", 1},
		{"no epoch keeps startup", "c", matchAt(9), waitStreamInfo{reconnects: 1}, 0, "", "e1", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newEpochBridge(t, tc.epoch, 9, func(*epochBridge, int, http.ResponseWriter) {})
			b.status = tc.status
			cli := client.New(b.URL, "", 2*time.Second)
			if got := epochAfterWait(context.Background(), cli, tc.cursor, "e1", 5, tc.res, tc.info); got != tc.want {
				t.Fatalf("epoch = %q, want %q", got, tc.want)
			}
			if n := b.health.Load(); n != int64(tc.calls) {
				t.Fatalf("healthz calls = %d, want %d", n, tc.calls)
			}
		})
	}
}
