package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// waitEvent is one scripted SSE frame; seq 0 means "no id line" (never filtered).
type waitEvent struct {
	seq   uint64
	chunk string
}

type waitFixture struct {
	*httptest.Server
	mu      sync.Mutex
	paths   []string
	queries []string
	events  []waitEvent
	lastSeq uint64
	epoch   string
}

func newWaitFixture(t *testing.T, events ...waitEvent) *waitFixture {
	t.Helper()
	f := &waitFixture{events: events, lastSeq: 7}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.paths = append(f.paths, r.URL.Path)
		if r.URL.Path == "/api/stream" {
			f.queries = append(f.queries, r.URL.RawQuery)
		}
		lastSeq, epoch := f.lastSeq, f.epoch
		f.mu.Unlock()
		switch r.URL.Path {
		case "/healthz":
			epochJSON := ""
			if epoch != "" {
				epochJSON = `,"stream_epoch":"` + epoch + `"`
			}
			_, _ = w.Write([]byte(`{"ok":true,"last_seq":` + strconv.FormatUint(lastSeq, 10) + epochJSON + `}`))
		case "/api/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			since := uint64(0)
			if raw := r.URL.Query().Get("since_seq"); raw != "" {
				since, _ = strconv.ParseUint(raw, 10, 64)
			}
			var body strings.Builder
			body.WriteString(": connected\n\n")
			for _, ev := range f.events {
				if ev.seq == 0 || ev.seq > since {
					body.WriteString(ev.chunk)
				}
			}
			_, _ = w.Write([]byte(body.String()))
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(f.Close)
	return f
}

func (f *waitFixture) sawPath(p string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, got := range f.paths {
		if got == p {
			return true
		}
	}
	return false
}

func (f *waitFixture) streamQuery() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.queries) == 0 {
		return ""
	}
	return f.queries[0]
}

func msgEvent(seq uint64, id string) waitEvent {
	return waitEvent{seq: seq, chunk: "id: " + strconv.FormatUint(seq, 10) + "\nevent: msg\ndata: {\"id\":\"" + id + "\",\"team\":\"team-b\",\"to_team\":\"team-a\",\"corr_id\":\"c1\",\"ws\":\"w\",\"from\":\"b\",\"kind\":\"response\",\"delivery\":\"queue\"}\n\n"}
}

var waitMatchEvent = msgEvent(8, "e8")

func TestWaitCursorMissing(t *testing.T) {
	f := newWaitFixture(t, waitMatchEvent)
	path := filepath.Join(t.TempDir(), "cursor")
	out := captureStdout(t, func() error {
		return cmdWait(context.Background(), []string{"-url", f.URL, "-team", "team-a", "-corr", "c1", "-since-ago", "0", "-cursor-file", path, "-timeout", "2s"})
	})
	if !strings.Contains(out, "e8") || !f.sawPath("/healthz") {
		t.Fatalf("missing cursor must fall back to normal start: out=%s query=%s", out, f.streamQuery())
	}
	got, err := os.ReadFile(path)
	if err != nil || strings.TrimSpace(string(got)) != "8" {
		t.Fatalf("cursor after match = %q err=%v", got, err)
	}
}

func TestWaitCursorResume(t *testing.T) {
	f := newWaitFixture(t, msgEvent(42, "e42"), msgEvent(43, "e43"))
	f.lastSeq = 43
	path := filepath.Join(t.TempDir(), "cursor")
	if err := os.WriteFile(path, []byte("42\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = captureStdout(t, func() error {
		return cmdWait(context.Background(), []string{"-url", f.URL, "-team", "team-a", "-corr", "c1", "-cursor-file", path, "-timeout", "2s"})
	})
	if q := f.streamQuery(); !strings.Contains(q, "since_seq=42") {
		t.Fatalf("expected since_seq=42, got %q", q)
	}
	got, _ := os.ReadFile(path)
	if strings.TrimSpace(string(got)) != "43" {
		t.Fatalf("resume must skip seq 42 and persist 43, got %q", got)
	}
}

func TestWaitCursorErrors(t *testing.T) {
	f := newWaitFixture(t, waitMatchEvent)
	dir := t.TempDir()
	bad := filepath.Join(dir, "bad")
	if err := os.WriteFile(bad, []byte("not-a-number\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	err := cmdWait(context.Background(), []string{"-url", f.URL, "-team", "team-a", "-cursor-file", bad, "-timeout", "1s"})
	if err == nil || !strings.Contains(err.Error(), "invalid cursor file") {
		t.Fatalf("malformed cursor: %v", err)
	}
	err = cmdWait(context.Background(), []string{"-url", f.URL, "-team", "team-a", "-cursor-file", dir, "-timeout", "1s"})
	if err == nil || !strings.Contains(err.Error(), "cursor file") {
		t.Fatalf("directory as cursor must fail clearly: %v", err)
	}
}

func TestWaitCursorSinceWins(t *testing.T) {
	f := newWaitFixture(t, waitMatchEvent)
	path := filepath.Join(t.TempDir(), "cursor")
	if err := os.WriteFile(path, []byte("garbage"), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = captureStdout(t, func() error {
		return cmdWait(context.Background(), []string{"-url", f.URL, "-team", "team-a", "-corr", "c1", "-since", "5", "-cursor-file", path, "-timeout", "2s"})
	})
	if q := f.streamQuery(); !strings.Contains(q, "since_seq=5") {
		t.Fatalf("explicit -since must win over cursor file: %q", q)
	}
}

func TestWaitCursorNoMatch(t *testing.T) {
	f := newWaitFixture(t)
	path := filepath.Join(t.TempDir(), "cursor")
	if err := os.WriteFile(path, []byte("42\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	err := cmdWait(context.Background(), []string{"-url", f.URL, "-team", "team-a", "-corr", "c1", "-cursor-file", path, "-timeout", "300ms"})
	if err == nil {
		t.Fatal("expected timeout error")
	}
	got, _ := os.ReadFile(path)
	if strings.TrimSpace(string(got)) != "42" {
		t.Fatalf("timeout must not touch cursor file, got %q", got)
	}
}

func TestWaitCursorSeqZero(t *testing.T) {
	// Matched message without an SSE id has seq 0 and must not write the cursor file.
	f := newWaitFixture(t, waitEvent{chunk: "event: msg\ndata: {\"id\":\"e0\",\"team\":\"team-b\",\"to_team\":\"team-a\",\"corr_id\":\"c1\",\"ws\":\"w\",\"from\":\"b\",\"kind\":\"response\",\"delivery\":\"queue\"}\n\n"})
	path := filepath.Join(t.TempDir(), "cursor")
	_ = captureStdout(t, func() error {
		return cmdWait(context.Background(), []string{"-url", f.URL, "-team", "team-a", "-corr", "c1", "-since", "0", "-cursor-file", path, "-timeout", "2s"})
	})
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("seq 0 must not create cursor file, stat err=%v", err)
	}
}

func TestWaitCursorWriteFailure(t *testing.T) {
	f := newWaitFixture(t, waitMatchEvent)
	path := filepath.Join(t.TempDir(), "cursor")
	if err := os.Mkdir(path, 0o700); err != nil { // directory squats on cursor path
		t.Fatal(err)
	}
	err := cmdWait(context.Background(), []string{"-url", f.URL, "-team", "team-a", "-corr", "c1", "-since", "0", "-cursor-file", path, "-timeout", "2s"})
	if err == nil || !strings.Contains(err.Error(), "cursor") {
		t.Fatalf("write failure must surface: %v", err)
	}
}

func TestWaitStartPrecedence(t *testing.T) {
	for _, tc := range []struct {
		name   string
		args   []string
		query  string
		seq    uint64
		cursor string
	}{
		{"explicit since 0 beats a readable cursor", []string{"-since", "0"}, "since_seq=0", 8, "8"},
		{"readable cursor beats since-ago", []string{"-since-ago", "10m"}, "since_seq=42", 43, "43"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newWaitFixture(t, msgEvent(tc.seq, "e"))
			f.lastSeq = 43
			path := filepath.Join(t.TempDir(), "cursor")
			if err := os.WriteFile(path, []byte("42\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			args := append([]string{"-url", f.URL, "-team", "team-a", "-corr", "c1", "-cursor-file", path, "-timeout", "2s"}, tc.args...)
			_ = captureStdout(t, func() error { return cmdWait(context.Background(), args) })
			if q := f.streamQuery(); !strings.Contains(q, tc.query) {
				t.Fatalf("stream query %q lacks %q", q, tc.query)
			}
			// The cursor is written on a match whichever rule chose the start.
			if got, _ := os.ReadFile(path); strings.TrimSpace(string(got)) != tc.cursor {
				t.Fatalf("cursor after match = %q, want %s", got, tc.cursor)
			}
		})
	}
}

func TestWaitHelpStatesPrecedence(t *testing.T) {
	out := runWithStderrFile(t, func() { _ = cmdWait(context.Background(), []string{"-h"}) })
	flat := strings.Join(strings.Fields(out), " ")
	phrases := "explicit value wins over -cursor-file and -since-ago|readable file wins over -since-ago|-since 0 replays from the start"
	if missing := slices.DeleteFunc(strings.Split(phrases, "|"), func(p string) bool { return strings.Contains(flat, p) }); len(missing) > 0 {
		t.Fatalf("wait -h lacks %q:\n%s", missing, out)
	}
}
