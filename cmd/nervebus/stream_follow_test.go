package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/client"
)

// fakeStream serves /api/stream, delegating each connection to serve(n, query, w).
// Connections return when serve returns (EOF); serve may block on r.Context() to hold open.
type fakeStream struct {
	*httptest.Server
	mu      sync.Mutex
	queries []url.Values
}

func newFakeStream(t *testing.T, serve func(n int, w http.ResponseWriter, r *http.Request)) *fakeStream {
	t.Helper()
	fs := &fakeStream{}
	fs.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/stream" {
			http.NotFound(w, r)
			return
		}
		fs.mu.Lock()
		n := len(fs.queries)
		fs.queries = append(fs.queries, r.URL.Query())
		fs.mu.Unlock()
		serve(n, w, r)
	}))
	t.Cleanup(fs.Close)
	return fs
}

func (f *fakeStream) query(n int) url.Values {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n >= len(f.queries) {
		return nil
	}
	return f.queries[n]
}

func (f *fakeStream) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.queries)
}

func sseMsg(seq int, team, corr string) string {
	return fmt.Sprintf("id: %d\nevent: msg\ndata: {\"id\":\"e%d\",\"team\":%q,\"to_team\":\"team-a\",\"corr_id\":%q,\"ws\":\"w\",\"from\":\"b\",\"kind\":\"response\",\"delivery\":\"queue\"}\n\n", seq, seq, team, corr)
}

func sseReset(first uint64) string {
	return fmt.Sprintf("event: reset\ndata: {\"reason\":\"evicted\",\"requested_since\":10,\"first_seq\":%d,\"last_seq\":20}\n\n", first)
}

func sseOpen(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
}

func TestNextCursorOnReset(t *testing.T) {
	cases := []struct {
		first, want uint64
	}{{0, 0}, {1, 0}, {5, 4}}
	for _, c := range cases {
		if got := nextCursorOnReset(api.StreamResetEvent{FirstSeq: c.first}); got != c.want {
			t.Fatalf("first_seq=%d: got %d want %d", c.first, got, c.want)
		}
	}
}

func TestIsRetryableStreamErr(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"eof", nil, true},
		{"network", errors.New("connection reset by peer"), true},
		{"500", &client.HTTPStatusError{Status: 500}, true},
		{"429", &client.HTTPStatusError{Status: 429}, true},
		{"400", &client.HTTPStatusError{Status: 400}, false},
		{"404", &client.HTTPStatusError{Status: 404}, false},
		{"auth", &client.AuthError{Status: 401}, false},
		{"permanent", permanentStream(errors.New("decode")), false},
	}
	for _, c := range cases {
		if got := isRetryableStreamErr(c.err); got != c.want {
			t.Fatalf("%s: got %v want %v", c.name, got, c.want)
		}
	}
}

func outLines(out string) []string {
	return strings.FieldsFunc(strings.TrimSpace(out), func(r rune) bool { return r == '\n' })
}

func TestWatchReconnect(t *testing.T) {
	srv := newFakeStream(t, func(n int, w http.ResponseWriter, r *http.Request) {
		switch n {
		case 0:
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		case 1: // seq 6 is filtered out by -team but must still advance the cursor
			sseOpen(w)
			_, _ = w.Write([]byte(sseMsg(5, "team-b", "c") + sseMsg(6, "other", "c")))
		default:
			sseOpen(w)
			_, _ = w.Write([]byte(sseMsg(7, "team-b", "c")))
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		}
	})
	out := captureStdout(t, func() error {
		return cmdWatch(context.Background(), []string{"-url", srv.URL, "-last-n", "2", "-team", "team-b", "-timeout", "1500ms"})
	})
	lines := outLines(out)
	if len(lines) != 2 || !strings.Contains(lines[0], `"e5"`) || !strings.Contains(lines[1], `"e7"`) {
		t.Fatalf("expected e5 then e7 without duplicates, got:\n%s", out)
	}
	if q := srv.query(0); q.Get("last_n") != "2" || q.Has("since_seq") {
		t.Fatalf("first attempt should use last_n: %v", q)
	}
	if q := srv.query(1); q.Get("last_n") != "2" {
		t.Fatalf("retry before any frame keeps last_n: %v", q)
	}
	if q := srv.query(2); q.Get("since_seq") != "6" || q.Has("last_n") {
		t.Fatalf("reconnect must use since_seq=6 and drop last_n: %v", q)
	}
}

// TestWatchResetLowersCursor: after a reset the reconnect resumes from first_seq-1, and a
// reset to first_seq=0 also drops -last-n so the replay is not cut short.
func TestWatchResetLowersCursor(t *testing.T) {
	watchAfterReset := func(firstSeq uint64, args ...string) (string, url.Values) {
		srv := newFakeStream(t, func(n int, w http.ResponseWriter, r *http.Request) {
			sseOpen(w)
			if n == 0 {
				_, _ = w.Write([]byte(sseReset(firstSeq)))
				return
			}
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		})
		out := captureStdout(t, func() error {
			return cmdWatch(context.Background(), append([]string{"-url", srv.URL, "-timeout", "1200ms"}, args...))
		})
		return out, srv.query(1)
	}
	out, q := watchAfterReset(3, "-since", "10")
	if lines := outLines(out); len(lines) != 1 || !strings.Contains(lines[0], `"event":"reset"`) {
		t.Fatalf("expected one reset line, got:\n%s", out)
	}
	if q.Get("since_seq") != "2" {
		t.Fatalf("reconnect after reset must lower cursor to first_seq-1=2: %v", q)
	}
	if _, q := watchAfterReset(0, "-last-n", "5"); !q.Has("since_seq") || q.Get("since_seq") != "0" || q.Has("last_n") {
		t.Fatalf("reset with first_seq=0 must set since_seq=0 and clear last_n: %v", q)
	}
}

func TestWatchPermanent(t *testing.T) {
	srv := newFakeStream(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "bad request", http.StatusBadRequest)
	})
	start := time.Now()
	err := cmdWatch(context.Background(), []string{"-url", srv.URL, "-timeout", "5s"})
	var se *client.HTTPStatusError
	if !errors.As(err, &se) || se.Status != http.StatusBadRequest {
		t.Fatalf("expected HTTPStatusError 400, got %v", err)
	}
	if srv.count() != 1 || time.Since(start) > 2*time.Second {
		t.Fatalf("expected a single attempt, got %d in %v", srv.count(), time.Since(start))
	}

	bad := newFakeStream(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		sseOpen(w)
		_, _ = w.Write([]byte("event: reset\ndata: {not json}\n\n"))
	})
	err = cmdWatch(context.Background(), []string{"-url", bad.URL, "-timeout", "5s"})
	if err == nil || !strings.Contains(err.Error(), "decode reset frame") || bad.count() != 1 {
		t.Fatalf("malformed reset must fail fast, err=%v attempts=%d", err, bad.count())
	}
}

func TestWaitResetLowers(t *testing.T) {
	srv := newFakeStream(t, func(n int, w http.ResponseWriter, _ *http.Request) {
		sseOpen(w)
		if n == 0 {
			_, _ = w.Write([]byte(sseReset(3)))
			return
		}
		_, _ = w.Write([]byte(sseMsg(4, "team-b", "want")))
	})
	cli := client.New(srv.URL, "", 2*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	res, err := waitViaSSESince(ctx, cli, waitTarget{Team: "team-a"}, "", 10, time.Time{})
	if err != nil || len(res.Messages) != 1 || res.Messages[0].Seq != 4 {
		t.Fatalf("expected seq 4 after reset, got %+v err=%v", res.Messages, err)
	}
	if q := srv.query(0); q.Get("since_seq") != "10" {
		t.Fatalf("initial since_seq: %v", q)
	}
	if q := srv.query(1); q.Get("since_seq") != "2" {
		t.Fatalf("reconnect after reset must use since_seq=2: %v", q)
	}
}

func TestWaitSinceZero(t *testing.T) {
	srv := newFakeStream(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "nope", http.StatusNotFound)
	})
	cli := client.New(srv.URL, "", 2*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err := waitViaSSESince(ctx, cli, waitTarget{Team: "team-a"}, "", 0, time.Time{})
	var se *client.HTTPStatusError
	if !errors.As(err, &se) || se.Status != http.StatusNotFound || srv.count() != 1 {
		t.Fatalf("expected fail-fast 404, err=%v attempts=%d", err, srv.count())
	}
	if q := srv.query(0); !q.Has("since_seq") || q.Get("since_seq") != "0" {
		t.Fatalf("since_seq=0 must be sent explicitly: %v", q)
	}
}

func TestWaitBadReset(t *testing.T) {
	srv := newFakeStream(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		sseOpen(w)
		_, _ = w.Write([]byte("event: reset\ndata: oops\n\n"))
	})
	cli := client.New(srv.URL, "", 2*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err := waitViaSSESince(ctx, cli, waitTarget{Team: "team-a"}, "", 1, time.Time{})
	if err == nil || !strings.Contains(err.Error(), "decode reset frame") || srv.count() != 1 {
		t.Fatalf("err=%v attempts=%d", err, srv.count())
	}
}

func TestWaitBadMsg(t *testing.T) {
	srv := newFakeStream(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		sseOpen(w)
		_, _ = w.Write([]byte("id: 5\nevent: msg\ndata: {broken\n\n"))
	})
	cli := client.New(srv.URL, "", 2*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err := waitViaSSESince(ctx, cli, waitTarget{Team: "team-a"}, "", 1, time.Time{})
	if err == nil || !strings.Contains(err.Error(), "decode event frame") || srv.count() != 1 {
		t.Fatalf("malformed msg must fail fast, err=%v attempts=%d", err, srv.count())
	}
}

func TestWatchStdoutFail(t *testing.T) {
	srv := newFakeStream(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		sseOpen(w)
		_, _ = w.Write([]byte(sseMsg(1, "team-b", "c")))
	})
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	_ = r.Close() // writes now fail with EPIPE
	old := os.Stdout
	os.Stdout = w
	defer func() { os.Stdout = old; _ = w.Close() }()
	err = cmdWatch(context.Background(), []string{"-url", srv.URL, "-since", "0", "-timeout", "5s"})
	if err == nil || srv.count() != 1 {
		t.Fatalf("stdout failure must fail fast, err=%v attempts=%d", err, srv.count())
	}
}

func TestFollowBackoffReset(t *testing.T) {
	var mu sync.Mutex
	var times []time.Time
	srv := newFakeStream(t, func(n int, w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		times = append(times, time.Now())
		mu.Unlock()
		sseOpen(w)
		switch n {
		case 0, 1: // empty EOFs grow the backoff to 250ms then 500ms
		case 2:
			_, _ = w.Write([]byte(sseMsg(1, "team-b", "c")))
		default:
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	fl := newStreamFollower(client.New(srv.URL, "", 2*time.Second), client.StreamCursor{})
	go func() {
		for srv.count() < 4 {
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
	}()
	_ = fl.run(ctx, func(client.StreamFrame, *api.StreamResetEvent) (bool, error) { return false, nil })
	mu.Lock()
	defer mu.Unlock()
	if len(times) < 4 {
		t.Fatalf("expected 4 connections, got %d", len(times))
	}
	if gap := times[3].Sub(times[2]); gap > 700*time.Millisecond {
		t.Fatalf("backoff must reset after a healthy frame (want ~250ms, got %v)", gap)
	}
}

func TestFollowCtxInBackoff(t *testing.T) {
	srv := newFakeStream(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "down", http.StatusServiceUnavailable)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	fl := newStreamFollower(client.New(srv.URL, "", 2*time.Second), client.StreamCursor{})
	start := time.Now()
	err := fl.run(ctx, func(client.StreamFrame, *api.StreamResetEvent) (bool, error) { return false, nil })
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 240*time.Millisecond || srv.count() != 1 {
		t.Fatalf("expected ctx error during first backoff, err=%v after %v, attempts=%d", err, time.Since(start), srv.count())
	}
}

func TestRetryTokenFile(t *testing.T) {
	t.Parallel()
	a401 := &client.AuthError{Status: http.StatusUnauthorized, Op: "stream"}
	a403 := &client.AuthError{Status: http.StatusForbidden, Op: "stream"}
	reload := &client.TokenReloadError{Err: errors.New("empty")}
	for _, c := range []struct {
		name      string
		err       error
		tokenFile bool
		want      bool
	}{
		{"static 401 is fatal", a401, false, false},
		{"token-file 401 retries", a401, true, true},
		{"403 is fatal with a file", a403, true, false},
		{"403 is fatal without", a403, false, false},
		{"reload failure retries with a file", reload, true, true},
		{"permanent stays fatal", permanentStream(errors.New("decode")), true, false},
	} {
		if got := streamErrRetryable(c.err, c.tokenFile); got != c.want {
			t.Errorf("%s: got %v want %v", c.name, got, c.want)
		}
	}
}

// followWithTokenFile runs a follower against a server that wants the token "tok_b" while the
// token file still holds `initial`; fix writes the file the follower should then pick up.
func followWithTokenFile(t *testing.T, initial string, fix func(path string)) error {
	t.Helper()
	path := filepath.Join(t.TempDir(), "tok")
	if err := os.WriteFile(path, []byte("tok_a"), 0o600); err != nil {
		t.Fatal(err)
	}
	srv := newFakeStream(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok_b" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		sseOpen(w)
		_, _ = w.Write([]byte(sseMsg(1, "team-b", "c")))
	})
	cli, err := client.NewWithTokenFile(srv.URL, path, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(initial), 0o600); err != nil {
		t.Fatal(err)
	}
	go func() {
		for srv.count() < 2 { // let the follower fail at least once first
			time.Sleep(5 * time.Millisecond)
		}
		fix(path)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return newStreamFollower(cli, client.StreamCursor{}).run(ctx, func(f client.StreamFrame, _ *api.StreamResetEvent) (bool, error) {
		return f.Event == "msg", nil
	})
}

// TestFollowTokenFileRecovers: with a token file, a 401 against a stale file and a half-written
// file are both retried by the follower until the file holds the accepted token.
func TestFollowTokenFileRecovers(t *testing.T) {
	t.Parallel()
	fix := func(path string) { _ = os.WriteFile(path, []byte("tok_b"), 0o600) }
	// "tok_a" is stale (401 after an unchanged reload); "" is half-written (transient reload error).
	for name, initial := range map[string]string{"stale file": "tok_a", "half-written file": ""} {
		if err := followWithTokenFile(t, initial, fix); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
}
