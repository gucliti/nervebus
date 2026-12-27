package client

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestAgentStreamBlankLines(t *testing.T) {
	frames := []string{
		`{"seq":1,"kind":"q","id":"evt_1","sent":"2026-01-01T00:00:00Z","replay":false,"reassigned":false,"env":{"id":"evt_1"}}`,
		`{"seq":2,"kind":"q","id":"evt_2","sent":"2026-01-01T00:00:00Z","replay":false,"reassigned":false,"env":{"id":"evt_2"}}`,
	}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/hub/agent" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, frames[0]+"\n\n"+frames[1]+"\n")
	}))
	defer ts.Close()
	cli := New(ts.URL, "", time.Second)
	stream, err := cli.OpenAgentStream(context.Background())
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	defer stream.Close()
	for i, want := range []string{"evt_1", "evt_2"} {
		f, err := stream.Next()
		if err != nil {
			t.Fatalf("frame %d: %v", i, err)
		}
		if f.ID != want || f.Seq != uint64(i+1) {
			t.Fatalf("frame %d = id %q seq %d, want %q/%d", i, f.ID, f.Seq, want, i+1)
		}
	}
	if _, err := stream.Next(); !errors.Is(err, io.EOF) {
		t.Fatalf("after frames: got %v, want io.EOF", err)
	}
}

// TestLargeResponseAndOverflow verifies worst-case HTML-escaped responses (just under the
// cap, 6x expansion) succeed and a response over the cap fails explicitly. It changes a
// package variable, so it must not run in parallel.
func TestLargeResponseAndOverflow(t *testing.T) {
	// The cap is shrunk 16x (32 MiB -> 2 MiB) so the test stays fast; the proportions are the
	// real ones. 1.25 MiB of HTML-escaped JSON (each "<" becomes 6 bytes) exceeds the old
	// 1 MiB-equivalent cap yet fits the new one.
	orig := maxResponseBytes
	if orig != 32<<20 {
		t.Fatalf("production maxResponseBytes = %d, want %d (32 MiB)", orig, 32<<20)
	}
	maxResponseBytes = 2 << 20
	t.Cleanup(func() { maxResponseBytes = orig })
	escaped, _ := json.Marshal(strings.Repeat("<", 5<<18/6))
	largeBody := []byte(`{"ok":true,"pad":` + string(escaped) + `}`)

	mode := "large"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if mode == "overflow" {
			_, _ = w.Write([]byte(`{"ok":true,"pad":"`))
			chunk := strings.Repeat("x", 64<<10)
			for i := 0; i < 33; i++ {
				_, _ = w.Write([]byte(chunk))
			}
			_, _ = w.Write([]byte(`"}`))
			return
		}
		_, _ = w.Write(largeBody)
	}))
	defer srv.Close()

	cli := New(srv.URL, "tok", 15*time.Second)
	var raw json.RawMessage
	res, err := cli.Health(WithRawSink(context.Background(), &raw))
	if err != nil {
		t.Fatalf("expected >19.2 MiB escaped response to succeed: %v", err)
	}
	if !res.OK || len(raw) <= 9<<17 {
		t.Fatalf("unexpected decoded/raw size: ok=%v raw=%d", res.OK, len(raw))
	}

	mode = "overflow"
	if _, err := cli.Health(context.Background()); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("expected explicit size-limit error, got %v", err)
	}
}
