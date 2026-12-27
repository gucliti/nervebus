package client

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestOpenStreamSSEConflict(t *testing.T) {
	cli := New("http://127.0.0.1:1", "", time.Second)
	seq := uint64(5)
	_, err := cli.openStreamSSE(context.Background(), StreamCursor{SinceSeq: &seq, LastN: 10})
	if err == nil || !strings.Contains(err.Error(), "either since_seq or last_n") {
		t.Fatalf("expected conflicting cursor error, got %v", err)
	}
}

func TestScanSSEReset(t *testing.T) {
	stream := strings.Join([]string{
		": connected",
		"",
		"event: reset",
		`data: {"reason":"evicted","requested_since":1,"first_seq":5,"last_seq":9}`,
		"",
		"id: 7",
		"event: msg",
		`data: {"id":"evt_7","kind":"response"}`,
		"",
		"event: notice",
		`data: {"id":"evt_ignored"}`,
		"",
		"id: 8",
		`data: {"id":"evt_8","kind":"event"}`,
		"",
		"",
	}, "\n")

	var got []StreamFrame
	err := scanSSEFrames(strings.NewReader(stream), func(f StreamFrame) (bool, error) {
		got = append(got, f)
		return false, nil
	})
	if err != nil {
		t.Fatalf("scanSSEFrames error: %v", err)
	}
	if len(got) != 4 {
		t.Fatalf("expected 4 frames (reset, msg, notice, msg), got %d: %+v", len(got), got)
	}
	if got[0].Event != "reset" || !strings.Contains(string(got[0].Data), `"reason":"evicted"`) {
		t.Fatalf("unexpected reset frame: %+v", got[0])
	}
	if got[1].Event != "msg" || got[1].Seq != 7 || !strings.Contains(string(got[1].Data), `"evt_7"`) {
		t.Fatalf("unexpected second frame: %+v", got[1])
	}
	if got[2].Event != "notice" {
		t.Fatalf("expected notice frame event name, got %+v", got[1])
	}
	if got[3].Event != "msg" || got[3].Seq != 8 || !strings.Contains(string(got[3].Data), `"evt_8"`) {
		t.Fatalf("unexpected last frame (terminated by blank line): %+v", got[3])
	}
}

func collectFrames(t *testing.T, stream string) []StreamFrame {
	t.Helper()
	var got []StreamFrame
	err := scanSSEFrames(strings.NewReader(stream), func(f StreamFrame) (bool, error) {
		got = append(got, f)
		return false, nil
	})
	if err != nil {
		t.Fatalf("scanSSEFrames error: %v", err)
	}
	return got
}

func TestScanSSETruncatedEOF(t *testing.T) {
	got := collectFrames(t, "id: 1\ndata: {\"id\":\"evt_1\"}\n\nid: 2\ndata: {\"id\":\"evt_")
	if len(got) != 1 || got[0].Seq != 1 {
		t.Fatalf("expected only the terminated frame, got %+v", got)
	}
	if got := collectFrames(t, "id: 3\ndata: {\"id\":\"evt_3\"}\n"); len(got) != 0 {
		t.Fatalf("unterminated frame must be discarded, got %+v", got)
	}
}

func TestScanSSECRLF(t *testing.T) {
	got := collectFrames(t, "id: 4\r\nevent: msg\r\ndata: {\"id\":\"evt_4\"}\r\n\r\n")
	if len(got) != 1 || got[0].Seq != 4 || got[0].Event != "msg" || string(got[0].Data) != `{"id":"evt_4"}` {
		t.Fatalf("unexpected CRLF frames: %+v", got)
	}
}

func TestOpenStreamStatusErr(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "bad cursor", http.StatusBadRequest)
	}))
	defer ts.Close()
	cli := New(ts.URL, "", time.Second)
	_, err := cli.openStreamSSE(context.Background(), StreamCursor{})
	var se *HTTPStatusError
	if !errors.As(err, &se) || se.Status != http.StatusBadRequest || errors.Is(err, ErrAuthFailed) {
		t.Fatalf("expected HTTPStatusError 400, got %v", err)
	}
}
