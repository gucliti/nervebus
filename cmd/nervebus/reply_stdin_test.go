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

const replyStdinEnvelope = `{"id":"evt_in","trace_id":"trc_in","corr_id":"corr_in","team":"team-x","ws":"ws-x","from":"agent-x","kind":"request","delivery":"direct","hop":2,"max_hops":5,"summary":"hi"}`

// newReplyCaptureServer answers whoami as an agent and stores the published reply in *got.
func newReplyCaptureServer(t *testing.T, got *bus.Envelope) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/whoami":
			_, _ = io.WriteString(w, `{"role":"agent","name":"me","team":"me-team","allowed_workspaces":["mw"],"default_ws":"mw"}`)
		case "/api/events":
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, got)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"id":"evt_reply","subject":"s","seq":9}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// clearReplyEnv blanks the MSGBUS_* variables loadReplyOrigin reads so only stdin counts.
func clearReplyEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{"MSGBUS_TRACE_ID", "MSGBUS_CORR_ID", "MSGBUS_EVENT_ID", "MSGBUS_FROM_TEAM", "MSGBUS_FROM_WS", "MSGBUS_FROM", "MSGBUS_DELIVERY", "MSGBUS_REPLY_TO_MODE", "MSGBUS_HOP", "MSGBUS_MAX_HOPS"} {
		t.Setenv(k, "")
	}
}

// replyStdinWait renders n copies of the envelope as pretty-printed wait output.
func replyStdinWait(t *testing.T, n int) string {
	t.Helper()
	res := waitResult{Consumer: "c", MaxDeliver: 3, Messages: []waitItem{}}
	for i := 0; i < n; i++ {
		res.Messages = append(res.Messages, waitItem{Seq: uint64(i + 3), Envelope: json.RawMessage(replyStdinEnvelope)})
	}
	raw, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return string(raw) + "\n"
}

func TestParseReplyStdinAccepts(t *testing.T) {
	const (
		warn   = "warning: wait cursor 117 exceeds last_seq 2 (store reset?); replaying from 0\n"
		hint   = "hint: run nervebus rejoin\n"
		notice = "notice: wait rejoined after a released or stale lease (presence_gen 42)\n"
	)
	bare := replyStdinEnvelope + "\n"
	pretty := replyStdinWait(t, 1)
	cases := map[string]string{
		"bare compact":          replyStdinEnvelope,
		"bare blank edges":      "\n\n" + bare + "\n\n",
		"wait json":             pretty,
		"wait leading warning":  warn + pretty,
		"wait trailing notice":  pretty + notice,
		"wait all diagnostics":  warn + hint + "\n" + pretty + "\n" + notice + hint,
		"bare with diagnostics": notice + bare + warn,
		"wait no final newline": strings.TrimSuffix(pretty, "\n"),
	}
	for name, in := range cases {
		for _, eol := range []struct{ label, nl string }{{"LF", "\n"}, {"CRLF", "\r\n"}} {
			t.Run(name+"/"+eol.label, func(t *testing.T) {
				got, err := parseReplyStdin([]byte(strings.ReplaceAll(in, "\n", eol.nl)))
				if err != nil {
					t.Fatalf("parse: %v", err)
				}
				if got.ID != "evt_in" || got.TraceID != "trc_in" || got.CorrID != "corr_in" ||
					got.Team != "team-x" || got.WS != "ws-x" || got.From != "agent-x" || got.Hop != 2 || got.MaxHops != 5 {
					t.Fatalf("wrong envelope: %+v", got)
				}
			})
		}
	}
}

func TestParseReplyStdinRejects(t *testing.T) {
	pretty := replyStdinWait(t, 1)
	lines := strings.Split(strings.TrimSuffix(pretty, "\n"), "\n")
	inner := strings.Join(lines[:3], "\n") + "\nwarning: mid-document\n" + strings.Join(lines[3:], "\n")
	cases := []struct{ name, in, want string }{
		{"empty", "", "no JSON found"},
		{"blank only", "\n \r\n\n", "no JSON found"},
		{"diagnostics only", "warning: a\nhint: b\nnotice: c\n", "no JSON found"},
		{"zero messages", `{"consumer":"c","messages":[]}`, "0 messages"},
		{"null messages", `{"messages":null}`, "0 messages"},
		{"two messages", replyStdinWait(t, 2), "2 messages"},
		{"garbage prefix", "error: boom\n" + pretty, "invalid character"},
		{"garbage suffix", pretty + "done\n", "unexpected data"},
		{"prefix without space", "warning:x\n" + pretty, "invalid character"},
		{"diagnostic inside document", inner, "invalid character"},
		{"concatenated envelopes", replyStdinEnvelope + "\n" + replyStdinEnvelope + "\n", "unexpected data"},
		{"concatenated wait outputs", pretty + pretty, "unexpected data"},
		{"truncated", replyStdinEnvelope[:len(replyStdinEnvelope)-10], "unexpected EOF"},
		{"array", "[" + replyStdinEnvelope + "]", "expected a JSON object"},
		{"scalar", `"evt"`, "expected a JSON object"},
		{"null envelope", `{"messages":[{"seq":3,"envelope":null}]}`, "messages[0].envelope"},
		{"missing envelope", `{"messages":[{"seq":3}]}`, "messages[0].envelope"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := parseReplyStdin([]byte(tc.in)); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want error containing %q, got env=%+v err=%v", tc.want, got, err)
			}
		})
	}
}

// reply -stdin takes a 64 KiB envelope inside pretty-printed wait output and diagnostics, and
// stops at 128 KiB with an explicit limit error.
func TestReplyStdinLimit(t *testing.T) {
	clearReplyEnv(t)
	big := `{"id":"evt_big","corr_id":"corr_big","team":"t","summary":"` + strings.Repeat("x", 64*1024) + `"}`
	res, err := json.MarshalIndent(waitResult{Messages: []waitItem{{Seq: 3, Envelope: json.RawMessage(big)}}}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	in := "warning: w\r\n" + string(res) + "\r\nnotice: n\r\n"
	if len(in) <= 64*1024 || len(in) >= maxReplyStdinBytes {
		t.Fatalf("fixture size %d must sit between the old and new limits", len(in))
	}
	orig, err := loadReplyOrigin(replyFlags{readStdin: true}, strings.NewReader(in))
	if err != nil || orig.ID != "evt_big" || orig.CorrID != "corr_big" {
		t.Fatalf("max-size envelope in wait output rejected: %+v err=%v", orig, err)
	}

	pad := func(total int) string {
		head, tail := `{"id":"evt_pad","summary":"`, `"}`
		return head + strings.Repeat("y", total-len(head)-len(tail)) + tail
	}
	if orig, err = loadReplyOrigin(replyFlags{readStdin: true}, strings.NewReader(pad(maxReplyStdinBytes))); err != nil || orig.ID != "evt_pad" {
		t.Fatalf("input of exactly %d bytes rejected: %+v err=%v", maxReplyStdinBytes, orig, err)
	}
	_, err = loadReplyOrigin(replyFlags{readStdin: true}, strings.NewReader(pad(maxReplyStdinBytes+1)))
	if err == nil || !strings.Contains(err.Error(), "exceeds 131072 byte limit") {
		t.Fatalf("want explicit limit error one byte over, got %v", err)
	}
}

// A captured wait output with CRLF diagnostics goes straight into reply -stdin and keeps the thread.
func TestReplyStdinWaitOutput(t *testing.T) {
	var got bus.Envelope
	srv := newReplyCaptureServer(t, &got)
	clearReplyEnv(t)
	in := "warning: wait cursor 117 exceeds last_seq 2 (store reset?); replaying from 0\r\n" +
		strings.ReplaceAll(replyStdinWait(t, 1), "\n", "\r\n")
	err := cmdReplyFrom(context.Background(), []string{
		"-url", srv.URL, "-token-file", "", "-stdin", "-trace", "", "-corr", "", "STATUS: INFO - ok",
	}, strings.NewReader(in))
	if err != nil {
		t.Fatalf("reply: %v", err)
	}
	if got.TraceID != "trc_in" || got.CorrID != "corr_in" || got.ParentID != "evt_in" || got.Kind != bus.KindResponse {
		t.Fatalf("thread lost: %+v", got)
	}
	if got.Delivery != bus.DeliveryDirect || got.ToTeam != "team-x" || got.ToWS != "ws-x" || got.To != "agent-x" || got.Hop != 3 {
		t.Fatalf("reply not routed to the sender: %+v", got)
	}

	// Several messages are refused before anything is published.
	got = bus.Envelope{}
	err = cmdReplyFrom(context.Background(), []string{
		"-url", srv.URL, "-token-file", "", "-stdin", "-trace", "", "-corr", "", "STATUS: INFO - ok",
	}, strings.NewReader(replyStdinWait(t, 2)))
	if err == nil || !strings.Contains(err.Error(), "2 messages") || got.ID != "" || got.Summary != "" {
		t.Fatalf("two-message wait output must fail closed: err=%v published=%+v", err, got)
	}
}

// stopHB may run twice (explicitly before printing, then deferred) and from several goroutines.
func TestWaitPresenceStopIdempotent(t *testing.T) {
	srv, got := newHeartbeatTestServer(t, http.StatusOK)
	cli := client.New(srv.URL, "tok", 2*time.Second)
	stop, err := waitPresenceLoop(context.Background(), cli, waitTarget{Team: "t", AgentTeam: "t", WS: "w", Agent: "a"}, 20*time.Millisecond, false)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); stop() }()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("concurrent stop calls hung")
	}
	stop()
	n := len(got())
	if n == 0 {
		t.Fatal("expected heartbeats before stop")
	}
	time.Sleep(100 * time.Millisecond)
	if after := len(got()); after != n {
		t.Fatalf("heartbeats continued after stop: %d -> %d", n, after)
	}
}
