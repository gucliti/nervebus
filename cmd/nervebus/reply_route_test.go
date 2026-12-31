package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
)

const routeOrigin = `{"id":"evt_o","team":"team-x","ws":"ws-x","from":"agent-x","kind":"request","delivery":"direct","trace_id":"trc_o","corr_id":"corr_o","hop":1}`

// routeReply answers routeOrigin (via -stdin) with the route flags and reports the published
// envelope; published is false when the CLI refused before any POST.
func routeReply(t *testing.T, origin string, flags ...string) (got bus.Envelope, published bool, err error) {
	t.Helper()
	srv := newReplyCaptureServer(t, &got)
	clearReplyEnv(t)
	args := append([]string{"-url", srv.URL, "-token-file", "", "-trace", "", "-corr", "", "-stdin"}, flags...)
	args = append(args, "STATUS: INFO - ok")
	captureStdout(t, func() error {
		err = cmdReplyFrom(context.Background(), args, strings.NewReader(origin))
		return nil
	})
	return got, got.ID != "" || got.Summary != "", err
}

func TestReplyPartialRoute(t *testing.T) {
	cases := []struct {
		name  string
		flags []string
		want  string
	}{
		{"direct alone", []string{"-delivery", "direct"}, "missing -to-team, -to-ws, -to"},
		{"direct no to-ws", []string{"-delivery", "direct", "-to-team", "t", "-to", "a"}, "missing -to-ws"},
		{"direct no to-team", []string{"-delivery", "direct", "-to-ws", "w", "-to", "a"}, "missing -to-team"},
		{"direct no to", []string{"-delivery", "direct", "-to-team", "t", "-to-ws", "w"}, "missing -to"},
		{"to-ws without delivery", []string{"-to-ws", "w"}, "explicit -delivery"},
		{"queue without to-team", []string{"-delivery", "queue"}, "needs -to-team"},
		{"queue with to-ws", []string{"-delivery", "queue", "-to-team", "t", "-to-ws", "w"}, "only address an agent"},
		{"unknown delivery", []string{"-delivery", "carrier", "-to-team", "t"}, "unknown -delivery"},
	}
	for _, c := range cases {
		got, published, err := routeReply(t, routeOrigin, c.flags...)
		if err == nil || !strings.Contains(err.Error(), c.want) || published {
			t.Fatalf("%s: want refusal %q with no POST, got err=%v published=%v %+v", c.name, c.want, err, published, got)
		}
	}
}

func TestReplyFullRoute(t *testing.T) {
	got, published, err := routeReply(t, routeOrigin, "-delivery", "direct", "-to-team", "team-y", "-to-ws", "ws-y", "-to", "agent-y")
	if err != nil || !published || got.ToTeam != "team-y" || got.ToWS != "ws-y" || got.To != "agent-y" ||
		got.ParentID != "evt_o" || got.TraceID != "trc_o" || got.CorrID != "corr_o" || got.Hop != 2 {
		t.Fatalf("a full direct override must route there and keep the thread: %v %+v", err, got)
	}
	if got, published, err = routeReply(t, routeOrigin, "-delivery", "queue", "-to-team", "team-y"); err != nil || !published || got.ToTeam != "team-y" || got.To != "" || got.ToWS != "" {
		t.Fatalf("a queue override needs only -to-team: %v %+v", err, got)
	}
	if got, published, err = routeReply(t, routeOrigin); err != nil || !published || got.ToTeam != "team-x" || got.To != "agent-x" {
		t.Fatalf("no override answers the sender: %v %+v", err, got)
	}
}

// The test server's identity is me-team/mw/me; a direct reply addressed to it is refused.
func TestReplyRefusesSelfDirect(t *testing.T) {
	self := `{"id":"evt_s","team":"me-team","ws":"mw","from":"me","kind":"request","delivery":"direct","trace_id":"trc_s","corr_id":"corr_s"}`
	if _, published, err := routeReply(t, self); err == nil || !strings.Contains(err.Error(), "refusing direct reply to yourself (me-team/mw/me)") || published {
		t.Fatalf("the default route back to yourself must be refused: %v published=%v", err, published)
	}
	if _, published, err := routeReply(t, routeOrigin, "-delivery", "direct", "-to-team", "me-team", "-to-ws", "mw", "-to", "me"); err == nil || !strings.Contains(err.Error(), "yourself") || published {
		t.Fatalf("an explicit self override must be refused: %v published=%v", err, published)
	}
}

// watch NDJSON keeps < > & literal and leaves an escaped backslash alone.
func TestWatchLineLiteral(t *testing.T) {
	out := captureStdout(t, func() error {
		return writeCompactLine([]byte(`{"seq": 1, "envelope": {"summary": "a \u003e= b \u0026 <id> \\u003c"}}`))
	})
	if want := `{"seq":1,"envelope":{"summary":"a >= b & <id> \\u003c"}}` + "\n"; out != want {
		t.Fatalf("got %q want %q", out, want)
	}
}

func TestPrintRawJSONUnescapes(t *testing.T) {
	out := captureStdout(t, func() error { return printRawJSON([]byte(`{"error":"hop 4 \u003e= 4 \u0026 more"}`)) })
	if !strings.Contains(out, `"hop 4 >= 4 & more"`) || strings.Contains(out, `\u00`) {
		t.Fatalf("printRawJSON must unescape: %s", out)
	}
}

// Asking for help exits 0 without an error line; a real failure exits 1 and says why.
func TestReportErrorExitCodes(t *testing.T) {
	var buf bytes.Buffer
	if code := reportError(&buf, "wait", nil, flag.ErrHelp); code != 0 || buf.Len() != 0 {
		t.Fatalf("help: code %d output %q", code, buf.String())
	}
	if code := reportError(&buf, "wait", nil, nil); code != 0 || buf.Len() != 0 {
		t.Fatalf("success: code %d output %q", code, buf.String())
	}
	t.Setenv("MSGBUS_TOKEN", "")
	if code := reportError(&buf, "wait", []string{"-token", "x"}, errors.New("boom")); code != 1 || !strings.Contains(buf.String(), "nervebus wait: boom") {
		t.Fatalf("failure: code %d output %q", code, buf.String())
	}
}

// Only an exact team/ws/agent match is yourself; a teammate that differs in one part is fine.
func TestSelfDirectExact(t *testing.T) {
	env := func(team, ws, agent string) *bus.Envelope {
		return &bus.Envelope{Delivery: bus.DeliveryDirect, ToTeam: team, ToWS: ws, To: agent}
	}
	if err := refuseSelfDirect(env("t", "w", "a"), "t", "w", "a"); err == nil {
		t.Fatal("an exact match must be refused")
	}
	for name, e := range map[string]*bus.Envelope{
		"other agent": env("t", "w", "b"),
		"other ws":    env("t", "x", "a"),
		"other team":  env("u", "w", "a"),
	} {
		if err := refuseSelfDirect(e, "t", "w", "a"); err != nil {
			t.Fatalf("%s must be allowed: %v", name, err)
		}
	}
}

// A 401 from a command that sends no Bearer token must not tell the user to set one.
func TestTokenlessNoHint(t *testing.T) {
	t.Setenv("MSGBUS_TOKEN", "")
	unauth := fmt.Errorf("enroll: %w", &client.AuthError{Status: http.StatusUnauthorized, Op: "enroll"})
	for sub, wantHint := range map[string]bool{"enroll": false, "health": false, "auth": false, "whoami": true} {
		var buf bytes.Buffer
		if code := reportError(&buf, sub, nil, unauth); code != 1 || strings.Contains(buf.String(), "no Bearer token set") != wantHint {
			t.Fatalf("%s: code %d hint=%v output %q", sub, code, wantHint, buf.String())
		}
	}
}

// reply -h states the full-triple rule next to the route flags.
func TestReplyHelpTriple(t *testing.T) {
	usage := runWithStderrFile(t, func() { _ = cmdReply(context.Background(), []string{"-h"}) })
	if !strings.Contains(usage, "all of -to-team, -to-ws and -to") || !strings.Contains(usage, "-in") {
		t.Fatalf("reply -h must state the direct override rule:\n%s", usage)
	}
}
