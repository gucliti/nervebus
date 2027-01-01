package main

import (
	"context"
	"errors"
	"flag"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
)

// JSON output keeps < > & as written; an escaped backslash before u003c stays untouched.
func TestJSONNoHTMLEscape(t *testing.T) {
	raw := `{"summary":"a >= b & c <id> \u003e= \u0026 \\u003c"}`
	got := string(unescapeHTMLJSON([]byte(raw)))
	if want := `{"summary":"a >= b & c <id> >= & \\u003c"}`; got != want {
		t.Fatalf("got %s want %s", got, want)
	}
	out, err := marshalIndented(map[string]string{"s": "x>=y <id> &"})
	if err != nil || !strings.Contains(string(out), `x>=y <id> &`) || strings.Contains(string(out), `\u00`) {
		t.Fatalf("marshalIndented escaped HTML: %s %v", out, err)
	}
}

func TestWaitOutputNoEscape(t *testing.T) {
	res := waitResult{Messages: []waitItem{{Seq: 1, Envelope: []byte(`{"id":"e","summary":"hop \u003e= max \u0026 <id>"}`)}}}
	data, err := marshalIndented(res)
	if err != nil || !strings.Contains(string(data), `hop >= max & <id>`) || strings.Contains(string(data), `\u00`) {
		t.Fatalf("wait output escaped HTML: %s %v", data, err)
	}
}

func replyWithIn(t *testing.T, file, summaryStdin string, extra ...string) (bus.Envelope, error) {
	t.Helper()
	var got bus.Envelope
	srv := newReplyCaptureServer(t, &got)
	clearReplyEnv(t)
	args := []string{"-url", srv.URL, "-token-file", "", "-trace", "", "-corr", ""}
	if file != "" {
		args = append(args, "-in", file)
	}
	args = append(args, extra...)
	var err error
	captureStdout(t, func() error {
		err = cmdReplyFrom(context.Background(), args, strings.NewReader(summaryStdin))
		return nil
	})
	return got, err
}

func TestReplyIn(t *testing.T) {
	dir := t.TempDir()
	one := filepath.Join(dir, "one.json")
	burst := filepath.Join(dir, "burst.json")
	if err := os.WriteFile(one, []byte(burstWait(t, "evt_a")), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(burst, []byte(burstWait(t, "evt_a", "evt_b")), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := replyWithIn(t, one, "", "STATUS: INFO - ok"); err != nil || got.ParentID != "evt_a" {
		t.Fatalf("single message: %v %+v", err, got)
	}
	if got, err := replyWithIn(t, burst, "", "-event-id", "evt_b", "STATUS: INFO - ok"); err != nil || got.ParentID != "evt_b" || got.TraceID != "trc_evt_b" {
		t.Fatalf("burst + -event-id: %v %+v", err, got)
	}
	if _, err := replyWithIn(t, burst, "", "STATUS: INFO - ok"); err == nil || !strings.Contains(err.Error(), "-event-id") {
		t.Fatalf("a burst without -event-id must name -event-id: %v", err)
	}
	// stdin stays free for the summary.
	if got, err := replyWithIn(t, one, "line 1\nline 2\n", "-summary-file", "-"); err != nil || got.ParentID != "evt_a" || got.Summary != "line 1\nline 2" {
		t.Fatalf("-in with -summary-file -: %v %+v", err, got)
	}
}

func TestReplyInErrors(t *testing.T) {
	dir := t.TempDir()
	one := filepath.Join(dir, "one.json")
	if err := os.WriteFile(one, []byte(burstWait(t, "evt_a")), 0o600); err != nil {
		t.Fatal(err)
	}
	missing := filepath.Join(dir, "nope.json")
	for _, c := range []struct{ file, flag, want string }{
		{one, "-stdin", "mutually exclusive"},
		{missing, "", missing},
	} {
		extra := []string{"STATUS: INFO - ok"}
		if c.flag != "" {
			extra = append([]string{c.flag}, extra...)
		}
		if _, err := replyWithIn(t, c.file, "", extra...); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Fatalf("%s %s: want %q got %v", c.file, c.flag, c.want, err)
		}
	}
}

func TestWatchOnce(t *testing.T) {
	srv := newFakeStream(t, func(n int, w http.ResponseWriter, r *http.Request) {
		sseOpen(w)
		_, _ = w.Write([]byte(sseMsg(5, "team-b", "c") + sseMsg(6, "team-b", "c")))
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	})
	start := time.Now()
	out := captureStdout(t, func() error {
		return cmdWatch(context.Background(), []string{"-url", srv.URL, "-last-n", "5", "-once", "-timeout", "10s"})
	})
	if n := len(outLines(out)); n != 2 || time.Since(start) > 3*time.Second {
		t.Fatalf("-once must print 2 lines and exit fast, got %d in %v:\n%s", n, time.Since(start), out)
	}
}

func TestWatchOnceNoFrames(t *testing.T) {
	srv := newFakeStream(t, func(n int, w http.ResponseWriter, r *http.Request) {
		sseOpen(w)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	})
	start := time.Now()
	out := captureStdout(t, func() error {
		return cmdWatch(context.Background(), []string{"-url", srv.URL, "-last-n", "5", "-once", "-timeout", "10s"})
	})
	if out != "" || time.Since(start) > 3*time.Second {
		t.Fatalf("-once with no frames must exit 0 quietly and fast: %q in %v", out, time.Since(start))
	}
}

func TestDeliveryUsageHeader(t *testing.T) {
	var err error
	usage := runWithStderrFile(t, func() { err = cmdDelivery(context.Background(), []string{"-h"}) })
	if err == nil || !isHelp(err) {
		t.Fatalf("delivery -h must exit via ErrHelp: %v", err)
	}
	if !strings.Contains(usage, "Usage: nervebus delivery [flags] <event-id>") {
		t.Fatalf("delivery -h must show positional <event-id>:\n%s", usage)
	}
}

func TestVersionNoFlags(t *testing.T) {
	// version takes no flags: -h/--help anywhere before "--" prints help, unknown flag fails, no env-file is loaded.
	for _, h := range [][]string{[]string{"-h"}, []string{"--help"}} {
		var err error
		usage := runWithStderrFile(t, func() { err = cmdVersion(context.Background(), h) })
		if !isHelp(err) {
				t.Fatalf("version %v: %v", h, err)
		}
		if !strings.Contains(usage, "Usage: nervebus version") || !strings.Contains(usage, "Takes no flags") {
			t.Fatalf("version %v usage must mention no-flags:\n%s", h, usage)
		}
	}
	if err := cmdVersion(context.Background(), []string{"-env-file", "/tmp/x"}); err == nil || !strings.Contains(err.Error(), "flag provided but not defined") {
		t.Fatalf("version must reject -env-file: %v", err)
	}
	if err := cmdVersion(context.Background(), []string{"extra"}); err == nil {
		t.Fatalf("version must reject positional arg")
	}
}

// -h and --help exit cleanly everywhere; the usage text names -env-file and has no
// placeholder words from a stray backtick.
func TestHelpExitsCleanly(t *testing.T) {
	cmds := map[string]cmdFunc{
		"review": cmdReview, "admin": cmdAdmin, "wait": cmdWait, "reply": cmdReply, "send": cmdSend,
		"heartbeat": cmdHeartbeat, "watch": cmdWatch, "delivery": cmdDelivery, "enroll": cmdEnroll,
	}
	for name, fn := range cmds {
		for _, h := range []string{"-h", "--help"} {
			var err error
			usage := runWithStderrFile(t, func() { err = fn(context.Background(), []string{h}) })
			if err != nil && !isHelp(err) {
				t.Fatalf("%s %s: %v", name, h, err)
			}
			if (name == "review" || name == "admin") && !strings.Contains(usage, "-env-file") {
				t.Fatalf("%s usage must mention -env-file:\n%s", name, usage)
			}
			for _, bad := range []string{"-max reply", "-gen nervebus", "-presence-gen nervebus", "-out reply"} {
				if strings.Contains(usage, bad) {
					t.Fatalf("%s %s: backtick placeholder %q in usage:\n%s", name, h, bad, usage)
				}
			}
		}
	}
}

func isHelp(err error) bool { return errors.Is(err, flag.ErrHelp) }

func TestSendReviewEcho(t *testing.T) {
	srv := newReplyCaptureServer(t, new(bus.Envelope))
	clearReplyEnv(t)
	run := func(extra ...string) map[string]any {
		args := append([]string{"-url", srv.URL, "-token-file", "", "-delivery", "queue", "-to-team", "team-b"}, extra...)
		out := captureStdout(t, func() error { return cmdSendFrom(context.Background(), args, strings.NewReader("")) })
		return decodeObject(t, out)
	}
	m := run("-review", "-artifact-type", "doc", "draft")
	if m["review_required"] != true || m["draft_id"] != "evt_reply" {
		t.Fatalf("-review must echo review_required and draft_id: %v", m)
	}
	if m := run("plain"); m["review_required"] != nil || m["draft_id"] != nil {
		t.Fatalf("a plain send must not echo them: %v", m)
	}
}

// admin verbs ask for help the same way the group does.
func TestAdminVerbHelp(t *testing.T) {
	for _, args := range [][]string{{"entries", "-h"}, {"entries", "--help"}, {"enroll", "-h"}, {"entries", "help"}} {
		var err error
		usage := runWithStderrFile(t, func() { err = cmdAdmin(context.Background(), args) })
		if !isHelp(err) || !strings.Contains(usage, "nervebus admin") {
			t.Fatalf("admin %v: err %v usage %q", args, err, usage)
		}
	}
}
