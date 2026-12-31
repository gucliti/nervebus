package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gucliti/nervebus/internal/bus"
)

func TestSummaryFile(t *testing.T) {
	var got bus.Envelope
	srv := newReplyCaptureServer(t, &got)
	clearReplyEnv(t)
	dir := t.TempDir()
	file := func(text string) string {
		p := filepath.Join(t.TempDir(), "s.txt")
		if err := os.WriteFile(p, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	send := func(stdin string, extra ...string) (string, error) {
		got = bus.Envelope{}
		args := append([]string{"-url", srv.URL, "-token-file", "", "-delivery", "queue", "-to-team", "team-b"}, extra...)
		var err error
		out := captureStdout(t, func() error {
			err = cmdSendFrom(context.Background(), args, strings.NewReader(stdin))
			return nil
		})
		return out, err
	}

	// One trailing newline goes (LF or CRLF); text, backticks and inner newlines stay.
	for in, want := range map[string]string{
		"STATUS: INFO - a\nline `two`\n": "STATUS: INFO - a\nline `two`",
		"crlf\r\n":                       "crlf",
		"keep one\n\n":                   "keep one\n",
		"no newline":                     "no newline",
	} {
		if _, err := send("", "-summary-file", file(in)); err != nil || got.Summary != want {
			t.Fatalf("file %q: summary %q err %v, want %q", in, got.Summary, err, want)
		}
	}
	if _, err := send("piped text\n", "-summary-file", "-"); err != nil || got.Summary != "piped text" {
		t.Fatalf("-summary-file - must read stdin: %q %v", got.Summary, err)
	}

	// Refusals publish nothing.
	p := file("body")
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"positional too": {[]string{"-summary-file", p, "extra"}, "cannot be combined with a positional summary"},
		"missing file":   {[]string{"-summary-file", filepath.Join(dir, "nope.txt")}, "-summary-file"},
		"too large":      {[]string{"-summary-file", file(strings.Repeat("x", maxSummaryFileBytes+1))}, "larger than 65536 bytes"},
		"not utf8":       {[]string{"-summary-file", file("bad \xff\xfe bytes")}, "not valid UTF-8"},
	} {
		if _, err := send("", tc.args...); err == nil || !strings.Contains(err.Error(), tc.want) || got.Kind != "" {
			t.Fatalf("%s: err %v published %+v, want error containing %q and no publish", name, err, got, tc.want)
		}
	}
	if _, err := send("", "-summary-file", file(strings.Repeat("y", maxSummaryFileBytes))); err != nil || len(got.Summary) != maxSummaryFileBytes {
		t.Fatalf("a file of exactly 64 KiB must be accepted: %v", err)
	}
}

func TestReplySummaryFile(t *testing.T) {
	var got bus.Envelope
	srv := newReplyCaptureServer(t, &got)
	clearReplyEnv(t)
	p := filepath.Join(t.TempDir(), "r.txt")
	if err := os.WriteFile(p, []byte("STATUS: INFO - from file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	base := []string{"-url", srv.URL, "-token-file", "", "-trace", "", "-corr", ""}
	reply := func(stdin string, extra ...string) error {
		got = bus.Envelope{}
		return cmdReplyFrom(context.Background(), append(append([]string{}, base...), extra...), strings.NewReader(stdin))
	}
	captureStdout(t, func() error {
		if err := reply(replyStdinWait(t, 1), "-stdin", "-summary-file", p); err != nil {
			t.Fatalf("reply -stdin -summary-file: %v", err)
		}
		return nil
	})
	if got.Summary != "STATUS: INFO - from file" || got.ParentID != "evt_in" || got.TraceID != "trc_in" {
		t.Fatalf("summary from file with the thread kept: %+v", got)
	}

	got = bus.Envelope{}
	if err := reply(replyStdinWait(t, 1), "-stdin", "-summary-file", "-"); err == nil || !strings.Contains(err.Error(), "cannot be combined with -stdin") || got.Summary != "" {
		t.Fatalf("-stdin with -summary-file - must be refused before publishing: %v %+v", err, got)
	}
	if err := reply(replyStdinWait(t, 1), "-stdin", "-summary-file", p, "extra"); err == nil || !strings.Contains(err.Error(), "positional") {
		t.Fatalf("positional summary with -summary-file must be refused: %v", err)
	}
	captureStdout(t, func() error {
		if err := reply("typed on stdin\n", "-delivery", "queue", "-to-team", "team-b", "-summary-file", "-"); err != nil {
			t.Fatalf("reply -summary-file - without -stdin: %v", err)
		}
		return nil
	})
	if got.Summary != "typed on stdin" {
		t.Fatalf("summary %q", got.Summary)
	}
}
