package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// -out writes exactly what is printed, atomically and 0600, replacing an older file.
func TestWaitOut(t *testing.T) {
	f := newWaitFixture(t, waitMatchEvent)
	dir := t.TempDir()
	out := filepath.Join(dir, "wait.json")
	if err := os.WriteFile(out, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	stdout, _ := waitWithCursor(t, f, cursorAt(t, 0), "-out", out)
	got, err := os.ReadFile(out)
	if err != nil || string(got) != stdout || !strings.Contains(stdout, "e8") {
		t.Fatalf("file must hold the printed JSON.\nfile: %q err %v\nstdout: %q", got, err, stdout)
	}
	if mode := modeOf(t, out); mode != 0o600 {
		t.Fatalf("out file mode = %v, want 0600", mode)
	}
	if left, _ := filepath.Glob(filepath.Join(dir, "*.tmp")); len(left) != 0 {
		t.Fatalf("temp files left behind: %v", left)
	}
	if _, err := parseReplyStdin(got); err != nil {
		t.Fatalf("the out file must feed reply -stdin: %v", err)
	}
}

// No match leaves -out alone, and a failed write prints nothing and keeps the cursor, so the
// message is seen again.
func TestWaitOutFailures(t *testing.T) {
	quiet := newWaitFixture(t)
	dir := t.TempDir()
	existing := filepath.Join(dir, "keep.json")
	if err := os.WriteFile(existing, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	fresh := filepath.Join(dir, "fresh.json")
	for _, p := range []string{existing, fresh} {
		if err := cmdWait(context.Background(), []string{"-url", quiet.URL, "-team", "team-a", "-corr", "c1", "-since", "0", "-timeout", "300ms", "-out", p}); err == nil {
			t.Fatal("expected a timeout error")
		}
	}
	if got, _ := os.ReadFile(existing); string(got) != "old" {
		t.Fatalf("a timeout must not touch -out, got %q", got)
	}
	if _, err := os.Stat(fresh); !os.IsNotExist(err) {
		t.Fatalf("a timeout must not create -out, stat err=%v", err)
	}

	f := newWaitFixture(t, waitMatchEvent)
	squat := filepath.Join(dir, "squat")
	if err := os.Mkdir(squat, 0o700); err != nil {
		t.Fatal(err)
	}
	cursor := filepath.Join(dir, "cursor")
	var err error
	stdout := captureStdout(t, func() error {
		err = cmdWait(context.Background(), []string{"-url", f.URL, "-team", "team-a", "-corr", "c1", "-since", "0", "-timeout", "2s", "-out", squat, "-cursor-file", cursor})
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "out") || stdout != "" {
		t.Fatalf("an unwritable -out must fail clearly and print nothing: err %v stdout %q", err, stdout)
	}
	if _, serr := os.Stat(cursor); !os.IsNotExist(serr) {
		t.Fatalf("the cursor must not advance past an unwritten message, stat err=%v", serr)
	}
}

func TestWaitMax(t *testing.T) {
	events := []waitEvent{msgEvent(8, "e8"), msgEvent(9, "e9"), msgEvent(10, "e10")}
	for name, tc := range map[string]struct {
		extra  []string
		wantN  int
		cursor uint64
	}{
		"default is one": {nil, 1, 8},
		"two of three":   {[]string{"-max", "2"}, 2, 9},
		"burst of three": {[]string{"-max", "5"}, 3, 10},
	} {
		f := newWaitFixture(t, events...)
		cursor, out := cursorAt(t, 0), filepath.Join(t.TempDir(), "out.json")
		stdout, _ := waitWithCursor(t, f, cursor, append([]string{"-out", out}, tc.extra...)...)
		if n := strings.Count(stdout, `"subject"`); n != tc.wantN {
			t.Fatalf("%s: returned %d messages, want %d:\n%s", name, n, tc.wantN, stdout)
		}
		if _, seq, _, err := readWaitCursor(cursor); err != nil || seq != tc.cursor {
			t.Fatalf("%s: cursor %d (%v), want the last returned seq %d", name, seq, err, tc.cursor)
		}
		if tc.wantN > 1 {
			saved, _ := os.ReadFile(out)
			if _, err := parseReplyStdin(saved); err == nil || !strings.Contains(err.Error(), "messages") {
				t.Fatalf("%s: reply -stdin must refuse a multi-message wait output, got %v", name, err)
			}
		}
	}
}

func TestWaitMaxRange(t *testing.T) {
	for _, bad := range []string{"0", "-1", "51"} {
		if _, err := parseWaitFlags([]string{"-max", bad}); err == nil || !strings.Contains(err.Error(), "between 1 and 50") {
			t.Fatalf("-max %s must be rejected, got %v", bad, err)
		}
	}
	for _, ok := range []string{"1", "50"} {
		if _, err := parseWaitFlags([]string{"-max", ok}); err != nil {
			t.Fatalf("-max %s must be accepted: %v", ok, err)
		}
	}
}

// A bad -out fails at startup, naming the path the user gave, before any request is made.
func TestWaitOutValidation(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "plain")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct{ out, want string }{
		"missing directory":  {filepath.Join(dir, "nope", "wake.json"), "does not exist"},
		"names a directory":  {dir + string(filepath.Separator), "names a directory"},
		"is a directory":     {dir, "is a directory"},
		"parent is a file":   {filepath.Join(file, "wake.json"), "not a directory"},
		"seq in a directory": {filepath.Join(dir, "{seq}", "wake.json"), "only allowed in the file name"},
	} {
		f := newWaitFixture(t, waitMatchEvent)
		err := cmdWait(context.Background(), []string{"-url", f.URL, "-team", "team-a", "-since", "0", "-timeout", "2s", "-out", tc.out})
		if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "-out") {
			t.Errorf("%s: err %v, want -out ... %q", name, err, tc.want)
			continue
		}
		if strings.Contains(err.Error(), ".tmp") || strings.Contains(err.Error(), "probe") {
			t.Errorf("%s: the error must name the -out path, not a temp file: %v", name, err)
		}
		if f.sawPath("/healthz") || f.sawPath("/api/stream") {
			t.Errorf("%s: a bad -out must fail before any request", name)
		}
	}
	if os.Geteuid() != 0 {
		ro := filepath.Join(dir, "ro")
		if err := os.Mkdir(ro, 0o500); err != nil {
			t.Fatal(err)
		}
		if err := validateOutPath(filepath.Join(ro, "wake.json")); err == nil || !strings.Contains(err.Error(), "not writable") {
			t.Errorf("read-only directory: %v", err)
		}
	}
	if err := validateOutPath(filepath.Join(dir, "wake-{seq}.json")); err != nil {
		t.Fatalf("a usable path must pass: %v", err)
	}
	if left, _ := filepath.Glob(filepath.Join(dir, ".nervebus-out-probe-*")); len(left) != 0 {
		t.Fatalf("the writability probe must clean up: %v", left)
	}
}

// {seq} in the file name becomes the highest returned seq, so each wake keeps its own file.
func TestWaitOutSeq(t *testing.T) {
	events := []waitEvent{msgEvent(8, "e8"), msgEvent(9, "e9"), msgEvent(10, "e10")}
	for name, tc := range map[string]struct {
		extra []string
		want  string
	}{
		"one message":   {nil, "wake-8.json"},
		"burst highest": {[]string{"-max", "5"}, "wake-10.json"},
	} {
		dir := t.TempDir()
		stdout, _ := waitWithCursor(t, newWaitFixture(t, events...), cursorAt(t, 0), append([]string{"-out", filepath.Join(dir, "wake-{seq}.json")}, tc.extra...)...)
		got, err := os.ReadFile(filepath.Join(dir, tc.want))
		if err != nil || string(got) != stdout {
			t.Errorf("%s: %s must hold the printed JSON: %v", name, tc.want, err)
		}
		if all, _ := filepath.Glob(filepath.Join(dir, "*")); len(all) != 1 {
			t.Errorf("%s: want only %s, found %v", name, tc.want, all)
		}
	}
	dir := t.TempDir()
	quiet := newWaitFixture(t)
	if err := cmdWait(context.Background(), []string{"-url", quiet.URL, "-team", "team-a", "-since", "0", "-timeout", "300ms", "-out", filepath.Join(dir, "wake-{seq}.json")}); err == nil {
		t.Fatal("expected a timeout")
	}
	if all, _ := filepath.Glob(filepath.Join(dir, "*")); len(all) != 0 {
		t.Fatalf("a timeout must leave no file, found %v", all)
	}
}
