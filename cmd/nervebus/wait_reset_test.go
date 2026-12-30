package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func waitWithCursor(t *testing.T, f *waitFixture, cursor string, extra ...string) (stdout, stderr string) {
	t.Helper()
	args := append([]string{"-url", f.URL, "-team", "team-a", "-corr", "c1", "-cursor-file", cursor, "-timeout", "2s"}, extra...)
	stderr = runWithStderrFile(t, func() {
		stdout = captureStdout(t, func() error { return cmdWait(context.Background(), args) })
	})
	return stdout, stderr
}

func cursorAt(t *testing.T, seq uint64) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "cursor")
	if err := writeWaitCursor(path, "", seq); err != nil {
		t.Fatal(err)
	}
	return path
}

// A cursor above last_seq means the store was reset: replay from 0 and rewrite the cursor.
func TestWaitCursorStoreReset(t *testing.T) {
	f := newWaitFixture(t, msgEvent(1, "e1"))
	f.lastSeq = 1
	cur := cursorAt(t, 232)
	out, stderr := waitWithCursor(t, f, cur)
	if !strings.Contains(stderr, "wait cursor 232 exceeds last_seq 1 (store reset?); replaying from 0") {
		t.Fatalf("missing reset warning, stderr=%q", stderr)
	}
	if !strings.Contains(f.streamQuery(), "since_seq=0") || !strings.Contains(out, "e1") {
		t.Fatalf("reset must replay seq 1 from 0: query=%q out=%s", f.streamQuery(), out)
	}
	if _, got, _, err := readWaitCursor(cur); err != nil || got != 1 {
		t.Fatalf("cursor file must be rewritten to the matched seq 1, got %d err=%v", got, err)
	}
}

// An explicit -since above last_seq stays a typo guard and clamps.
func TestWaitSinceClamps(t *testing.T) {
	f := newWaitFixture(t, msgEvent(1, "e1"), msgEvent(2, "e2"))
	f.lastSeq = 1
	cur := cursorAt(t, 232)
	_, stderr := waitWithCursor(t, f, cur, "-since", "232")
	if !strings.Contains(stderr, "clamping to 1") || strings.Contains(stderr, "store reset") {
		t.Fatalf("explicit -since must clamp, not reset: %q", stderr)
	}
	if !strings.Contains(f.streamQuery(), "since_seq=1") {
		t.Fatalf("query=%q", f.streamQuery())
	}
}

// A cursor equal to last_seq is a normal resume: no warning, no replay.
func TestWaitCursorAtLast(t *testing.T) {
	f := newWaitFixture(t, msgEvent(1, "e1"), msgEvent(2, "e2"))
	f.lastSeq = 1
	cur := cursorAt(t, 1)
	out, stderr := waitWithCursor(t, f, cur)
	if strings.Contains(stderr, "warning") {
		t.Fatalf("unexpected warning: %q", stderr)
	}
	if !strings.Contains(f.streamQuery(), "since_seq=1") || strings.Contains(out, "e1") || !strings.Contains(out, "e2") {
		t.Fatalf("resume strictly after 1: query=%q out=%s", f.streamQuery(), out)
	}
}

// The cursor carries "<epoch> <seq>": same epoch resumes, a changed epoch resets from 0 even
// when the new stream grew past the old cursor.
func TestWaitCursorEpoch(t *testing.T) {
	t.Run("same epoch resumes and stamps epoch", func(t *testing.T) {
		f := newWaitFixture(t, msgEvent(3, "e3"))
		f.lastSeq, f.epoch = 3, "2026-01-01T00:00:00Z"
		cur := cursorAt(t, 2)
		_, stderr := waitWithCursor(t, f, cur)
		if strings.Contains(stderr, "warning") || !strings.Contains(f.streamQuery(), "since_seq=2") {
			t.Fatalf("same epoch must resume at 2: stderr=%q query=%q", stderr, f.streamQuery())
		}
		epoch, seq, found, err := readWaitCursor(cur)
		if err != nil || !found || epoch != "2026-01-01T00:00:00Z" || seq != 3 {
			t.Fatalf("cursor must be written as '<epoch> 3', got epoch=%q seq=%d err=%v", epoch, seq, err)
		}
	})
	t.Run("changed epoch replays from 0", func(t *testing.T) {
		f := newWaitFixture(t, msgEvent(1, "e1"), msgEvent(5, "e5"))
		f.lastSeq, f.epoch = 5, "2026-02-02T00:00:00Z"
		cur := filepath.Join(t.TempDir(), "cursor")
		if err := writeWaitCursor(cur, "2026-01-01T00:00:00Z", 2); err != nil {
			t.Fatal(err)
		}
		out, stderr := waitWithCursor(t, f, cur)
		if !strings.Contains(stderr, "stream_epoch 2026-01-01T00:00:00Z changed to 2026-02-02T00:00:00Z") ||
			!strings.Contains(stderr, "replaying from 0") {
			t.Fatalf("missing epoch reset warning: %q", stderr)
		}
		if !strings.Contains(f.streamQuery(), "since_seq=0") || !strings.Contains(out, "e1") {
			t.Fatalf("epoch reset must replay from 0: query=%q out=%s", f.streamQuery(), out)
		}
		epoch, seq, found, err := readWaitCursor(cur)
		if err != nil || !found || epoch != "2026-02-02T00:00:00Z" || seq != 1 {
			t.Fatalf("cursor must be rewritten with the new epoch and seq 1, got epoch=%q seq=%d err=%v", epoch, seq, err)
		}
	})
}

func TestReadWaitCursorForms(t *testing.T) {
	dir := t.TempDir()
	for _, tc := range []struct {
		name, content string
		epoch         string
		seq           uint64
		ok            bool
	}{
		{"legacy seq", "7\n", "", 7, true},
		{"epoch and seq", "2026-01-01T00:00:00Z 12\n", "2026-01-01T00:00:00Z", 12, true},
		{"empty", "", "", 0, false},
		{"negative", "-1", "", 0, false},
		{"extra token", "e 1 2", "", 0, false},
		{"bad seq", "e abc", "", 0, false},
	} {
		path := filepath.Join(dir, strings.ReplaceAll(tc.name, " ", "_"))
		if err := os.WriteFile(path, []byte(tc.content), 0o600); err != nil {
			t.Fatal(err)
		}
		epoch, seq, found, err := readWaitCursor(path)
		if tc.ok {
			if err != nil || !found || epoch != tc.epoch || seq != tc.seq {
				t.Fatalf("%s: epoch=%q seq=%d found=%v err=%v", tc.name, epoch, seq, found, err)
			}
		} else if err == nil || found {
			t.Fatalf("%s: malformed cursor must be rejected, epoch=%q seq=%d found=%v", tc.name, epoch, seq, found)
		}
	}
	if err := writeWaitCursor(filepath.Join(dir, "bad"), "has space", 1); err == nil {
		t.Fatal("epoch with whitespace must be refused")
	}
}
