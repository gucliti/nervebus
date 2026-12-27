package runner

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDedupLoadTolerance(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, content string
		want          []string
	}{
		{"huge corrupt line", `{"id":"a"}` + "\n" + strings.Repeat("x", 200*1024) + "\n\nnot json\n" + `{"id":""}` + "\n" + `{"id":"b"}` + "\n", []string{"a", "b"}},
		{"unterminated last line", `{"id":"a"}` + "\n" + `{"id":"tail"}`, []string{"a", "tail"}},
	}
	for _, c := range cases {
		path := filepath.Join(t.TempDir(), "dedup.ndjson")
		if err := os.WriteFile(path, []byte(c.content), 0o600); err != nil {
			t.Fatal(err)
		}
		s, err := OpenDedupStore(path, 10)
		if err != nil {
			t.Fatalf("%s: open: %v", c.name, err)
		}
		if len(s.order) != len(c.want) {
			t.Fatalf("%s: got %v want %v", c.name, s.order, c.want)
		}
		for _, id := range c.want {
			if !s.Has(id) {
				t.Fatalf("%s: missing %s in %v", c.name, id, s.order)
			}
		}
		if err := s.Close(); err != nil {
			t.Fatalf("%s: close: %v", c.name, err)
		}
	}
}

func TestDedupFlushFailureAppend(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "dedup.ndjson")
	s, err := OpenDedupStore(path, 3)
	if err != nil {
		t.Fatal(err)
	}
	// A directory squatting on the file path makes append fail.
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkDone("x"); err != nil {
		t.Fatalf("MarkDone must not perform disk I/O: %v", err)
	}
	if !s.Has("x") {
		t.Fatalf("MarkDone must record in memory before flush: %v", s.order)
	}
	if err := s.flush(); err == nil {
		t.Fatal("expected flush persistence error")
	}
	if err := s.Close(); err == nil {
		t.Fatal("Close must report the pending flush error")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	re, err := OpenDedupStore(path, 3)
	if err != nil {
		t.Fatalf("lock not released after failed Close: %v", err)
	}
	if err := re.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestDedupFlushFailureCompact(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "dedup.ndjson")
	s, err := OpenDedupStore(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.MarkDone("old"); err != nil {
		t.Fatal(err)
	}
	if err := s.flush(); err != nil {
		t.Fatalf("initial flush: %v", err)
	}
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkDone("x"); err != nil {
		t.Fatalf("MarkDone must not perform disk I/O: %v", err)
	}
	if err := s.flush(); err == nil {
		t.Fatal("expected compaction persistence error")
	}
	if err := s.Close(); err == nil {
		t.Fatal("Close must report the pending compaction error")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	re, err := OpenDedupStore(path, 1)
	if err != nil {
		t.Fatalf("lock not released after failed Close: %v", err)
	}
	if err := re.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestDedupCloseRestart(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "dedup.ndjson")
	s, err := OpenDedupStore(path, 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b", "c"} {
		if err := s.MarkDone(id); err != nil {
			t.Fatal(err)
		}
	}
	// MarkDone must not create/write the file synchronously.
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("MarkDone wrote the dedup file synchronously: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	requireReopened(t, "graceful close", path, []string{"a", "b", "c"}, nil)

	t.Run("evict at limit", dedupEvictAtLimit)
}

// dedupEvictAtLimit: at the limit the oldest id is evicted, a restart sees the same window,
// and no temp file is left behind.
func dedupEvictAtLimit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dedup.jsonl")
	store, err := OpenDedupStore(path, 3)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	for _, id := range []string{"evt_1", "evt_2", "evt_3", "evt_4"} {
		if err := store.MarkDone(id); err != nil {
			t.Fatalf("mark %s: %v", id, err)
		}
	}
	if store.Has("evt_1") || !store.Has("evt_4") {
		t.Fatalf("expected evt_1 evicted and evt_4 retained")
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	reloaded, err := OpenDedupStore(path, 3)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	t.Cleanup(func() { _ = reloaded.Close() })
	if reloaded.Has("evt_1") || !reloaded.Has("evt_2") || !reloaded.Has("evt_3") || !reloaded.Has("evt_4") {
		t.Fatalf("unexpected reloaded state")
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatalf("readdir: %v", err)
	}
	// Only the data file and its single-owner lock sidecar may remain.
	if len(entries) != 2 || entries[0].Name() != "dedup.jsonl" || entries[1].Name() != "dedup.jsonl.lock" {
		t.Fatalf("expected no stray temp files after compaction, got %v", entries)
	}
}

func TestDedupBackgroundBatchFlush(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "dedup.ndjson")
	s, err := OpenDedupStore(path, 1000)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	for i := 0; i < dedupFlushBatch; i++ {
		if err := s.MarkDone(fmt.Sprintf("evt_batch_%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		b, err := os.ReadFile(path)
		if err == nil && strings.Count(string(b), "evt_batch_") == dedupFlushBatch {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("background batch flush did not persist %d IDs (err=%v)", dedupFlushBatch, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestDedupLockHelper is the child side of TestDedupSingleOwner; it is a no-op in normal runs.
func TestDedupLockHelper(t *testing.T) {
	path := os.Getenv("DEDUP_LOCK_HELPER")
	if path == "" {
		t.Skip("helper only")
	}
	if _, err := OpenDedupStore(path, 10); err != nil {
		fmt.Println("open-failed")
		return
	}
	fmt.Println("locked")
	_, _ = io.ReadAll(os.Stdin) // hold the lock until the parent closes stdin
}

// TestDedupSingleOwner: a second process sharing a -dedup-file must be rejected, and the
// file becomes usable again once the owner exits.
func TestDedupSingleOwner(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dedup.jsonl")
	cmd := exec.Command(os.Args[0], "-test.run=^TestDedupLockHelper$")
	cmd.Env = append(os.Environ(), "DEDUP_LOCK_HELPER="+path)
	in, _ := cmd.StdinPipe()
	out, _ := cmd.StdoutPipe()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, _ := bufio.NewReader(out).ReadString('\n')
	if strings.TrimSpace(line) != "locked" {
		t.Fatalf("helper did not take the lock: %q", line)
	}
	if _, err := OpenDedupStore(path, 10); err == nil || !strings.Contains(err.Error(), "another process") {
		t.Fatalf("second process must be rejected, got %v", err)
	}
	_ = in.Close()
	_ = cmd.Wait()
	s, err := OpenDedupStore(path, 10)
	if err != nil {
		t.Fatalf("lock must be released when the owner exits: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

// dedupFileLines returns the raw lines of the dedup file, keeping empty ones.
func dedupFileLines(t *testing.T, path string) []string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) == 0 {
		return nil
	}
	return strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
}

func parseDedupLine(line string) (dedupEntry, bool) {
	var e dedupEntry
	err := json.Unmarshal([]byte(line), &e)
	return e, err == nil && e.ID != ""
}

// TestDedupNoBlankLines: a fresh or compacted file starts with its first record, and a
// healthy tail is followed directly by the next record.
func TestDedupNoBlankLines(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "dedup.ndjson")
	s, err := OpenDedupStore(path, 10)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.MarkDone("a"); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkDone("b"); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	lines := dedupFileLines(t, path)
	if len(lines) != 2 {
		t.Fatalf("empty file + 2 records = %d lines, want exactly 2: %q", len(lines), lines)
	}
	for _, l := range lines {
		if _, ok := parseDedupLine(l); !ok {
			t.Fatalf("unparseable or blank line %q", l)
		}
	}

	// Compaction rewrites the file into a new one: no leading blank line either.
	small := filepath.Join(t.TempDir(), "small.ndjson")
	c, err := OpenDedupStore(small, 2)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"x", "y", "z"} {
		if err := c.MarkDone(id); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	for _, l := range dedupFileLines(t, small) {
		if _, ok := parseDedupLine(l); !ok {
			t.Fatalf("compacted file has an unparseable or blank line %q", l)
		}
	}
}

// TestDedupTailSeparate: a crash can leave a tail without its newline. The
// next record must start on its own line, so both the old record (when complete) and the
// new one parse, and a half-written record never merges with the new one.
func TestDedupTailSeparate(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	for name, tc := range map[string]struct {
		tail       string
		wantOld    bool
		wantLine   int
		keep, gone []string // ids a reopened store must and must not hold
	}{
		"complete record without newline": {tail: `{"id":"old","ts":"2026-01-01T00:00:00Z"}`, wantOld: true, wantLine: 2, keep: []string{"old", "new"}},
		// A crash mid-record after a good one: the good record and the new one survive a reopen.
		"half-written record": {tail: `{"id":"a"}` + "\n" + `{"id":"cra`, wantOld: false, wantLine: 3, keep: []string{"a", "new"}, gone: []string{"cra"}},
	} {
		path := filepath.Join(dir, strings.ReplaceAll(name, " ", "_")+".ndjson")
		if err := os.WriteFile(path, []byte(tc.tail), 0o600); err != nil {
			t.Fatal(err)
		}
		s, err := OpenDedupStore(path, 10)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.MarkDone("new"); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		lines := dedupFileLines(t, path)
		if len(lines) != tc.wantLine {
			t.Fatalf("%s: %d lines, want %d: %q", name, len(lines), tc.wantLine, lines)
		}
		if e, ok := parseDedupLine(lines[len(lines)-1]); !ok || e.ID != "new" {
			t.Fatalf("%s: the new record must sit alone on the last line: %q", name, lines)
		}
		if _, ok := parseDedupLine(lines[len(lines)-2]); ok != tc.wantOld {
			t.Fatalf("%s: old tail parseable=%v, want %v: %q", name, ok, tc.wantOld, lines)
		}
		requireReopened(t, name, path, tc.keep, tc.gone)
	}
}

// requireReopened reopens the store at path and checks it holds every id in keep and none in gone.
func requireReopened(t *testing.T, label, path string, keep, gone []string) {
	t.Helper()
	re, err := OpenDedupStore(path, 10)
	if err != nil {
		t.Fatal(err)
	}
	if err := re.Close(); err != nil {
		t.Fatalf("%s: close reopened store: %v", label, err)
	}
	for _, id := range keep {
		if !re.Has(id) {
			t.Fatalf("%s: reopen lost %s: %v", label, id, re.order)
		}
	}
	for _, id := range gone {
		if re.Has(id) {
			t.Fatalf("%s: reopen kept %s", label, id)
		}
	}
}
