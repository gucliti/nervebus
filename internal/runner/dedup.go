package runner

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

type dedupEntry struct {
	ID string `json:"id"`
	TS string `json:"ts"`
}

const (
	dedupFlushInterval = time.Second
	dedupFlushBatch    = 256
)

// DedupStore persists recently completed envelope IDs across runner restarts.
//
// The completion path is deliberately asynchronous: MarkDone only records the ID in
// memory and a pending buffer, and a background flusher writes batches of IDs with one
// Sync. A crash can therefore lose an unflushed batch and re-execute those IDs. This is
// at-least-once, not exactly-once; callers must not rely on the dedup file for exactly-once
// delivery. Errors are surfaced by the background flush and Close (and via the optional
// error handler), never on the message/ack path.
type DedupStore struct {
	mu    sync.Mutex
	path  string
	limit int
	seen  map[string]struct{}
	order []string
	// lock holds the exclusive advisory lock on path+".lock" for the process lifetime.
	lock *os.File

	pending       []string
	compactNeeded bool
	flushMu       sync.Mutex

	wakeCh chan struct{}
	stopCh chan struct{}
	doneCh chan struct{}

	closeMu  sync.Mutex
	closed   bool
	closeErr error

	errMu sync.Mutex
	onErr func(error)
}

// lockDedupFile takes a non-blocking exclusive POSIX lock on a sidecar file. The data file
// is replaced by rename on compaction, so locking it directly would not survive. POSIX
// locks are per process: a second process fails, re-opening within one process does not.
func lockDedupFile(path string) (*os.File, error) {
	if dir := filepath.Dir(path); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("create dedup dir: %w", err)
		}
	}
	f, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open dedup lock: %w", err)
	}
	lk := syscall.Flock_t{Type: syscall.F_WRLCK, Whence: 0}
	if err := syscall.FcntlFlock(f.Fd(), syscall.F_SETLK, &lk); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("dedup file %s is in use by another process (-dedup-file is single-owner; give each runner its own): %w", path, err)
	}
	return f, nil
}

func OpenDedupStore(path string, limit int) (*DedupStore, error) {
	if limit <= 0 {
		limit = DefaultDedupLimit
	}
	s := &DedupStore{
		path:  path,
		limit: limit,
		seen:  make(map[string]struct{}, limit),
		order: make([]string, 0, limit),
	}
	if path == "" {
		return s, nil
	}
	lock, err := lockDedupFile(path)
	if err != nil {
		return nil, err
	}
	s.lock = lock
	if err := s.loadExisting(); err != nil {
		_ = lock.Close()
		s.lock = nil
		return nil, err
	}
	s.wakeCh = make(chan struct{}, 1)
	s.stopCh = make(chan struct{})
	s.doneCh = make(chan struct{})
	go s.flushLoop()
	return s, nil
}

func (s *DedupStore) loadExisting() error {
	f, err := os.Open(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("open dedup file: %w", err)
	}
	defer func() { _ = f.Close() }()

	// ReadBytes (unlike bufio.Scanner) has no line-length cap, so one oversized corrupt
	// line cannot abort the load. Empty, non-JSON and ID-less lines are skipped.
	r := bufio.NewReader(f)
	for {
		line, err := r.ReadBytes('\n')
		var e dedupEntry
		if json.Unmarshal(bytes.TrimSpace(line), &e) == nil && e.ID != "" {
			s.recordInMemoryLocked(e.ID)
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read dedup file: %w", err)
		}
	}
}

func (s *DedupStore) recordInMemoryLocked(id string) {
	if _, exists := s.seen[id]; exists {
		return
	}
	s.seen[id] = struct{}{}
	s.order = append(s.order, id)
	for len(s.order) > s.limit {
		oldest := s.order[0]
		s.order = s.order[1:]
		delete(s.seen, oldest)
		s.compactNeeded = true
	}
}

func (s *DedupStore) Has(id string) bool {
	if id == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.seen[id]
	return ok
}

// MarkDone records an envelope ID as completed in memory and queues it for the next
// batched flush. It deliberately performs no file open/write/Sync: ACK never waits on
// disk, and a crash before the background flush may re-execute this ID (at-least-once).
func (s *DedupStore) MarkDone(id string) error {
	if id == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.seen[id]; exists {
		return nil
	}
	s.recordInMemoryLocked(id)
	if s.path != "" {
		s.pending = append(s.pending, id)
		if len(s.pending) >= dedupFlushBatch {
			select {
			case s.wakeCh <- struct{}{}:
			default:
			}
		}
	}
	return nil
}

// SetErrorHandler installs a callback for background flush errors. Flush/Close also return
// the error directly; the handler is for logging from the owning runner.
func (s *DedupStore) SetErrorHandler(fn func(error)) {
	s.errMu.Lock()
	s.onErr = fn
	s.errMu.Unlock()
}

func (s *DedupStore) reportError(err error) {
	if err == nil {
		return
	}
	s.errMu.Lock()
	fn := s.onErr
	s.errMu.Unlock()
	if fn != nil {
		fn(err)
	}
}

// flush writes the pending batch (and compacts when the in-memory window has evicted
// entries) with a single Sync, then returns any persistence error.
func (s *DedupStore) flush() error {
	if s.path == "" {
		return nil
	}
	s.flushMu.Lock()
	defer s.flushMu.Unlock()

	s.mu.Lock()
	if len(s.pending) == 0 && !s.compactNeeded {
		s.mu.Unlock()
		return nil
	}
	pending := s.pending
	s.pending = nil
	order := append([]string(nil), s.order...)
	compact := s.compactNeeded
	s.compactNeeded = false
	s.mu.Unlock()

	var err error
	if compact {
		err = s.compactLocked(order)
	} else {
		err = s.appendBatchLocked(pending)
	}
	if err != nil {
		s.mu.Lock()
		s.pending = append(pending, s.pending...)
		if compact {
			s.compactNeeded = true
		}
		s.mu.Unlock()
		return err
	}
	return nil
}

func (s *DedupStore) flushLoop() {
	defer close(s.doneCh)
	t := time.NewTicker(dedupFlushInterval)
	defer t.Stop()
	for {
		select {
		case <-s.stopCh:
			return
		case <-t.C:
			if err := s.flush(); err != nil {
				s.reportError(err)
			}
		case <-s.wakeCh:
			if err := s.flush(); err != nil {
				s.reportError(err)
			}
		}
	}
}

// Close stops the background flusher, flushes remaining pending IDs, and releases the
// single-owner lock. It returns the first flush/lock-close error. It is idempotent.
func (s *DedupStore) Close() error {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	if s.closed {
		return s.closeErr
	}
	s.closed = true
	if s.stopCh != nil {
		close(s.stopCh)
		<-s.doneCh
	}
	err := s.flush()
	if s.lock != nil {
		if cerr := s.lock.Close(); err == nil {
			err = cerr
		}
		s.lock = nil
	}
	s.closeErr = err
	return err
}

// unterminatedTail reports whether f ends with a byte other than '\n', the mark of a
// record cut short by a crash. An empty file has no tail.
func unterminatedTail(f *os.File) (bool, error) {
	info, err := f.Stat()
	if err != nil || info.Size() == 0 {
		return false, err
	}
	var last [1]byte
	if _, err := f.ReadAt(last[:], info.Size()-1); err != nil {
		return false, err
	}
	return last[0] != '\n', nil
}

// writeDedupFileEntries appends one line per id. With fixTail, a leading '\n' first
// terminates a crash-truncated tail so it cannot merge with the first new record.
func writeDedupFileEntries(f *os.File, ids []string, fixTail bool) error {
	nowTS := time.Now().UTC().Format(time.RFC3339Nano)
	var buf bytes.Buffer
	if fixTail {
		buf.WriteByte('\n')
	}
	for _, id := range ids {
		line, err := json.Marshal(dedupEntry{ID: id, TS: nowTS})
		if err != nil {
			return err
		}
		buf.Write(line)
		buf.WriteByte('\n')
	}
	if _, err := f.Write(buf.Bytes()); err != nil {
		return err
	}
	return f.Sync()
}

func (s *DedupStore) appendBatchLocked(ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	if dir := filepath.Dir(s.path); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("create dedup dir: %w", err)
		}
	}
	f, err := os.OpenFile(s.path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("open dedup file: %w", err)
	}
	fixTail, writeErr := unterminatedTail(f)
	if writeErr == nil {
		writeErr = writeDedupFileEntries(f, ids, fixTail)
	}
	closeErr := f.Close()
	if writeErr != nil {
		return writeErr
	}
	return closeErr
}

func (s *DedupStore) compactLocked(ids []string) error {
	dir := filepath.Dir(s.path)
	if dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("create dedup dir: %w", err)
		}
	} else {
		dir = "."
	}
	f, err := os.CreateTemp(dir, filepath.Base(s.path)+".*.tmp")
	if err != nil {
		return fmt.Errorf("create dedup temp file: %w", err)
	}
	tmpPath := f.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return fmt.Errorf("chmod dedup temp file: %w", err)
	}
	if err := writeDedupFileEntries(f, ids, false); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, s.path); err != nil {
		return fmt.Errorf("rename dedup temp file: %w", err)
	}
	cleanup = false
	return nil
}
