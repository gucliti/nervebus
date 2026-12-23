package runner

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type dedupEntry struct {
	ID string `json:"id"`
	TS string `json:"ts"`
}

// DedupStore persists recently completed envelope IDs across runner restarts (ADR-0010 §4).
type DedupStore struct {
	mu    sync.Mutex
	path  string
	limit int
	seen  map[string]struct{}
	order []string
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
	if err := s.loadExisting(); err != nil {
		return nil, err
	}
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
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		var e dedupEntry
		if err := json.Unmarshal(scanner.Bytes(), &e); err != nil || e.ID == "" {
			continue
		}
		s.recordInMemory(e.ID)
	}
	return scanner.Err()
}

func (s *DedupStore) recordInMemory(id string) {
	if _, exists := s.seen[id]; exists {
		return
	}
	s.seen[id] = struct{}{}
	s.order = append(s.order, id)
	for len(s.order) > s.limit {
		oldest := s.order[0]
		s.order = s.order[1:]
		delete(s.seen, oldest)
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

// MarkDone records an envelope ID durably on disk before the caller sends ACK.
func (s *DedupStore) MarkDone(id string) error {
	if id == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.seen[id]; exists {
		return nil
	}
	wasFull := len(s.order) >= s.limit
	s.recordInMemory(id)
	if s.path == "" {
		return nil
	}
	if wasFull {
		return s.compactLocked()
	}
	return s.appendLocked(id)
}

func writeDedupEntries(path string, flags int, ids []string) error {
	if dir := filepath.Dir(path); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("create dedup dir: %w", err)
		}
	}
	f, err := os.OpenFile(path, flags, 0o600)
	if err != nil {
		return fmt.Errorf("open dedup file: %w", err)
	}
	nowTS := time.Now().UTC().Format(time.RFC3339Nano)
	for _, id := range ids {
		line, err := json.Marshal(dedupEntry{ID: id, TS: nowTS})
		if err != nil {
			_ = f.Close()
			return err
		}
		if _, err := f.Write(append(line, '\n')); err != nil {
			_ = f.Close()
			return err
		}
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func (s *DedupStore) appendLocked(id string) error {
	return writeDedupEntries(s.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, []string{id})
}

func (s *DedupStore) compactLocked() error {
	tmp := s.path + ".tmp"
	if err := writeDedupEntries(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, s.order); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}
