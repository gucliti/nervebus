package authfile

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

const lockTimeout = 10 * time.Second

// NewToken returns a fresh bearer token: "nb_" plus 32 random bytes in base64url.
func NewToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate token: %w", err)
	}
	return "nb_" + base64.RawURLEncoding.EncodeToString(b), nil
}

// Lock takes an exclusive advisory lock on <path>.lock (a name the directory loader never
// reads) so two CLI edits of one auth file cannot overwrite each other. Hold it across the
// whole read-modify-write.
func Lock(path string) (unlock func(), err error) {
	f, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open lock: %w", err)
	}
	deadline := time.Now().Add(lockTimeout)
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			break
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) || time.Now().After(deadline) {
			_ = f.Close()
			return nil, fmt.Errorf("lock %s.lock: %w", path, err)
		}
		time.Sleep(25 * time.Millisecond)
	}
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}, nil
}

// ReadEntries reads one auth file for editing. A missing file is an empty list.
func ReadEntries(path string) ([]Entry, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read auth file: %w", err)
	}
	return Parse(data)
}

// Write validates entries as a whole and replaces path atomically (see commit).
func Write(path string, entries []Entry) error {
	if len(entries) == 0 {
		return fmt.Errorf("refusing to write an empty auth file: %w", ErrEmpty)
	}
	// Validate what the caller holds, not what survives marshaling: omitempty drops an empty
	// list, which would turn an invalid allowed_target_teams into "no limit" before commit
	// ever sees it.
	if err := ValidateAll(entries, nil); err != nil {
		return err
	}
	data, err := json.MarshalIndent(entries, "", "  ")
	if err != nil {
		return err
	}
	return commit(path, append(data, '\n'))
}

// Undo swaps path with <path>.prev after validating the backup. Running it twice is a redo.
func Undo(path string) error {
	data, err := os.ReadFile(path + ".prev")
	if err != nil {
		return fmt.Errorf("no previous version to restore: %w", err)
	}
	return commit(path, data)
}

// commit makes data the new content of path: write a 0600 temp file in the same
// directory, re-parse and validate it, fsync it, copy the old file to <path>.prev (0600),
// then rename the temp over path. A failure at any step leaves path as it was.
func commit(path string, data []byte) error {
	list, err := Parse(data)
	if err != nil {
		return err
	}
	if len(list) == 0 {
		return fmt.Errorf("refusing to write an empty auth file: %w", ErrEmpty)
	}
	if err := ValidateAll(list, nil); err != nil {
		return err
	}
	tmp, err := writeTemp(path, data)
	if err != nil {
		return err
	}
	old, err := os.ReadFile(path)
	switch {
	case err == nil:
		if err := atomicWrite(path+".prev", old); err != nil {
			_ = os.Remove(tmp)
			return fmt.Errorf("back up previous auth file: %w", err)
		}
	case !errors.Is(err, os.ErrNotExist):
		_ = os.Remove(tmp)
		return fmt.Errorf("read auth file: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("replace auth file: %w", err)
	}
	return syncDir(filepath.Dir(path))
}

// writeTemp writes data to a hidden 0600 file next to path and fsyncs it. The name starts
// with a dot, so a directory loader never reads a half-written file.
func writeTemp(path string, data []byte) (string, error) {
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return "", fmt.Errorf("create temp file: %w", err)
	}
	name := f.Name()
	fail := func(err error) (string, error) {
		_ = f.Close()
		_ = os.Remove(name)
		return "", fmt.Errorf("write temp file: %w", err)
	}
	if err := f.Chmod(0o600); err != nil {
		return fail(err)
	}
	if _, err := f.Write(data); err != nil {
		return fail(err)
	}
	if err := f.Sync(); err != nil {
		return fail(err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(name)
		return "", fmt.Errorf("write temp file: %w", err)
	}
	return name, nil
}

func atomicWrite(path string, data []byte) error {
	tmp, err := writeTemp(path, data)
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return syncDir(filepath.Dir(path))
}

// WriteNew writes a 0600 file that must not exist yet (credentials for an agent). The
// content is complete and fsynced before the name appears, and an existing file is never
// replaced.
func WriteNew(path string, data []byte) error {
	tmp, err := writeTemp(path, data)
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp) }()
	if err := os.Link(tmp, path); err != nil {
		if errors.Is(err, os.ErrExist) {
			return fmt.Errorf("%s already exists; remove it first", path)
		}
		return err
	}
	return syncDir(filepath.Dir(path))
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err == nil {
		_ = d.Sync() // some filesystems refuse fsync on a directory; the rename already happened
		err = d.Close()
	}
	return err
}
