package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

// readWaitCursor returns the persisted stream sequence from path.
// found is false when the file does not exist (caller falls back to -since-ago/0).
func readWaitCursor(path string) (seq uint64, found bool, err error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("read cursor file %s: %w", path, err)
	}
	s := strings.TrimSpace(string(raw))
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, false, fmt.Errorf("invalid cursor file %s: %q is not a stream sequence", path, s)
	}
	return v, true, nil
}

// writeWaitCursor atomically replaces path with seq (temp file + fsync + rename + dir fsync).
func writeWaitCursor(path string, seq uint64) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, filepath.Base(path)+".*.tmp")
	if err != nil {
		return fmt.Errorf("create cursor temp file: %w", err)
	}
	tmp := f.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmp)
		}
	}()
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return fmt.Errorf("chmod cursor temp file: %w", err)
	}
	if _, err := f.WriteString(strconv.FormatUint(seq, 10) + "\n"); err != nil {
		_ = f.Close()
		return fmt.Errorf("write cursor temp file: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("sync cursor temp file: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close cursor temp file: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("rename cursor file: %w", err)
	}
	cleanup = false
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("open cursor dir: %w", err)
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil && !errors.Is(syncErr, syscall.EINVAL) {
		return fmt.Errorf("sync cursor dir: %w", syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close cursor dir: %w", closeErr)
	}
	return nil
}
