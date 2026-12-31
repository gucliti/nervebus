package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/gucliti/nervebus/internal/client"
)

// readWaitCursor returns the stream epoch (empty for a legacy file) and the persisted stream
// sequence from path. Accepted forms: "<seq>" (legacy) and "<epoch> <seq>". found is false
// when the file does not exist (caller falls back to -since-ago/0).
func readWaitCursor(path string) (epoch string, seq uint64, found bool, err error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", 0, false, nil
		}
		return "", 0, false, fmt.Errorf("read cursor file %s: %w", path, err)
	}
	s := strings.TrimSpace(string(raw))
	fields := strings.Fields(s)
	switch len(fields) {
	case 1:
		seq, err = strconv.ParseUint(fields[0], 10, 64)
	case 2:
		epoch = fields[0]
		seq, err = strconv.ParseUint(fields[1], 10, 64)
	default:
		err = fmt.Errorf("want \"<seq>\" or \"<epoch> <seq>\"")
	}
	if err != nil {
		return "", 0, false, fmt.Errorf("invalid cursor file %s: %q is not a stream cursor", path, s)
	}
	return epoch, seq, true, nil
}

// writeWaitCursor atomically replaces path with the cursor (temp file + fsync + rename + dir
// fsync). With an epoch it writes "<epoch> <seq>"; without one it writes the legacy "<seq>".
func writeWaitCursor(path, epoch string, seq uint64) error {
	if strings.ContainsAny(epoch, " \t\r\n") {
		return fmt.Errorf("invalid stream epoch %q", epoch)
	}
	text := strconv.FormatUint(seq, 10)
	if epoch != "" {
		text = epoch + " " + text
	}
	return writeFileAtomic(path, []byte(text+"\n"), "cursor")
}

// writeFileAtomic replaces path with data: a 0600 temp file in the same directory is written
// and fsynced, renamed over path, and the directory is fsynced. A failure leaves path as it
// was and removes the temp file. what names the file in error messages.
func writeFileAtomic(path string, data []byte, what string) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, filepath.Base(path)+".*.tmp")
	if err != nil {
		return fmt.Errorf("create %s temp file: %w", what, err)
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
		return fmt.Errorf("chmod %s temp file: %w", what, err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return fmt.Errorf("write %s temp file: %w", what, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("sync %s temp file: %w", what, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close %s temp file: %w", what, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("rename %s file: %w", what, err)
	}
	cleanup = false
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("open %s dir: %w", what, err)
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil && !errors.Is(syncErr, syscall.EINVAL) {
		return fmt.Errorf("sync %s dir: %w", what, syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close %s dir: %w", what, closeErr)
	}
	return nil
}

// epochAfterWait returns the stream epoch to stamp on the cursor of a matched wait. After a
// reconnect, a reset frame or a match at or below the start seq, AGENTS_STREAM may have been
// recreated while waiting, so the startup epoch could be stale and the next start would
// replay from 0 once more: the epoch is read again from /healthz, and the startup epoch is
// kept when that fails. Without -cursor-file or a match nothing is read.
func epochAfterWait(ctx context.Context, cli *client.Client, cursorFile, startEpoch string, startSeq uint64, res waitResult, info waitStreamInfo) string {
	if cursorFile == "" || len(res.Messages) == 0 {
		return startEpoch
	}
	if info.reconnects == 0 && info.resets == 0 && res.Messages[0].Seq > startSeq {
		return startEpoch
	}
	hctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	health, err := cli.Health(hctx)
	if err != nil || health.StreamEpoch == "" {
		return startEpoch
	}
	return health.StreamEpoch
}
