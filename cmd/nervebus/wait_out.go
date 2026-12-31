package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// outSeqPlaceholder in the file name of -out expands to the highest returned seq, so a wait
// that is re-armed first (as the skill says) never overwrites the previous wake's file.
const outSeqPlaceholder = "{seq}"

// validateOutPath checks -out before wait starts listening, so a bad path fails at once
// instead of after the first match, when no message could ever be printed again. It names the
// path the user gave. {seq} is only allowed in the file name.
func validateOutPath(out string) error {
	if out == "" {
		return nil
	}
	dir, base := filepath.Split(out)
	if base == "" {
		return fmt.Errorf("-out %q: names a directory, not a file", out)
	}
	if strings.Contains(dir, outSeqPlaceholder) {
		return fmt.Errorf("-out %q: %s is only allowed in the file name, not in directories", out, outSeqPlaceholder)
	}
	if dir == "" {
		dir = "."
	}
	fi, err := os.Stat(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("-out %q: directory %q does not exist", out, dir)
	}
	if err != nil {
		return fmt.Errorf("-out %q: directory %q is not usable: %w", out, dir, pathReason(err))
	}
	if !fi.IsDir() {
		return fmt.Errorf("-out %q: %q is not a directory", out, dir)
	}
	if st, err := os.Stat(out); err == nil && st.IsDir() {
		return fmt.Errorf("-out %q: is a directory, not a file", out)
	}
	probe, err := os.CreateTemp(dir, ".nervebus-out-probe-*")
	if err != nil {
		return fmt.Errorf("-out %q: directory %q is not writable: %w", out, dir, pathReason(err))
	}
	name := probe.Name()
	_ = probe.Close()
	return os.Remove(name)
}

// pathReason drops the file name from an OS path error, keeping only why it failed.
func pathReason(err error) error {
	var pe *fs.PathError
	if errors.As(err, &pe) {
		return pe.Err
	}
	return err
}

// expandOutSeq replaces {seq} in the -out path with the highest seq of the result.
func expandOutSeq(out string, res waitResult) string {
	if !strings.Contains(out, outSeqPlaceholder) {
		return out
	}
	var top uint64
	for _, m := range res.Messages {
		top = max(top, m.Seq)
	}
	return strings.ReplaceAll(out, outSeqPlaceholder, strconv.FormatUint(top, 10))
}
