package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"unicode/utf8"
)

// maxSummaryFileBytes matches the envelope cap, so a file that fits can still be sent.
const maxSummaryFileBytes = 64 * 1024

// summaryFromArgs returns the message summary: the positional words joined by a space, or the
// text of -summary-file. A path of "-" reads in, which is only free when the command does not
// already read its original message from stdin. The file's single trailing newline is dropped.
func summaryFromArgs(positional []string, summaryFile string, in io.Reader, stdinTaken bool) (string, error) {
	if summaryFile == "" {
		return strings.Join(positional, " "), nil
	}
	if len(positional) > 0 {
		return "", errors.New("-summary-file cannot be combined with a positional summary")
	}
	r := in
	if summaryFile == "-" {
		if stdinTaken {
			return "", errors.New("-summary-file - cannot be combined with -stdin: stdin already carries the original message")
		}
	} else {
		f, err := os.Open(summaryFile)
		if err != nil {
			return "", fmt.Errorf("-summary-file: %w", err)
		}
		defer func() { _ = f.Close() }()
		r = f
	}
	raw, err := io.ReadAll(io.LimitReader(r, maxSummaryFileBytes+1))
	if err != nil {
		return "", fmt.Errorf("-summary-file: %w", err)
	}
	if len(raw) > maxSummaryFileBytes {
		return "", fmt.Errorf("-summary-file: larger than %d bytes", maxSummaryFileBytes)
	}
	if !utf8.Valid(raw) {
		return "", errors.New("-summary-file: not valid UTF-8 text")
	}
	text := string(raw)
	if rest, ok := strings.CutSuffix(text, "\r\n"); ok {
		return rest, nil
	}
	return strings.TrimSuffix(text, "\n"), nil
}
