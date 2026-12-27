package main

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"regexp"
	"strings"
	"sync/atomic"
	"time"
)

const (
	logFormatText = "text"
	logFormatJSON = "json"
	logService    = "bus-bridge"
	maxErrLogLen  = 512
)

// procLogger holds the process logger. It is swapped atomically so a test can capture output
// without racing the goroutines that log.
var procLogger atomic.Pointer[slog.Logger]

func init() {
	l, err := buildProcessLogger(os.Stderr, logFormatText, "info")
	if err != nil {
		panic(err)
	}
	procLogger.Store(l)
}

// bridgeLog returns the active logger. Every record carries time (UTC), level, msg
// (<domain>.<event>) and service.
func bridgeLog() *slog.Logger { return procLogger.Load() }

// setBridgeLogger installs l and returns the previous logger.
func setBridgeLogger(l *slog.Logger) *slog.Logger { return procLogger.Swap(l) }

// buildProcessLogger builds the logger for w. It rejects an unknown format or level so a typo
// fails at startup instead of silently logging in the wrong shape.
func buildProcessLogger(w io.Writer, format, level string) (*slog.Logger, error) {
	var lvl slog.Level
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		lvl = slog.LevelDebug
	case "info":
		lvl = slog.LevelInfo
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		return nil, fmt.Errorf("-log-level must be debug, info, warn or error, got %q", level)
	}
	opts := &slog.HandlerOptions{Level: lvl, ReplaceAttr: utcTime}
	var h slog.Handler
	switch strings.ToLower(strings.TrimSpace(format)) {
	case logFormatText:
		h = slog.NewTextHandler(w, opts)
	case logFormatJSON:
		h = slog.NewJSONHandler(w, opts)
	default:
		return nil, fmt.Errorf("-log-format must be %s or %s, got %q", logFormatText, logFormatJSON, format)
	}
	return slog.New(h).With("service", logService), nil
}

// utcTime renders the record time as RFC 3339 with nanoseconds in UTC in both formats.
func utcTime(groups []string, a slog.Attr) slog.Attr {
	if len(groups) == 0 && a.Key == slog.TimeKey {
		a.Value = slog.StringValue(a.Value.Time().UTC().Format(time.RFC3339Nano))
	}
	return a
}

var urlUserinfoRE = regexp.MustCompile(`(?i)([a-z][a-z0-9+.-]*://)[^\s/@]*@`)

// urlQueryRE matches the ?query and #fragment of any scheme:// substring. It is textual, so it
// also covers malformed URLs (bad port) that url.Parse rejects.
var urlQueryRE = regexp.MustCompile(`(?i)([a-z][a-z0-9+.-]*://[^\s?#]*)[?#][^\s"'<>)]*`)

// errAttr is the only way an error reaches a log record: a single line, userinfo in URLs
// and query/fragment masked and bounded in length. Errors are never logged through slog.Any.
func errAttr(err error) slog.Attr {
	if err == nil {
		return slog.String("error", "")
	}
	s := urlQueryRE.ReplaceAllString(err.Error(), "${1}?REDACTED")
	s = urlUserinfoRE.ReplaceAllString(s, "${1}REDACTED@")
	s = strings.NewReplacer("\r", " ", "\n", " ").Replace(s)
	if len(s) > maxErrLogLen {
		s = s[:maxErrLogLen] + "..."
	}
	return slog.String("error", s)
}

// fatal logs bridge.fatal and exits 1. err may be nil.
func fatal(reason string, err error) {
	attrs := []any{slog.String("reason", reason)}
	if err != nil {
		attrs = append(attrs, errAttr(err))
	}
	bridgeLog().Error("bridge.fatal", attrs...)
	os.Exit(1)
}
