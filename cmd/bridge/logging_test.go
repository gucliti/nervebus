package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

// useBridgeLog routes the process logger to w for one test. It swaps shared state, so the
// caller must not run in parallel.
func useBridgeLog(t *testing.T, w io.Writer, format, level string) {
	t.Helper()
	l, err := buildProcessLogger(w, format, level)
	if err != nil {
		t.Fatal(err)
	}
	prev := setBridgeLogger(l)
	t.Cleanup(func() { setBridgeLogger(prev) })
}

func TestLoggerRejectsBadValues(t *testing.T) {
	t.Parallel()
	for _, tc := range [][2]string{{"yaml", "info"}, {"", "info"}, {"text", "trace"}, {"json", ""}} {
		if _, err := buildProcessLogger(io.Discard, tc[0], tc[1]); err == nil {
			t.Errorf("format=%q level=%q was accepted", tc[0], tc[1])
		}
	}
}

// TestLogCommonFields: both formats carry time (UTC RFC 3339), level, msg and service, and
// the level filter holds.
func TestLogCommonFields(t *testing.T) {
	t.Parallel()
	var js, tx bytes.Buffer
	for _, c := range []struct {
		buf    *bytes.Buffer
		format string
	}{{&js, logFormatJSON}, {&tx, logFormatText}} {
		l, err := buildProcessLogger(c.buf, c.format, "warn")
		if err != nil {
			t.Fatal(err)
		}
		l.Info("x.dropped")
		l.Warn("x.kept", "n", 1)
	}
	var rec map[string]any
	if err := json.Unmarshal(js.Bytes(), &rec); err != nil {
		t.Fatalf("json log: %v\n%s", err, js.String())
	}
	ts, _ := rec["time"].(string)
	if parsed, err := time.Parse(time.RFC3339Nano, ts); err != nil || !strings.HasSuffix(ts, "Z") || parsed.Location() != time.UTC {
		t.Errorf("time %q is not UTC RFC 3339", ts)
	}
	if rec["level"] != "WARN" || rec["msg"] != "x.kept" || rec["service"] != "bus-bridge" || rec["n"] != float64(1) {
		t.Errorf("json record: %v", rec)
	}
	if strings.Contains(js.String()+tx.String(), "x.dropped") {
		t.Error("a record below the level was written")
	}
	for _, want := range []string{"level=WARN", "msg=x.kept", "service=bus-bridge", "n=1", "time="} {
		if !strings.Contains(tx.String(), want) {
			t.Errorf("text record lacks %q: %s", want, tx.String())
		}
	}
}

func TestErrAttrSanitizes(t *testing.T) {
	t.Parallel()
	got := errAttr(errors.New("dial nats://" + "user:pw-sentinel@host:4222 failed\nFAKE line")).Value.String()
	if strings.Contains(got, "pw-sentinel") || strings.Contains(got, "user:") || strings.ContainsAny(got, "\r\n") {
		t.Fatalf("error not sanitized: %q", got)
	}
	if long := errAttr(errors.New(strings.Repeat("x", 2000))).Value.String(); len(long) > maxErrLogLen+3 {
		t.Fatalf("error not bounded: %d", len(long))
	}
}

// TestErrAttrMasksQuery: userinfo, query and fragment never reach a record, in
// both formats at debug level, including URLs that url.Parse rejects.
func TestErrAttrMasksQuery(t *testing.T) {
	cases := []string{
		"dial nats://" + "u:pw-sentinel@host:bad?token=QUERY-SECRET#frag failed",
		"refs[0].uri https://example.com/spec?sig=REF-SECRET#sec-frag is invalid",
	}
	secrets := []string{"pw-sentinel", "QUERY-SECRET", "REF-SECRET", "frag", "sec-frag"}
	for _, format := range []string{logFormatText, logFormatJSON} {
		var buf bytes.Buffer
		useBridgeLog(t, &buf, format, "debug")
		for _, c := range cases {
			bridgeLog().Error("test.redaction", errAttr(errors.New(c)))
		}
		for _, s := range secrets {
			if strings.Contains(buf.String(), s) {
				t.Errorf("%s: record leaks %q:\n%s", format, s, buf.String())
			}
		}
		if !strings.Contains(buf.String(), "example.com/spec") {
			t.Errorf("%s: the URL path should stay readable:\n%s", format, buf.String())
		}
	}
}
