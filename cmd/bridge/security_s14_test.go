package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/nats-io/nats.go/jetstream"
)

type stubMsg struct {
	jetstream.Msg
	subject string
	data    []byte
	seq     uint64
	zeroTS  bool
}

func (m stubMsg) Subject() string { return m.subject }
func (m stubMsg) Data() []byte    { return m.data }
func (m stubMsg) Metadata() (*jetstream.MsgMetadata, error) {
	ts := time.Now().UTC()
	if m.zeroTS {
		ts = time.Time{}
	}
	return &jetstream.MsgMetadata{
		Sequence:  jetstream.SequencePair{Stream: m.seq},
		Timestamp: ts,
	}, nil
}

type failingStatusKV struct {
	jetstream.KeyValue
}

func (failingStatusKV) Status(context.Context) (jetstream.KeyValueStatus, error) {
	return nil, errors.New("kv unavailable")
}

func TestRedactURL(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		raw    string
		secret string
	}{
		{"nats://alice:s3cr3t@127.0.0.1:4222", "s3cr3t"},
		{"nats://tok_only_secret@127.0.0.1:4222", "tok_only_secret"},
		{"nats://127.0.0.1:4222?token=qsecret", "qsecret"},
	} {
		got := bus.RedactURL(tc.raw)
		if strings.Contains(got, tc.secret) {
			t.Fatalf("secret %q leaked in redacted URL %q", tc.secret, got)
		}
		if !strings.Contains(got, "127.0.0.1:4222") {
			t.Fatalf("expected host preserved, got %q", got)
		}
	}
	if clean := bus.RedactURL("nats://127.0.0.1:4222"); clean != "nats://127.0.0.1:4222" {
		t.Fatalf("expected clean URL unchanged, got %q", clean)
	}
	if bad := bus.RedactURL("://user:pass@bad"); bad != "<invalid-url>" {
		t.Fatalf("expected <invalid-url> for malformed URL, got %q", bad)
	}
}

func TestSanitizeSSEValidates(t *testing.T) {
	t.Parallel()
	bad := stubMsg{subject: "agents.w.msg.a.b", seq: 7, data: []byte(`{"ws":"w","from":"a","kind":"bogus"}`)}
	if _, _, ok := sanitizeSSEEnvelope(bad, nil); ok {
		t.Fatal("expected invalid direct-NATS envelope to be dropped by sanitizeSSEEnvelope")
	}
	good := stubMsg{subject: "agents.w.evt.a.idle", seq: 8, data: []byte(`{"ws":"w","from":"a","kind":"event","state":"idle"}`)}
	seq, out, ok := sanitizeSSEEnvelope(good, nil)
	if !ok || seq != 8 || !strings.Contains(string(out), `"seq_8"`) || !strings.Contains(string(out), `"received_at":`) {
		t.Fatalf("expected valid SSE event with backfilled id and received_at, got ok=%v seq=%d out=%s", ok, seq, out)
	}
	if _, stored, ok := sanitizeStoredEnvelope(good, nil); !ok || strings.Contains(string(stored), `"received_at"`) {
		t.Fatalf("stored/inbox sanitize must omit received_at, got %s", stored)
	}
	zeroMeta := stubMsg{subject: "agents.w.evt.a.idle", seq: 9, zeroTS: true, data: []byte(`{"ws":"w","from":"a","kind":"event","state":"idle"}`)}
	_, zOut, zOK := sanitizeSSEEnvelope(zeroMeta, nil)
	var zEnv struct {
		TS         string `json:"ts"`
		ReceivedAt string `json:"received_at"`
	}
	if !zOK || json.Unmarshal(zOut, &zEnv) != nil {
		t.Fatalf("expected valid zero-meta SSE fallback, got ok=%v out=%s", zOK, zOut)
	}
	parsedZeroRecv, err := time.Parse("2006-01-02T15:04:05.000Z", zEnv.ReceivedAt)
	if err != nil || time.Since(parsedZeroRecv) > 5*time.Second || zEnv.TS != zEnv.ReceivedAt {
		t.Fatalf("expected RFC3339-ms server fallback on zero metadata, got %+v err=%v", zEnv, err)
	}
}

func TestHealthzReviewKV(t *testing.T) {
	t.Parallel()
	ts, _, _ := startTestBridgeEnv(t)
	body := expectJSON(t, http.MethodGet, ts.URL+"/healthz", "", http.StatusOK)
	var resp map[string]any
	if err := json.Unmarshal(body, &resp); err != nil || resp["review_kv"] != "ok" {
		t.Fatalf("expected review_kv=ok in healthz, got %s (err=%v)", body, err)
	}

	// Verify failing reviewKV status returns 503.
	natsURL := startLocalNATS(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	nc, js, stream, err := bus.ConnectAndEnsureStream(ctx, natsURL, "s14-healthz-test")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)
	srv := &Server{nc: nc, js: js, stream: stream, reviewKV: failingStatusKV{}, auth: NewDisabledAuth(), shutdownCtx: ctx}
	rec := httptest.NewRecorder()
	srv.handleHealthz(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on failing reviewKV, got %d (%s)", rec.Code, rec.Body.String())
	}
}
