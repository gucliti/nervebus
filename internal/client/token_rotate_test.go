package client

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
)

func rotationServer(t *testing.T, active *atomic.Value, calls *atomic.Int32) *httptest.Server {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "Bearer "+active.Load().(string) {
			http.Error(w, "bad tok", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"id":"evt_r1","subject":"s","seq":1}`))
	}))
	t.Cleanup(ts.Close)
	return ts
}

func rotatingClient(t *testing.T, ts *httptest.Server, path string) *Client {
	t.Helper()
	cli, err := NewWithTokenFile(ts.URL, path, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return cli
}

var rotateEnv = &bus.Envelope{ID: "evt_r1", WS: "w", From: "a", Kind: bus.KindEvent, State: bus.StateIdle}

// TestTokenFastRotation: there is no wall-clock cooldown, so a rotation that
// follows a 401 by a few milliseconds is picked up by the very next 401.
func TestTokenFastRotation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tok")
	_ = os.WriteFile(path, []byte("tok_a"), 0o600)
	var active atomic.Value
	active.Store("tok_a")
	var calls atomic.Int32
	cli := rotatingClient(t, rotationServer(t, &active, &calls), path)

	for _, next := range []string{"tok_b", "tok_c", "tok_d"} { // back-to-back rotations
		active.Store(next)
		_ = os.WriteFile(path, []byte(next), 0o600)
		if _, err := cli.PublishEvent(context.Background(), rotateEnv); err != nil {
			t.Fatalf("rotation to %s: %v", next, err)
		}
		if cli.Token() != next {
			t.Fatalf("token = %q, want %q", cli.Token(), next)
		}
	}
}

// TestTokenReadFailure: a failed or partial read keeps the cached token, reports a
// distinct transient error, and the next 401 recovers once the file is valid.
func TestTokenReadFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tok")
	_ = os.WriteFile(path, []byte("tok_a"), 0o600)
	var active atomic.Value
	active.Store("tok_b")
	var calls atomic.Int32
	cli := rotatingClient(t, rotationServer(t, &active, &calls), path)

	_ = os.WriteFile(path, nil, 0o600) // half-written: empty
	_, err := cli.PublishEvent(context.Background(), rotateEnv)
	var re *TokenReloadError
	if !errors.Is(err, ErrTokenReload) || !errors.As(err, &re) || errors.Is(err, ErrAuthFailed) {
		t.Fatalf("want a transient reload error, got %v", err)
	}
	if cli.Token() != "tok_a" {
		t.Fatalf("cached token lost: %q", cli.Token())
	}
	if calls.Load() != 1 {
		t.Fatalf("a failed read must not send a retry: calls=%d", calls.Load())
	}
	_ = os.WriteFile(path, []byte("tok_b"), 0o600)
	if _, err := cli.PublishEvent(context.Background(), rotateEnv); err != nil {
		t.Fatalf("recovery: %v", err)
	}
}

// TestStaticTokenNeverReloads: without a token file a 401 is final and nothing is read.
func TestStaticTokenNeverReloads(t *testing.T) {
	var active atomic.Value
	active.Store("other")
	var calls atomic.Int32
	cli := New(rotationServer(t, &active, &calls).URL, "tok_a", time.Second)
	if cli.HasTokenFile() {
		t.Fatal("static client claims a token file")
	}
	_, err := cli.PublishEvent(context.Background(), rotateEnv)
	if !errors.Is(err, ErrAuthFailed) || calls.Load() != 1 {
		t.Fatalf("err=%v calls=%d", err, calls.Load())
	}
}
