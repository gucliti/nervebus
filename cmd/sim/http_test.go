package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
)

type fakeBridge struct {
	mu         sync.Mutex
	received   []bus.Envelope
	authHdrs   []string
	seq        atomic.Uint64
	who        api.WhoAmIResponse
	rejectAuth bool
}

func (f *fakeBridge) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.URL.Path == "/healthz" && r.Method == http.MethodGet {
		_ = json.NewEncoder(w).Encode(api.HealthResponse{OK: true})
		return
	}
	if r.URL.Path == "/api/whoami" && r.Method == http.MethodGet {
		if f.rejectAuth {
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(api.ErrorResponse{Error: "unauthorized"})
			return
		}
		_ = json.NewEncoder(w).Encode(f.who)
		return
	}
	if r.URL.Path != "/api/events" || r.Method != http.MethodPost {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	var env bus.Envelope
	if err := json.NewDecoder(r.Body).Decode(&env); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	subj, err := env.Subject()
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	f.received = append(f.received, env)
	f.authHdrs = append(f.authHdrs, r.Header.Get("Authorization"))
	f.mu.Unlock()

	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(api.PublishResponse{ID: env.ID, Subject: subj, Seq: f.seq.Add(1)})
}

func TestRunCycleHTTP(t *testing.T) {
	fb := &fakeBridge{who: api.WhoAmIResponse{AuthEnabled: true, Role: "operator"}}
	ts := httptest.NewServer(fb)
	defer ts.Close()

	c := client.New(ts.URL, "tok-sim-test", 5*time.Second)
	if err := verifyBridge(context.Background(), c, ts.URL); err != nil {
		t.Fatalf("verifyBridge failed: %v", err)
	}
	published, err := runCycle(context.Background(), c, 1, 0)
	if err != nil {
		t.Fatalf("runCycle failed: %v", err)
	}

	fb.mu.Lock()
	defer fb.mu.Unlock()
	if want := len(buildCycleSteps(1, time.Now())); published != want || len(fb.received) != want {
		t.Fatalf("expected %d events, got published=%d received=%d", want, published, len(fb.received))
	}
	var sawReview bool
	for i, env := range fb.received {
		if fb.authHdrs[i] != "Bearer tok-sim-test" || env.ID == "" || env.TS == "" {
			t.Fatalf("step %d invalid auth=%q id=%q ts=%q", i, fb.authHdrs[i], env.ID, env.TS)
		}
		if env.Kind == bus.KindArtifact && env.State == bus.StatePendingReview {
			sawReview = true
		}
	}
	if !sawReview {
		t.Fatal("expected pending_review artifact in HTTP cycle")
	}
}

func TestVerifyBridgeAuthRole(t *testing.T) {
	fb := &fakeBridge{}
	ts := httptest.NewServer(fb)
	defer ts.Close()
	c := client.New(ts.URL, "tok", 2*time.Second)

	fb.rejectAuth = true
	if err := verifyBridge(context.Background(), c, ts.URL); !errors.Is(err, client.ErrAuthFailed) {
		t.Fatalf("expected ErrAuthFailed on 401 whoami, got %v", err)
	}

	fb.rejectAuth = false
	fb.who = api.WhoAmIResponse{AuthEnabled: true, Role: "agent", Team: "frontend-squad"}
	if err := verifyBridge(context.Background(), c, ts.URL); err == nil {
		t.Fatal("expected non-operator role rejected in auth mode")
	}

	fb.who = api.WhoAmIResponse{AuthEnabled: false, Role: "operator"}
	if err := verifyBridge(context.Background(), c, ts.URL); err != nil {
		t.Fatalf("expected --no-auth mode to succeed, got %v", err)
	}
}

func TestRunCycleAuthFail(t *testing.T) {
	var status atomic.Int32
	status.Store(http.StatusUnauthorized)
	var calls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Error(w, `{"error":"auth or outage"}`, int(status.Load()))
	}))
	defer ts.Close()

	c := client.New(ts.URL, "", 2*time.Second)
	if _, err := runCycle(context.Background(), c, 1, 0); !errors.Is(err, client.ErrAuthFailed) {
		t.Fatalf("expected fail-fast ErrAuthFailed, got %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected immediate stop on 401, got %d calls", calls.Load())
	}

	ctx, cancel := context.WithCancel(context.Background())
	status.Store(http.StatusServiceUnavailable)
	cancel()
	if _, err := runCycle(ctx, c, 1, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestSimTokenFlags(t *testing.T) {
	t.Setenv("MSGBUS_TOKEN", "tok-from-env")
	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte("tok-file-secret\n"), 0o600); err != nil {
		t.Fatalf("write token file: %v", err)
	}
	c, err := client.NewFromTokenFlags("http://127.0.0.1:8081", flag.NewFlagSet("sim", flag.ContinueOnError), "", tokFile, time.Second)
	if err != nil || c.Token() != "tok-file-secret" {
		t.Fatalf("NewFromTokenFlags got tok=%q err=%v", c.Token(), err)
	}
}

func TestSimOnceFailure(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"error":"temporary outage"}`, http.StatusServiceUnavailable)
	}))
	defer ts.Close()

	c := client.New(ts.URL, "", 2*time.Second)
	if err := runSimLoop(context.Background(), c, 0, true); err == nil {
		t.Fatal("expected runSimLoop -once to fail when 0 events published")
	}
}
