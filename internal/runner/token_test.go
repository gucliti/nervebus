package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
)

func TestRunnerTokenFile(t *testing.T) {
	dir := t.TempDir()
	tokPath := filepath.Join(dir, "tok")
	_ = os.WriteFile(tokPath, []byte("tok_old"), 0o600)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok_new" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{"role": "agent", "name": "a1", "team": "t1"})
	}))
	defer ts.Close()

	cfg := Config{
		BridgeURL:   ts.URL,
		Team:        "t1",
		WS:          "w1",
		Agent:       "a1",
		TokenFile:   tokPath,
		HTTPTimeout: 30 * time.Second,
		Command:     []string{"true"},
	}
	r, err := New(cfg, nil, &bytes.Buffer{})
	if err != nil {
		t.Fatalf("runner.New: %v", err)
	}

	// Rotate file and trigger a 401 -> client reloads tok_new automatically.
	_ = os.WriteFile(tokPath, []byte("tok_new"), 0o600)
	if _, err := r.client.WhoAmI(context.Background()); err != nil {
		t.Fatalf("expected WhoAmI to recover after token rotation, got %v", err)
	}

	// childEnv strips inherited MSGBUS_TOKEN= and injects rotated tok_new once (no duplicates).
	t.Setenv("MSGBUS_TOKEN", "stale_inherited_tok")
	env := r.childEnv(&bus.Envelope{ID: "evt_1", WS: "w1", From: "a1", Kind: bus.KindRequest, Delivery: bus.DeliveryQueue, ToTeam: "t", Team: "t"}, "")
	var tokenEntries []string
	for _, kv := range env {
		if strings.HasPrefix(kv, "MSGBUS_TOKEN=") {
			tokenEntries = append(tokenEntries, kv)
		}
	}
	if len(tokenEntries) != 1 || tokenEntries[0] != "MSGBUS_TOKEN=tok_new" {
		t.Fatalf("expected single rotated MSGBUS_TOKEN=tok_new, got %v", tokenEntries)
	}

	// NoPassToken strips inherited MSGBUS_TOKEN= completely.
	r.cfg.NoPassToken = true
	envNoTok := r.childEnv(&bus.Envelope{ID: "evt_1", WS: "w1", From: "a1", Kind: bus.KindRequest, Delivery: bus.DeliveryQueue, ToTeam: "t", Team: "t"}, "")
	for _, kv := range envNoTok {
		if strings.HasPrefix(kv, "MSGBUS_TOKEN=") {
			t.Fatalf("NoPassToken leaked %s", kv)
		}
	}
}
