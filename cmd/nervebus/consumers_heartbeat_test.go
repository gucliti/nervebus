package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/client"
	"github.com/gucliti/nervebus/internal/testutil"
)

func writeTestAuthFile(t *testing.T) string {
	t.Helper()
	entries := []map[string]any{
		{"token": "tok-op-full", "name": "ops_full", "team": "frontend-squad", "allowed_workspaces": []string{"*"}, "role": "operator"},
		{"token": "tok-op-scoped", "name": "ops_scoped", "team": "platform-team", "allowed_teams": []string{"platform-team"}, "allowed_workspaces": []string{"core_api"}, "role": "operator"},
		{"token": "tok-platform-agent", "name": "platform_agent", "team": "platform-team", "allowed_workspaces": []string{"core_api"}, "role": "agent"},
	}
	raw, err := json.Marshal(entries)
	if err != nil {
		t.Fatalf("marshal auth file: %v", err)
	}
	path := filepath.Join(t.TempDir(), "auth.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatalf("write auth file: %v", err)
	}
	return path
}

func TestHeartbeatCLI(t *testing.T) {
	t.Parallel()
	natsURL := testutil.StartNATS(t)
	authFile := writeTestAuthFile(t)
	addr, _ := startBridgeProcess(t, natsURL, "-auth-file", authFile)
	baseURL := "http://" + addr
	ctx := context.Background()

	// heartbeat: valid state publishes event_type=heartbeat and shows on /api/presence.
	hbOut := captureStdout(t, func() error {
		return cmdHeartbeat(ctx, []string{"-url", baseURL, "-token", "tok-platform-agent", "working", "alive check"})
	})
	var pub client.PublishResponse
	if err := json.Unmarshal([]byte(hbOut), &pub); err != nil || pub.ID == "" {
		t.Fatalf("unexpected heartbeat publish output err=%v out=%s", err, hbOut)
	}
	requirePresence(t, baseURL, func(a api.PresenceEntry) bool {
		return a.State == "working" && a.Summary == "alive check" && a.WS == "core_api"
	})

	// heartbeat default state is idle.
	hbOut = captureStdout(t, func() error {
		return cmdHeartbeat(ctx, []string{"-url", baseURL, "-token", "tok-platform-agent"})
	})
	if err := json.Unmarshal([]byte(hbOut), &pub); err != nil || pub.ID == "" {
		t.Fatalf("unexpected default heartbeat output err=%v out=%s", err, hbOut)
	}
	requirePresence(t, baseURL, func(a api.PresenceEntry) bool { return a.State == "idle" })

	// heartbeat rejects invalid / non-heartbeat states before any HTTP call.
	for _, bad := range []string{"blocked", "offline", "bogus"} {
		err := cmdHeartbeat(ctx, []string{"-url", baseURL, "-token", "tok-platform-agent", bad})
		if err == nil || !strings.Contains(err.Error(), "invalid heartbeat state") {
			t.Fatalf("expected invalid heartbeat state error for %q, got %v", bad, err)
		}
	}
}

// requirePresence fails unless platform_agent has a presence entry matching ok.
func requirePresence(t *testing.T, baseURL string, ok func(api.PresenceEntry) bool) {
	t.Helper()
	presence := presenceSnapshot(t, baseURL, "tok-platform-agent")
	for _, a := range presence.Agents {
		if a.Agent == "platform_agent" && ok(a) {
			return
		}
	}
	t.Fatalf("expected matching platform_agent heartbeat in presence, got %+v", presence.Agents)
}

func presenceSnapshot(t *testing.T, baseURL, token string) api.PresenceResponse {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/api/presence", http.NoBody)
	if err != nil {
		t.Fatalf("new presence request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("presence request: %v", err)
	}
	raw, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if readErr != nil {
		t.Fatalf("read presence body: %v", readErr)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("presence status %d: %s", resp.StatusCode, raw)
	}
	var snap api.PresenceResponse
	if err := json.Unmarshal(raw, &snap); err != nil {
		t.Fatalf("decode presence: %v", err)
	}
	return snap
}
