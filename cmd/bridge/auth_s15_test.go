package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gucliti/nervebus/internal/bus"
)

func TestAuthDuplicateAndReload(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "auth.json")

	// Duplicate token must be rejected loudly at load time.
	dupJSON := `[
		{"token":"tok-dup","name":"a","team":"t1","allowed_workspaces":["w1"],"role":"agent"},
		{"token":"tok-dup","name":"b","team":"t2","allowed_workspaces":["w2"],"role":"agent"}
	]`
	if err := os.WriteFile(path, []byte(dupJSON), 0o600); err != nil {
		t.Fatalf("write dup auth: %v", err)
	}
	if _, err := LoadAuthFile(path); err == nil || !strings.Contains(err.Error(), "duplicate token") {
		t.Fatalf("expected duplicate token error, got: %v", err)
	}

	// Valid initial load.
	v1 := `[{"token":"tok-1","name":"a","team":"t1","allowed_workspaces":["w1"],"role":"agent"}]`
	if err := os.WriteFile(path, []byte(v1), 0o600); err != nil {
		t.Fatalf("write v1: %v", err)
	}
	store, err := LoadAuthFile(path)
	if err != nil {
		t.Fatalf("LoadAuthFile v1: %v", err)
	}
	reqWith := func(tok string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/api/whoami", nil)
		r.Header.Set("Authorization", "Bearer "+tok)
		return r
	}
	if _, ok := store.Authenticate(reqWith("tok-1")); !ok {
		t.Fatal("expected tok-1 valid before reload")
	}

	// Invalid reload keeps last-known-good snapshot active.
	if err := os.WriteFile(path, []byte("{bad-json"), 0o600); err == nil {
		if _, _, rerr := store.Reload(authSource{file: path}); rerr == nil {
			t.Fatal("expected reload error on invalid JSON")
		}
	}
	if _, ok := store.Authenticate(reqWith("tok-1")); !ok {
		t.Fatal("expected tok-1 to remain valid after failed reload")
	}

	// Valid dual-token reload enables tok-2 while keeping tok-1, then swaps cleanly.
	v2 := `[
		{"token":"tok-1","name":"a","team":"t1","allowed_workspaces":["w1"],"role":"agent"},
		{"token":"tok-2","name":"b","team":"t1","allowed_workspaces":["w1"],"role":"agent"}
	]`
	if err := os.WriteFile(path, []byte(v2), 0o600); err != nil {
		t.Fatalf("write v2: %v", err)
	}
	if _, _, err := store.Reload(authSource{file: path}); err != nil {
		t.Fatalf("reload v2: %v", err)
	}
	if _, ok := store.Authenticate(reqWith("tok-2")); !ok {
		t.Fatal("expected tok-2 valid after reload")
	}
}

func TestVersionFields(t *testing.T) {
	t.Parallel()
	ts, _, _ := startTestBridgeEnv(t)
	h := callWhoAmI(t, ts.Config.Handler, "tok-frontend-agent")
	if h["protocol_version"] != float64(bus.ProtocolVersion) || h["bridge_version"] == "" {
		t.Fatalf("unexpected whoami version fields: %+v", h)
	}
	var health map[string]any
	body := expectJSON(t, http.MethodGet, ts.URL+"/healthz", "", http.StatusOK)
	if err := json.Unmarshal(body, &health); err != nil {
		t.Fatalf("unmarshal healthz: %v", err)
	}
	if health["protocol_version"] != float64(bus.ProtocolVersion) || health["bridge_version"] == "" {
		t.Fatalf("unexpected healthz version fields: %+v", health)
	}
}

func TestAuthFileRejectsEmpty(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "auth.json")
	for _, body := range []string{"[]", "null"} {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadAuthFile(path); err == nil || !strings.Contains(err.Error(), "no tokens") {
			t.Fatalf("%s: expected startup rejection, got %v", body, err)
		}
	}
	good := `[{"token":"tok-keep","name":"a","team":"t1","allowed_workspaces":["w1"],"role":"agent"}]`
	if err := os.WriteFile(path, []byte(good), 0o600); err != nil {
		t.Fatal(err)
	}
	store, err := LoadAuthFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{"[]", "null"} {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, _, err := store.Reload(authSource{file: path}); err == nil {
			t.Fatalf("%s: reload must fail", body)
		}
	}
	r := httptest.NewRequest(http.MethodGet, "/api/whoami", nil)
	r.Header.Set("Authorization", "Bearer tok-keep")
	if _, ok := store.Authenticate(r); !ok {
		t.Fatal("previous tokens must survive rejected reload")
	}
}

func TestExtractTokenScheme(t *testing.T) {
	t.Parallel()
	cases := []struct{ hdr, want string }{
		{"Bearer Tok-AbC", "Tok-AbC"},
		{"bearer Tok-AbC", "Tok-AbC"},
		{"BEARER Tok-AbC", "Tok-AbC"},
		{"Bearer ", ""},
		{"Bearer", ""},
		{"Basic abc", ""},
		{"", ""},
	}
	for _, c := range cases {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		if c.hdr != "" {
			r.Header.Set("Authorization", c.hdr)
		}
		if got := extractToken(r); got != c.want {
			t.Fatalf("%q: got %q want %q", c.hdr, got, c.want)
		}
	}
}
