package main

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/gucliti/nervebus/internal/api"
)

// TestInboxCaseGuard: team inbox subjects are case-sensitive
// (agents.inbox.<team>.>). Creating a consumer for a case-variant of an existing
// team must NOT silently produce a dead consumer — the response carries a
// non-breaking warning naming the existing case. No lowercasing/normalization.
func TestInboxCaseGuard(t *testing.T) {
	t.Parallel()
	ts, _ := startBridgeTestServer(t, testBridgeOpts{})
	const opTok = "tok-board-operator"

	// 1. Operator creates the canonical "Frontend" team consumer.
	body1 := expectJSON(t, http.MethodGet, ts.URL+"/api/inbox?team=Frontend&consumer=default&max=1&wait=50ms", opTok, http.StatusOK)
	var res1 api.InboxResponse
	if err := json.Unmarshal(body1, &res1); err != nil {
		t.Fatalf("unmarshal first inbox: %v", err)
	}
	if res1.Consumer != "inb_8_Frontend_default" {
		t.Fatalf("expected consumer inb_8_Frontend_default, got %q", res1.Consumer)
	}
	if res1.Warning != "" {
		t.Fatalf("first (canonical) creation must not warn, got %q", res1.Warning)
	}

	// 2. A case-variant "frontend" request must warn (non-breaking, still 200).
	body2 := expectJSON(t, http.MethodGet, ts.URL+"/api/inbox?team=frontend&consumer=default&max=1&wait=50ms", opTok, http.StatusOK)
	var res2 api.InboxResponse
	if err := json.Unmarshal(body2, &res2); err != nil {
		t.Fatalf("unmarshal variant inbox: %v", err)
	}
	if res2.Consumer != "inb_8_frontend_default" {
		t.Fatalf("expected variant consumer inb_8_frontend_default (no normalization), got %q", res2.Consumer)
	}
	if !strings.Contains(res2.Warning, "case") || !strings.Contains(res2.Warning, "Frontend") {
		t.Fatalf("expected case-mismatch warning naming Frontend, got %q", res2.Warning)
	}
	// The warning must not leak another team's durable consumer name.
	if strings.Contains(res2.Warning, "inb_") || strings.Contains(res2.Warning, "default") {
		t.Fatalf("warning must not leak a durable consumer name, got %q", res2.Warning)
	}

	// 3. Re-pulling the canonical team must NOT warn (existing consumer fast path).
	body3 := expectJSON(t, http.MethodGet, ts.URL+"/api/inbox?team=Frontend&consumer=default&max=1&wait=50ms", opTok, http.StatusOK)
	var res3 api.InboxResponse
	if err := json.Unmarshal(body3, &res3); err != nil {
		t.Fatalf("unmarshal re-pull: %v", err)
	}
	if res3.Warning != "" {
		t.Fatalf("re-pull of existing consumer must not warn, got %q", res3.Warning)
	}
}

// TestInboxCaseGuardAgent: the guard also applies to agent
// tokens. An agent's own team is canonical; a case-variant of it warns.
func TestInboxCaseGuardAgent(t *testing.T) {
	t.Parallel()
	ts, _ := startBridgeTestServer(t, testBridgeOpts{})

	// Canonical: platform-team agent pulls its own team inbox (no warning).
	body1 := expectJSON(t, http.MethodGet, ts.URL+"/api/inbox?team=platform-team&consumer=guard1&max=1&wait=50ms", "tok-platform-agent", http.StatusOK)
	var res1 api.InboxResponse
	if err := json.Unmarshal(body1, &res1); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if res1.Warning != "" {
		t.Fatalf("canonical agent inbox must not warn, got %q", res1.Warning)
	}

	// Case-variant: operator creates "Platform-Team" consumer; then the platform
	// agent's canonical "platform-team" consumer (already exists) is unaffected,
	// but a fresh case-variant consumer must warn against it.
	expectJSON(t, http.MethodGet, ts.URL+"/api/inbox?team=Platform-Team&consumer=guard2&max=1&wait=50ms", "tok-board-operator", http.StatusOK)
	body2 := expectJSON(t, http.MethodGet, ts.URL+"/api/inbox?team=platform-team&consumer=guard3&max=1&wait=50ms", "tok-platform-agent", http.StatusOK)
	var res2 api.InboxResponse
	if err := json.Unmarshal(body2, &res2); err != nil {
		t.Fatalf("unmarshal variant: %v", err)
	}
	if !strings.Contains(res2.Warning, "case") {
		t.Fatalf("expected case-mismatch warning for platform-team vs Platform-Team, got %q", res2.Warning)
	}
}
