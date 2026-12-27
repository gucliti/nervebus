package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
)

func TestAgentFromBinding(t *testing.T) {
	t.Parallel()
	ts, _ := startBridgeTestServer(t, testBridgeOpts{})
	post := func(token, from string) (int, string) {
		resp := doJSONReq(t, http.MethodPost, ts.URL+"/api/events", token,
			`{"id":"evt_from_`+from+`_`+token[:4]+`","team":"frontend-squad","to_team":"platform-team","ws":"web_ui","from":"`+from+`","kind":"request","delivery":"queue","summary":"n"}`)
		defer resp.Body.Close()
		b := make([]byte, 512)
		n, _ := resp.Body.Read(b)
		return resp.StatusCode, string(b[:n])
	}
	// Agent token name is pi_fe (auth.example.json): another from (including an old-style name) is refused.
	for _, from := range []string{"pi_other", "frontend-agent", "human_ops"} {
		if code, body := post("tok-frontend-agent", from); code != http.StatusForbidden {
			t.Fatalf("from=%s: want 403, got %d %s", from, code, body)
		}
	}
	if code, body := post("tok-frontend-agent", "pi_fe"); code != http.StatusAccepted {
		t.Fatalf("same-name agent from: want 202, got %d %s", code, body)
	}
	// Operator keeps a free from (here the token name differs from the sender).
	if code, body := post("tok-board-operator", "human_alice"); code != http.StatusAccepted {
		t.Fatalf("operator free from: want 202, got %d %s", code, body)
	}
}

func TestAuthFileAgentName(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "auth.json")
	unnamed := `[{"token":"tok-x","team":"t1","allowed_workspaces":["w1"],"role":"agent"}]`
	if err := os.WriteFile(path, []byte(unnamed), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadAuthFile(path); err == nil || !strings.Contains(err.Error(), "requires name") {
		t.Fatalf("unnamed agent must fail to load, got %v", err)
	}
	// A human* agent name would impersonate a human operator.
	humanNamed := `[{"token":"tok-h","name":"human_ops","team":"t1","allowed_workspaces":["w1"],"role":"agent"}]`
	if err := os.WriteFile(path, []byte(humanNamed), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadAuthFile(path); err == nil || !strings.Contains(err.Error(), "reserved for humans") {
		t.Fatalf("human* agent name must fail to load, got %v", err)
	}
	// Defense in depth for a principal built outside parseAuthFile.
	auth := newAuthStore(map[string]Principal{})
	if err := auth.AuthorizePublish(&Principal{Name: "human_ops", Team: "t1", Role: RoleAgent, AllowedWorkspaces: []string{"w1"}}, &bus.Envelope{Team: "t1", WS: "w1", From: "human_ops", Kind: bus.KindRequest, Delivery: bus.DeliveryQueue, ToTeam: "t1"}); err == nil {
		t.Fatal("agent with human* name must be refused on publish")
	}
	// An agent with no allowed workspaces cannot load either.
	emptyWS := `[{"token":"tok-e","name":"pi_e","team":"t1","allowed_workspaces":[],"role":"agent"}]`
	if err := os.WriteFile(path, []byte(emptyWS), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadAuthFile(path); err == nil || !strings.Contains(err.Error(), "allowed_workspaces") {
		t.Fatalf("empty agent workspace scope must fail to load, got %v", err)
	}
	// And an empty scope resolves to a deny-all set, never nil (unrestricted).
	store := newAuthStore(map[string]Principal{})
	if set := store.StreamWSFilterSet(&Principal{Name: "pi_e", Team: "t1", Role: RoleAgent}); set == nil || len(set) != 0 {
		t.Fatalf("empty agent scope must deny all, got %v", set)
	}
}

func TestAgentWorkspaceScopesStream(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	nc, js, stream, err := bus.ConnectAndEnsureStream(ctx, testutil.StartNATS(t), "bridge-idscope")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	auth := newAuthStore(map[string]Principal{
		"tok_op": {Token: "tok_op", Name: "ops", Role: RoleOperator, AllowedWorkspaces: []string{"*"}},
		"tok_a":  {Token: "tok_a", Name: "pi_a", Team: "team-a", AllowedWorkspaces: []string{"wa"}, Role: RoleAgent},
	})
	srv := &Server{nc: nc, js: js, stream: stream, auth: auth, shutdownCtx: ctx, metrics: newBridgeMetrics(), }
	ts := httptest.NewServer(srv.newHandler([]string{"*"}))
	t.Cleanup(ts.Close)

	pub := func(body string) {
		expectStatus(t, http.MethodPost, ts.URL+"/api/events", "tok_op", body, http.StatusAccepted)
	}
	pub(`{"id":"evt_ws_ok","team":"team-a","ws":"wa","from":"pi_a","kind":"event","state":"idle","summary":"in"}`)
	pub(`{"id":"evt_ws_other","team":"team-a","ws":"wa2","from":"pi_other","kind":"event","state":"idle","summary":"out"}`)
	pub(`{"id":"evt_ws_draft","team":"team-a","to_team":"team-b","ws":"wa2","from":"pi_a","kind":"artifact","artifact_type":"spec","state":"pending_review","summary":"draft","delivery":"queue"}`)
	pub(`{"id":"evt_ws_inbox","team":"team-b","to_team":"team-a","to_ws":"other_ws","to":"pi_other","ws":"other_ws","from":"pi_b","kind":"request","summary":"to other workspace","delivery":"direct"}`)

	out := testutil.ReadSSEPath(t, ts.URL, "/api/stream?since_seq=0", "tok_a", 400*time.Millisecond)
	if !strings.Contains(out, `"id":"evt_ws_ok"`) {
		t.Fatalf("allowed workspace event missing:\n%s", out)
	}
	for _, hidden := range []string{"evt_ws_other", "evt_ws_draft", "evt_ws_inbox"} {
		if strings.Contains(out, `"id":"`+hidden+`"`) {
			t.Fatalf("%s must be hidden from the workspace-scoped agent:\n%s", hidden, out)
		}
	}
}
