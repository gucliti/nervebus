package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// A bridge error body {"error":"..."} reaches the user as plain text: the \u003e escape Go
// puts in JSON strings is decoded.
func TestSendBridgeErrorText(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/whoami" {
			_, _ = w.Write([]byte(`{"role":"agent","name":"me","team":"t","allowed_workspaces":["w"],"default_ws":"w"}`))
			return
		}
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"hop limit exceeded for evt_x (hop 4 \u003e= max_hops 4)"}`))
	}))
	defer srv.Close()
	clearReplyEnv(t)
	err := cmdSendFrom(context.Background(), []string{"-url", srv.URL, "-token-file", "", "-delivery", "queue", "-to-team", "b", "-hop", "4", "-max-hops", "4", "hi"}, strings.NewReader(""))
	if err == nil || !strings.Contains(err.Error(), "(hop 4 >= max_hops 4)") || strings.Contains(err.Error(), `\u003e`) || strings.Contains(err.Error(), `{"error"`) {
		t.Fatalf("error text must be readable: %v", err)
	}
	if !isPermanent4xx(err) {
		t.Fatalf("a 400 must still count as permanent: %v", err)
	}
}

func TestCLIQueryRejectsExtraPositionalArgs(t *testing.T) {
	for name, fn := range map[string]func(context.Context, []string) error{
		"health":   cmdHealth,
		"whoami":   cmdWhoAmI,
		"presence": cmdPresence,
	} {
		err := fn(context.Background(), []string{"extra-arg"})
		if err == nil || !strings.Contains(err.Error(), "unexpected positional arguments") {
			t.Errorf("%s with extra positional arg: got %v, want unexpected positional arguments", name, err)
		}
	}
}

func TestCLIAdminRejectsExtraPositionalArgs(t *testing.T) {
	cases := [][]string{
		{"entries", "list", "extra"},
		{"enroll", "list", "extra"},
		{"entries", "add", "-role", "agent", "-name", "x", "-team", "t", "-ws", "w", "extra"},
		{"enroll", "create", "-role", "agent", "-name", "x", "-team", "t", "-ws", "w", "extra"},
		{"entries", "rm", "-id", "abc", "extra"},
		{"enroll", "rm", "-id", "abc", "extra"},
	}
	for _, args := range cases {
		err := cmdAdmin(context.Background(), args)
		if err == nil || !strings.Contains(err.Error(), "unexpected positional arguments") {
			t.Errorf("admin %v: got %v, want unexpected positional arguments", args, err)
		}
	}
}
