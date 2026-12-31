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
