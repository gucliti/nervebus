package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/client"
	"github.com/gucliti/nervebus/internal/testutil"
)

func TestDeliveryUsage(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{{}, {"a", "b"}} {
		if err := cmdDelivery(context.Background(), args); err == nil || !strings.Contains(err.Error(), "usage") {
			t.Errorf("%v: %v", args, err)
		}
	}
}

// TestDeliveryReadOnlyGet: the command makes exactly one GET with the Bearer header and the id
// in the path, and prints the bridge's JSON untouched.
func TestDeliveryReadOnlyGet(t *testing.T) {
	var methods, paths, auths []string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		methods, paths, auths = append(methods, r.Method), append(paths, r.URL.Path), append(auths, r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"evt_1","status":"owned"}`))
	}))
	defer ts.Close()
	out := captureStdout(t, func() error {
		return cmdDelivery(context.Background(), []string{"-url", ts.URL, "-token", "tok_x", "evt_1"})
	})
	if len(methods) != 1 || methods[0] != http.MethodGet || paths[0] != "/api/delivery/evt_1" || auths[0] != "Bearer tok_x" {
		t.Fatalf("requests %v %v %v", methods, paths, auths)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(out), &got); err != nil || got["status"] != "owned" {
		t.Fatalf("output %q: %v", out, err)
	}
}

// TestDeliveryAgainstBridge: a real bridge reports a queue message that no agent holds yet.
func TestDeliveryAgainstBridge(t *testing.T) {
	natsURL := testutil.StartNATS(t)
	addr, _ := startBridgeProcess(t, natsURL, "-auth-file", writeTestAuthFile(t))
	base := "http://" + addr
	publishWatchFixture(t, base)
	cli := client.New(base, "tok-op-full", 5*time.Second)
	testutil.WaitUntil(t, 10*time.Second, "receipt indexed", func() bool {
		_, err := cli.Delivery(context.Background(), "evt_w_req")
		return err == nil
	})
	out := captureStdout(t, func() error {
		return cmdDelivery(context.Background(), []string{"-url", base, "-token", "tok-op-full", "evt_w_req"})
	})
	if !strings.Contains(out, `"status": "unowned"`) && !strings.Contains(out, `"status":"unowned"`) {
		t.Fatalf("receipt: %s", out)
	}
	if err := cmdDelivery(context.Background(), []string{"-url", base, "-token", "tok-op-full", "evt_missing"}); err == nil {
		t.Fatal("an unknown id must fail")
	}
}
