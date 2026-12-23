package client

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestLargeResponseAndOverflow verifies worst-case max-batch HTML-escaped inbox responses (>19.2 MiB) succeed and >32 MiB fail explicitly.
func TestLargeResponseAndOverflow(t *testing.T) {
	// 50 items * ~400 KiB escaped JSON (~20 MiB) exceeds the old 16 MiB cap.
	escapedItem, _ := json.Marshal(strings.Repeat("<", 65000))
	rawEnv := json.RawMessage(`{"id":"evt_big","ws":"ws_a","from":"pi_b","kind":"request","summary":` + string(escapedItem) + `}`)
	items := make([]InboxItem, 50)
	for i := range items {
		items[i] = InboxItem{Seq: uint64(i + 1), Subject: "agents.inbox.team-a.request", AckToken: "tok_big", Envelope: rawEnv}
	}
	largeBody, _ := json.Marshal(InboxResponse{Consumer: "inb_6_team-a_big", MaxDeliver: 5, Messages: items})

	mode := "large"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if mode == "overflow" {
			_, _ = w.Write([]byte(`{"ok":true,"pad":"`))
			chunk := strings.Repeat("x", 1<<20)
			for i := 0; i < 33; i++ {
				_, _ = w.Write([]byte(chunk))
			}
			_, _ = w.Write([]byte(`"}`))
			return
		}
		_, _ = w.Write(largeBody)
	}))
	defer srv.Close()

	cli := New(srv.URL, "tok", 15*time.Second)
	var raw json.RawMessage
	res, err := cli.PullInbox(WithRawSink(context.Background(), &raw), InboxQuery{Team: "team-a", Consumer: "big"})
	if err != nil {
		t.Fatalf("expected >19.2 MiB escaped inbox response to succeed: %v", err)
	}
	if len(res.Messages) != 50 || len(raw) <= 18<<20 {
		t.Fatalf("unexpected decoded/raw size: msgs=%d raw=%d", len(res.Messages), len(raw))
	}

	mode = "overflow"
	if _, err := cli.Health(context.Background()); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("expected explicit size-limit error, got %v", err)
	}
}
