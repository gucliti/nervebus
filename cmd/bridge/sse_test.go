package main

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/testutil"
	"github.com/nats-io/nats.go/jetstream"
)

func TestDetectStreamGap(t *testing.T) {
	t.Parallel()
	empty := jetstream.StreamState{Msgs: 0, FirstSeq: 0, LastSeq: 0}
	if g := detectStreamGap(empty, true, 5); g != nil {
		t.Fatalf("empty stream must not report gap, got %+v", g)
	}

	st := jetstream.StreamState{Msgs: 3, FirstSeq: 5, LastSeq: 7}
	if g := detectStreamGap(st, false, 0); g != nil {
		t.Fatalf("last_n mode must not report gap, got %+v", g)
	}
	if g := detectStreamGap(st, true, 4); g != nil {
		t.Fatalf("sinceSeq == FirstSeq-1 should be contiguous, got %+v", g)
	}
	if g := detectStreamGap(st, true, 6); g != nil {
		t.Fatalf("normal in-window sinceSeq should not gap, got %+v", g)
	}
	if g := detectStreamGap(st, true, 2); g == nil || g.Reason != "evicted" || g.FirstSeq != 5 || g.LastSeq != 7 {
		t.Fatalf("expected evicted gap for sinceSeq=2, got %+v", g)
	}
	if g := detectStreamGap(st, true, 9); g == nil || g.Reason != "reset" || g.RequestedSince != 9 {
		t.Fatalf("expected reset gap for sinceSeq=9, got %+v", g)
	}
}

func TestStreamResetFrame(t *testing.T) {
	t.Parallel()
	ts, stream, _ := startTestBridgeEnv(t)
	ctx := context.Background()
	const opTok = "tok-board-operator"

	for _, id := range []string{"evt_g1", "evt_g2", "evt_g3"} {
		expectStatus(t, http.MethodPost, ts.URL+"/api/events", opTok, `{"id":"`+id+`","team":"t1","ws":"w1","from":"a1","kind":"event","state":"idle"}`, http.StatusAccepted)
	}
	if err := stream.Purge(ctx, jetstream.WithPurgeKeep(2)); err != nil {
		t.Fatalf("purge keep 2: %v", err)
	}

	evicted := testutil.ReadSSEPath(t, ts.URL, "/api/stream?since_seq=0", opTok, 300*time.Millisecond)
	if !strings.Contains(evicted, "event: reset") || !strings.Contains(evicted, `"reason":"evicted"`) {
		t.Fatalf("expected evicted reset frame, got:\n%s", evicted)
	}
	resetBlock := strings.Split(strings.Split(evicted, "event: reset\n")[1], "\n\n")[0]
	if strings.Contains(resetBlock, "id:") || strings.Contains(resetBlock, `"id":`) {
		t.Fatalf("reset frame must not carry SSE id: line or JSON id field, got:\n%s", resetBlock)
	}
	if !strings.Contains(evicted, `"id":"evt_g2"`) || !strings.Contains(evicted, `"id":"evt_g3"`) {
		t.Fatalf("expected remaining messages after reset frame, got:\n%s", evicted)
	}

	reset := testutil.ReadSSEPath(t, ts.URL, "/api/stream?since_seq=99", opTok, 300*time.Millisecond)
	if !strings.Contains(reset, "event: reset") || !strings.Contains(reset, `"reason":"reset"`) {
		t.Fatalf("expected reset frame for future since_seq, got:\n%s", reset)
	}

	// Team-scoped viewer still receives event: reset without cross-team payloads.
	scoped := testutil.ReadSSEPath(t, ts.URL, "/api/stream?since_seq=0", "tok-frontend-agent", 300*time.Millisecond)
	if !strings.Contains(scoped, "event: reset") || strings.Contains(scoped, `"id":"evt_g2"`) {
		t.Fatalf("expected team-scoped reset without t1 payloads, got:\n%s", scoped)
	}

	normal := testutil.ReadSSEPath(t, ts.URL, "/api/stream?since_seq=2", opTok, 300*time.Millisecond)
	if strings.Contains(normal, "event: reset") {
		t.Fatalf("did not expect reset frame for contiguous since_seq, got:\n%s", normal)
	}
	if !strings.Contains(normal, `"id":"evt_g3"`) {
		t.Fatalf("expected evt_g3 for normal resume, got:\n%s", normal)
	}
}
