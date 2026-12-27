package main

import (
	"bufio"
	"context"
	"fmt"
	"github.com/gucliti/nervebus/internal/bus"
	"net"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/testutil"
)

// rawSSE opens /api/stream over a raw TCP connection and returns the body reader.
func rawSSE(t *testing.T, addr, token string) *bufio.Reader {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	_, _ = fmt.Fprintf(conn, "GET /api/stream?last_n=1 HTTP/1.1\r\nHost: bus\r\nAuthorization: Bearer %s\r\n\r\n", token)
	r := bufio.NewReader(conn)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatalf("read header: %v", err)
		}
		if line == "\r\n" {
			return r
		}
	}
}

func waitSSETracked(t *testing.T, srv *Server, want int) {
	t.Helper()
	testutil.WaitUntil(t, 3*time.Second, "SSE sessions tracked", func() bool {
		n := 0
		srv.authSessions.Range(func(_, _ any) bool { n++; return true })
		return n >= want
	})
}

// TestSSEKickTerminator: an auth kick ends /api/stream through the handler, so the
// chunked body finishes with 0 CRLF CRLF and the client sees a clean EOF (not a reset), on the
// file-reload path and the KV path.
func TestSSEKickTerminator(t *testing.T) {
	t.Parallel()
	t.Run("file reload", func(t *testing.T) {
		t.Parallel()
		tokens, agents := makeHubTokens([]string{"team-a"}, 1)
		tokens["tok-b"] = Principal{Token: "tok-b", Name: "op_b", Role: RoleOperator, Team: "team-a", AllowedWorkspaces: []string{"*"}}
		st := startHubTest(t, hubTestOpts{tokens: tokens, agents: agents, durable: "sse-kick-file"})
		body := rawSSE(t, st.ts.Listener.Addr().String(), "tok-b")
		waitSSETracked(t, st.srv, 1)
		setTokens(st.srv, without(tokens, "tok-b"))
		st.srv.applyAuthReload()
		if !readZeroChunk(t, body) {
			t.Fatal("kicked SSE stream did not end with the chunk terminator and a clean EOF")
		}
	})
	t.Run("kv revoke", func(t *testing.T) {
		t.Parallel()
		s := startKVStack(t, "team-a")
		code, raw, _ := s.call(t, http.MethodPost, "/api/admin/entries", tokAdmin, `{"role":"operator","name":"op_kv","team":"team-a","allowed_workspaces":["*"]}`)
		if code != http.StatusCreated {
			t.Fatalf("create operator: %d %s", code, raw)
		}
		tok := between(string(raw), `"token":"`, `"`)
		id := between(string(raw), `"id":"`, `"`)
		body := rawSSE(t, s.ts.Listener.Addr().String(), tok)
		waitSSETracked(t, s.srv, 1)
		if c, _, _ := s.call(t, http.MethodDelete, "/api/admin/entries/"+id, tokAdmin, ""); c != http.StatusNoContent {
			t.Fatalf("delete: %d", c)
		}
		if !readZeroChunk(t, body) {
			t.Fatal("KV-revoked SSE stream did not end with the chunk terminator and a clean EOF")
		}
	})
}

func between(s, a, b string) string {
	i := strings.Index(s, a)
	if i < 0 {
		return ""
	}
	s = s[i+len(a):]
	head, _, _ := strings.Cut(s, b)
	return head
}

// TestSSEStalledClientBounded: a client that connects and never reads blocks the handler's
// write once the socket buffers fill. The per-write deadline ends the handler and its auth
// session within a bound, with nothing left tracked. No clean EOF is expected for a stalled peer.
func TestSSEStalledClientBounded(t *testing.T) {
	t.Parallel()
	tokens, agents := makeHubTokens([]string{"team-a"}, 1)
	tokens["tok-b"] = Principal{Token: "tok-b", Name: "op_b", Role: RoleOperator, Team: "team-a", AllowedWorkspaces: []string{"*"}}
	st := startHubTest(t, hubTestOpts{tokens: tokens, agents: agents, durable: "sse-stalled"})
	st.srv.sse.writeTimeout = 300 * time.Millisecond

	d := net.Dialer{Control: func(_, _ string, c syscall.RawConn) error {
		return c.Control(func(fd uintptr) { _ = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, 2048) })
	}}
	conn, err := d.DialContext(context.Background(), "tcp", st.ts.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_, _ = fmt.Fprintf(conn, "GET /api/stream?last_n=1 HTTP/1.1\r\nHost: bus\r\nAuthorization: Bearer tok-b\r\n\r\n")
	waitSSETracked(t, st.srv, 1)

	// Stay under the per-client queue cap (2 MiB) so only the write deadline can end the stream.
	big := strings.Repeat("x", 48*1024)
	for i := 0; i < 30; i++ {
		env := &bus.Envelope{ID: fmt.Sprintf("evt_stall_%d", i), Team: "team-a", ToTeam: "team-b", WS: "ws", From: "a0", Kind: bus.KindRequest, Summary: big, Delivery: bus.DeliveryQueue}
		if _, _, err := bus.PublishEnvelope(context.Background(), st.srv.js, env); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	testutil.WaitUntil(t, 5*time.Second, "stalled SSE session ended by the write deadline", func() bool {
		n := 0
		st.srv.authSessions.Range(func(_, _ any) bool { n++; return true })
		return n == 0
	})
}
