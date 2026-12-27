package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
)

// rawAgentStream opens GET /hub/agent over a plain TCP connection so a test sees the chunked
// framing that the HTTP client hides.
func rawAgentStream(t *testing.T, st *hubTestStack, token string) *bufio.Reader {
	t.Helper()
	cli := client.New(st.ts.URL, token, 2*time.Second)
	if err := cli.HubJoin(context.Background()); err != nil {
		t.Fatalf("join: %v", err)
	}
	conn, err := net.Dial("tcp", st.ts.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	fmt.Fprintf(conn, "GET /hub/agent HTTP/1.1\r\nHost: hub\r\nAuthorization: Bearer %s\r\n\r\n", token)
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

// readUntilTerminator consumes chunks and reports whether the body ended with the zero chunk
// followed by a clean EOF.
func readUntilTerminator(t *testing.T, r *bufio.Reader) bool {
	t.Helper()
	if !readZeroChunk(t, r) {
		return false
	}
	_, err := r.ReadByte()
	return err == io.EOF
}

// TestStreamEndsWithTerminator: a stream that is replaced by a newer one, or ended by a
// leave, finishes its chunked body (0 CRLF CRLF) and closes cleanly; the new stream is intact.
func TestStreamEndsWithTerminator(t *testing.T) {
	t.Parallel()
	opts := newRestartOpts(t, "chunkend", 5*time.Second)
	st := startHubTest(t, opts)
	tok := opts.agents[0].token

	old := rawAgentStream(t, st, tok)
	fresh := openHubStream(t, st.ts.URL, tok) // same identity: replaces the old stream
	if !readUntilTerminator(t, old) {
		t.Fatal("replaced stream did not end with the chunk terminator and a clean EOF")
	}
	publishMail(t, st, bus.DeliveryDirect, "evt_after_replace")
	if f := nextHubFrame(t, fresh, 5*time.Second); f.ID != "evt_after_replace" {
		t.Fatalf("new stream frame = %s", f.ID)
	}

	left := rawAgentStream(t, st, tok) // replaces `fresh`; then an explicit leave ends it
	st.srv.leaveHubAgent("team-a", "ws", "a0")
	if !readUntilTerminator(t, left) {
		t.Fatal("left stream did not end with the chunk terminator and a clean EOF")
	}
}

// readZeroChunk consumes chunks until the zero chunk and its final CRLF. Unlike a hub
// stream, an SSE response leaves the keep-alive connection open after a clean end, so the
// terminator itself is the end-of-body signal a client such as curl needs.
func readZeroChunk(t *testing.T, r *bufio.Reader) bool {
	t.Helper()
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return false
		}
		n, err := strconv.ParseInt(strings.TrimSpace(line), 16, 64)
		if err != nil {
			t.Fatalf("bad chunk size %q", line)
		}
		if n == 0 {
			tail, err := r.ReadString('\n')
			return err == nil && tail == "\r\n"
		}
		if _, err := io.CopyN(io.Discard, r, n+2); err != nil {
			return false
		}
	}
}
