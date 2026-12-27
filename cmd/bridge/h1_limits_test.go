package main

import (
	"bufio"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// shortReadServer serves srv's handler with the production server config but a short ReadTimeout.
func shortReadServer(t *testing.T, srv *Server) *httptest.Server {
	t.Helper()
	h := srv.newHandler([]string{"http://127.0.0.1:5173"})
	ts := httptest.NewUnstartedServer(h)
	cfg := newHTTPServer("", h)
	cfg.ReadTimeout = 500 * time.Millisecond
	ts.Config = cfg
	ts.Start()
	t.Cleanup(ts.Close)
	return ts
}

func TestReadTimeoutSSE(t *testing.T) {
	t.Parallel()
	_, srv := startBridgeTestServer(t, testBridgeOpts{})
	ts := shortReadServer(t, srv)

	// Idle SSE opened first must outlive the ReadTimeout and still get the next event.
	resp, br, cancel := openSSE(t, ts.URL, "tok-board-operator")
	defer resp.Body.Close()
	defer cancel()

	// Slow POST: headers promise a body that never completes.
	conn, err := net.Dial("tcp", strings.TrimPrefix(ts.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, _ = conn.Write([]byte("POST /api/events HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer tok-frontend-agent\r\nContent-Type: application/json\r\nContent-Length: 500\r\n\r\n{\"team\":"))
	_ = conn.SetReadDeadline(time.Now().Add(4 * time.Second))
	if _, err := bufio.NewReader(conn).ReadString('\n'); err != nil {
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			t.Fatal("slow POST was not aborted by ReadTimeout")
		}
	}

	time.Sleep(700 * time.Millisecond) // now past the ReadTimeout for the SSE connection too
	if !publishSSERequest(t, srv.js, br, "evt_after_rt") {
		t.Fatal("SSE stream did not survive ReadTimeout")
	}
}

func TestBodyCap(t *testing.T) {
	t.Parallel()
	ts, srv := startBridgeTestServer(t, testBridgeOpts{})
	key := ssePrincipalKey(&Principal{Token: "tok-frontend-agent"})
	var rels []func()
	for range defaultBodySlots {
		r, ok := srv.bodySlots.acquire(key, 0)
		if !ok {
			t.Fatal("unlimited acquire refused")
		}
		rels = append(rels, r)
	}
	post := func(token string) *http.Response {
		return doJSONReq(t, http.MethodPost, ts.URL+"/api/events", token, `{}`)
	}
	resp := post("tok-frontend-agent")
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests || resp.Header.Get("Retry-After") != "1" {
		t.Fatalf("at cap: status=%d retry-after=%q", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
	expectStatus(t, http.MethodGet, ts.URL+"/healthz", "", "", http.StatusOK)
	other := post("tok-platform-agent")
	_ = other.Body.Close()
	if other.StatusCode == http.StatusTooManyRequests {
		t.Fatal("another principal must not be capped")
	}
	rels[0]()
	again := post("tok-frontend-agent")
	_ = again.Body.Close()
	if again.StatusCode == http.StatusTooManyRequests {
		t.Fatal("slot must be restored after release")
	}
}
