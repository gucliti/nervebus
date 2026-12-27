package client

import (
	"net/http"
	"testing"
	"time"
)

// The idle connection timeout must stay below the bridge's 60s idle close, so a pooled
// connection is dropped by the client first and never reused after the server closed it.
func TestIdleConnTimeout(t *testing.T) {
	tr, ok := New("http://x", "", time.Second).http.Transport.(*http.Transport)
	if !ok || tr.IdleConnTimeout != 45*time.Second {
		t.Fatalf("transport = %#v, want IdleConnTimeout 45s", tr)
	}
	if tr == http.DefaultTransport {
		t.Fatal("client must not mutate the shared default transport")
	}
	if http.DefaultTransport.(*http.Transport).IdleConnTimeout == 45*time.Second {
		t.Fatal("default transport was modified")
	}
}
