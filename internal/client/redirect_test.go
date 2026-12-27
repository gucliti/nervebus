package client

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
)

// redirectPair returns a redirector that 307s every request to a second server on another
// port, plus a counter of requests (and Authorization headers) the target received.
func redirectPair(t *testing.T, code int) (redirectURL string, hits *atomic.Int32) {
	t.Helper()
	hits = &atomic.Int32{}
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(target.Close)
	redir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+r.URL.RequestURI(), code)
	}))
	t.Cleanup(redir.Close)
	return redir.URL, hits
}

func TestNoRedirectPost(t *testing.T) {
	t.Parallel()
	for _, code := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		url, hits := redirectPair(t, code)
		cli := New(url, "secret-token", 2*time.Second)
		_, err := cli.PublishEvent(context.Background(), &bus.Envelope{ID: "evt_r", Team: "a", WS: "w", From: "f", Kind: bus.KindRequest, ToTeam: "b", Delivery: bus.DeliveryQueue})
		if err == nil || errors.Is(err, ErrAuthFailed) {
			t.Fatalf("%d: expected non-auth status error, got %v", code, err)
		}
		if hits.Load() != 0 {
			t.Fatalf("%d: redirect target received a request (token and body leaked)", code)
		}
	}
}

func TestNoRedirectStream(t *testing.T) {
	t.Parallel()
	url, hits := redirectPair(t, http.StatusTemporaryRedirect)
	cli := New(url, "secret-token", 2*time.Second)
	err := cli.StreamSSEFrames(context.Background(), StreamCursor{}, func(StreamFrame) (bool, error) { return false, nil })
	var se *HTTPStatusError
	if !errors.As(err, &se) || se.Status != http.StatusTemporaryRedirect {
		t.Fatalf("expected HTTPStatusError 307, got %v", err)
	}
	if hits.Load() != 0 {
		t.Fatal("redirect target received the stream request")
	}
}
