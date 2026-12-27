package testutil

import (
	"context"
	"io"
	"net/http"
	"testing"
	"time"
)

// ReadSSEPath connects to the given SSE path with the operator token and reads until timeout.
func ReadSSEPath(t *testing.T, baseURL, path, token string, timeout time.Duration) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+path, nil)
	if err != nil {
		t.Fatalf("new sse req: %v", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("sse get: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("sse %s status=%d, want 200", path, resp.StatusCode)
	}
	raw, _ := io.ReadAll(resp.Body)
	return string(raw)
}

// ReadSSE connects to /api/stream with the given operator token and reads until timeout.
func ReadSSE(t *testing.T, baseURL, token string, timeout time.Duration) string {
	t.Helper()
	return ReadSSEPath(t, baseURL, "/api/stream?last_n=20", token, timeout)
}
