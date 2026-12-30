package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type withdrawCall struct {
	method, rawPath, auth string
}

func withdrawServer(t *testing.T, status int, body string) (*httptest.Server, *[]withdrawCall) {
	t.Helper()
	var calls []withdrawCall
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls = append(calls, withdrawCall{r.Method, r.URL.EscapedPath(), r.Header.Get("Authorization")})
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv, &calls
}

func TestReviewWithdrawOK(t *testing.T) {
	srv, calls := withdrawServer(t, http.StatusOK,
		`{"ok":true,"draft_id":"drf/1 a","status":"withdrawn","withdrawn_by":"pi_fe","withdrawn_at":"2026-01-01T00:00:00Z","future_field":"kept"}`)
	var err error
	out := captureStdout(t, func() error {
		err = cmdReview(context.Background(), []string{"withdraw", "-url", srv.URL, "-token", "tok-x", "drf/1 a"})
		return err
	})
	if len(*calls) != 1 {
		t.Fatalf("calls = %d, want 1", len(*calls))
	}
	c := (*calls)[0]
	if c.method != http.MethodDelete || c.rawPath != "/api/reviews/drf%2F1%20a" || c.auth != "Bearer tok-x" {
		t.Fatalf("request = %+v", c)
	}
	tok := filepath.Join(t.TempDir(), "tok")
	if err := os.WriteFile(tok, []byte("tok-file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	captureStdout(t, func() error {
		return cmdReview(context.Background(), []string{"withdraw", "-url", srv.URL, "-token-file", tok, "d1"})
	})
	if got := (*calls)[1].auth; got != "Bearer tok-file" {
		t.Fatalf("token-file auth = %q", got)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatalf("stdout is not JSON: %v\n%s", err, out)
	}
	if got["status"] != "withdrawn" || got["withdrawn_by"] != "pi_fe" || got["future_field"] != "kept" {
		t.Fatalf("stdout = %v", got)
	}
}

func TestReviewWithdrawErrorCodes(t *testing.T) {
	for _, status := range []int{http.StatusBadRequest, http.StatusForbidden, http.StatusNotFound, http.StatusConflict} {
		srv, _ := withdrawServer(t, status, `{"error":"nope"}`)
		err := cmdReview(context.Background(), []string{"withdraw", "-url", srv.URL, "-token", "t", "d1"})
		if err == nil {
			t.Fatalf("status %d must be an error", status)
		}
		if !strings.Contains(err.Error(), http.StatusText(status)) && !strings.Contains(err.Error(), "nope") && !strings.Contains(err.Error(), "status") {
			t.Errorf("status %d error lacks detail: %v", status, err)
		}
	}
}

func TestReviewWithdrawArgs(t *testing.T) {
	srv, calls := withdrawServer(t, http.StatusOK, `{}`)
	cases := map[string][]string{
		"no verb":       {},
		"unknown verb":  {"approve", "d1"},
		"no draft id":   {"withdraw", "-url", srv.URL, "-token", "t"},
		"two ids":       {"withdraw", "-url", srv.URL, "-token", "t", "d1", "d2"},
		"dot id":        {"withdraw", "-url", srv.URL, "-token", "t", ".."},
		"empty id":      {"withdraw", "-url", srv.URL, "-token", "t", ""},
		"unknown flag":  {"withdraw", "-bogus", "x", "d1"},
		"no connection": {"withdraw", "-url", "http://127.0.0.1:1", "-token", "t", "d1"},
	}
	for name, args := range cases {
		if err := cmdReview(context.Background(), args); err == nil {
			t.Errorf("%s: want error", name)
		}
	}
	if len(*calls) != 0 {
		t.Fatalf("invalid invocations reached the server: %v", *calls)
	}
}
