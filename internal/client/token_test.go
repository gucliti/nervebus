package client

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
)

func TestReadTokenFileRules(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "tok")
	if err := os.WriteFile(p, []byte("  tok_ok_1 \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := ReadTokenFile(p)
	if err != nil || got != "tok_ok_1" {
		t.Fatalf("got=%q err=%v", got, err)
	}

	// Exactly 4096 bytes succeeds; 4097 bytes fails.
	maxPath := filepath.Join(dir, "max")
	if err := os.WriteFile(maxPath, []byte(strings.Repeat("a", maxTokenFileBytes)), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadTokenFile(maxPath); err != nil {
		t.Fatalf("4096 bytes should succeed: %v", err)
	}
	if err := os.WriteFile(maxPath, []byte(strings.Repeat("a", maxTokenFileBytes+1)), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadTokenFile(maxPath); err == nil {
		t.Fatal("4097 bytes must fail")
	}

	// Reject empty, NUL, internal LF, and non-regular directory.
	for name, content := range map[string]string{"empty": " \n ", "nul": "abc\x00def", "lf": "abc\ndef"} {
		fp := filepath.Join(dir, name)
		_ = os.WriteFile(fp, []byte(content), 0o600)
		if _, err := ReadTokenFile(fp); err == nil {
			t.Fatalf("%s token must fail", name)
		}
	}
	if _, err := ReadTokenFile(dir); err == nil {
		t.Fatal("directory must fail")
	}

	// Symlink swap (K8s ..data pattern).
	t1 := filepath.Join(dir, "t1")
	t2 := filepath.Join(dir, "t2")
	_ = os.WriteFile(t1, []byte("tok_v1"), 0o600)
	_ = os.WriteFile(t2, []byte("tok_v2"), 0o600)
	link := filepath.Join(dir, "link")
	if err := os.Symlink(t1, link); err != nil {
		t.Fatal(err)
	}
	if v, err := ReadTokenFile(link); err != nil || v != "tok_v1" {
		t.Fatalf("symlink v1 got=%q err=%v", v, err)
	}
	tmpLink := filepath.Join(dir, "link.tmp")
	_ = os.Symlink(t2, tmpLink)
	if err := os.Rename(tmpLink, link); err != nil {
		t.Fatal(err)
	}
	if v, err := ReadTokenFile(link); err != nil || v != "tok_v2" {
		t.Fatalf("symlink v2 got=%q err=%v", v, err)
	}
}

func TestTokenReloadAuth(t *testing.T) {
	dir := t.TempDir()
	tokPath := filepath.Join(dir, "tok")
	_ = os.WriteFile(tokPath, []byte("old_tok"), 0o600)

	var (
		activeTok atomic.Value
		seenAuths []string
		seenBody  []string
		mu        sync.Mutex
		reads     atomic.Int32
	)
	activeTok.Store("new_tok")

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		auth := r.Header.Get("Authorization")
		mu.Lock()
		seenAuths = append(seenAuths, auth)
		seenBody = append(seenBody, string(raw))
		mu.Unlock()
		if r.URL.Path == "/api/forbidden" {
			http.Error(w, "nope", http.StatusForbidden)
			return
		}
		if auth != "Bearer "+activeTok.Load().(string) {
			http.Error(w, "bad tok", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"id":"evt_r1","subject":"s","seq":1}`))
	}))
	defer ts.Close()

	cli, err := NewWithTokenFile(ts.URL, tokPath, 5*time.Second)
	if err != nil {
		t.Fatalf("NewWithTokenFile: %v", err)
	}
	now := time.Now()
	cli.now = func() time.Time { return now }
	cli.reloadCooldown = time.Second
	cli.readToken = func(path string) (string, error) {
		reads.Add(1)
		return ReadTokenFile(path)
	}

	// Unchanged file keeps old_tok and sends NO second request.
	env := &bus.Envelope{ID: "evt_r1", WS: "w", From: "a", Kind: bus.KindEvent, State: bus.StateIdle}
	_, err = cli.PublishEvent(context.Background(), env)
	var authErr *AuthError
	if !errors.Is(err, ErrAuthFailed) || !errors.As(err, &authErr) || authErr.Status != http.StatusUnauthorized {
		t.Fatalf("expected typed 401 AuthError, got %v", err)
	}
	if len(seenAuths) != 1 || reads.Load() != 1 {
		t.Fatalf("unchanged file must not retry: calls=%d reads=%d", len(seenAuths), reads.Load())
	}

	// Within cooldown, another 401 does NOT read disk again.
	_ = os.WriteFile(tokPath, []byte("new_tok"), 0o600)
	_, err = cli.PublishEvent(context.Background(), env)
	if !errors.Is(err, ErrAuthFailed) || reads.Load() != 1 {
		t.Fatalf("cooldown must suppress disk read: err=%v reads=%d", err, reads.Load())
	}

	// Past cooldown, concurrent 401s perform only 1 disk read and replay exact POST body.
	now = now.Add(2 * time.Second)
	seenAuths, seenBody = nil, nil
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, perr := cli.PublishEvent(context.Background(), env); perr != nil {
				t.Errorf("expected reload retry success, got %v", perr)
			}
		}()
	}
	wg.Wait()
	if reads.Load() != 2 {
		t.Fatalf("expected single concurrent reload (total reads=2), got %d", reads.Load())
	}
	if cli.Token() != "new_tok" {
		t.Fatalf("expected rotated token new_tok, got %q", cli.Token())
	}
	if len(seenBody) >= 2 && seenBody[0] != seenBody[1] {
		t.Fatalf("POST body must replay identically: %q vs %q", seenBody[0], seenBody[1])
	}

	// 403 NEVER reads token file or retries.
	seenAuths = nil
	err = cli.doJSON(context.Background(), http.MethodGet, "/api/forbidden", nil, nil, "forbid", http.StatusOK)
	if !errors.Is(err, ErrAuthFailed) || !errors.As(err, &authErr) || authErr.Status != http.StatusForbidden {
		t.Fatalf("expected typed 403 AuthError, got %v", err)
	}
	if reads.Load() != 2 || len(seenAuths) != 1 {
		t.Fatalf("403 must not reload or retry: reads=%d calls=%d", reads.Load(), len(seenAuths))
	}

	// Double 401 stops after a single retry.
	activeTok.Store("server_rotated_again")
	_ = os.WriteFile(tokPath, []byte("wrong_new_tok"), 0o600)
	now = now.Add(2 * time.Second)
	seenAuths = nil
	_, err = cli.PublishEvent(context.Background(), env)
	if !errors.Is(err, ErrAuthFailed) || len(seenAuths) != 2 {
		t.Fatalf("double 401 must stop after 1 retry: err=%v calls=%d", err, len(seenAuths))
	}
	if cli.Token() != "wrong_new_tok" {
		t.Fatalf("expected updated token stored, got %q", cli.Token())
	}
}

func TestStreamSSEReload(t *testing.T) {
	dir := t.TempDir()
	tokPath := filepath.Join(dir, "tok")
	_ = os.WriteFile(tokPath, []byte("tok_a"), 0o600)

	var calls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if r.Header.Get("Authorization") != "Bearer tok_b" {
			_ = os.WriteFile(tokPath, []byte("tok_b"), 0o600)
			if n == 1 {
				http.Error(w, "expired", http.StatusUnauthorized)
				return
			}
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("id: 5\nevent: msg\ndata: {\"id\":\"evt_sse\"}\n\n"))
	}))
	defer ts.Close()

	cli, err := NewWithTokenFile(ts.URL, tokPath, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var gotSeq uint64
	err = cli.StreamSSE(context.Background(), 0, func(seq uint64, _ json.RawMessage) (bool, error) {
		gotSeq = seq
		return true, nil
	})
	if err != nil || gotSeq != 5 || calls.Load() != 2 {
		t.Fatalf("StreamSSE reload failed: err=%v seq=%d calls=%d", err, gotSeq, calls.Load())
	}
}
