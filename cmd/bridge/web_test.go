package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func buildTestWebFixture(t *testing.T) (string, string) {
	t.Helper()
	base := t.TempDir()
	webDir := filepath.Join(base, "web")
	assetsDir := filepath.Join(webDir, "assets")
	subDir := filepath.Join(webDir, "sub")
	if err := os.MkdirAll(assetsDir, 0o755); err != nil {
		t.Fatalf("mkdir assets: %v", err)
	}
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatalf("mkdir sub: %v", err)
	}
	if err := os.WriteFile(filepath.Join(webDir, "index.html"), []byte("<!doctype html><html><body>Board</body></html>"), 0o644); err != nil {
		t.Fatalf("write index.html: %v", err)
	}
	if err := os.WriteFile(filepath.Join(assetsDir, "app-123.js"), []byte("console.log('ok');"), 0o644); err != nil {
		t.Fatalf("write app.js: %v", err)
	}
	if err := os.WriteFile(filepath.Join(webDir, "favicon.svg"), []byte("<svg></svg>"), 0o644); err != nil {
		t.Fatalf("write favicon: %v", err)
	}
	if err := os.WriteFile(filepath.Join(webDir, ".env"), []byte("SECRET=1"), 0o644); err != nil {
		t.Fatalf("write dotfile: %v", err)
	}
	secretPath := filepath.Join(base, "outside.txt")
	if err := os.WriteFile(secretPath, []byte("OUTSIDE_SECRET"), 0o644); err != nil {
		t.Fatalf("write outside secret: %v", err)
	}
	// Best-effort symlink outside web root to verify os.OpenRoot containment.
	_ = os.Symlink(secretPath, filepath.Join(webDir, "leak.txt"))
	return webDir, base
}

func newWebTestHandler(t *testing.T, webDir string) (http.Handler, func()) {
	t.Helper()
	root, _, err := resolveWebRoot(webDir)
	if err != nil {
		t.Fatalf("resolveWebRoot: %v", err)
	}
	srv := &Server{
		metrics: newBridgeMetrics(),
		webUI:   newWebStaticHandler(root),
	}
	return srv.newHandler([]string{"http://127.0.0.1:5173"}), func() { _ = root.Close() }
}

func TestWebStaticServing(t *testing.T) {
	t.Parallel()
	webDir, _ := buildTestWebFixture(t)
	h, closeRoot := newWebTestHandler(t, webDir)
	defer closeRoot()

	for _, tc := range []struct {
		name      string
		method    string
		path      string
		wantCode  int
		wantCache string
		wantBody  string
	}{
		{"root index", http.MethodGet, "/", http.StatusOK, "no-store", "Board"},
		{"root head", http.MethodHead, "/", http.StatusOK, "no-store", ""},
		{"hashed asset", http.MethodGet, "/assets/app-123.js", http.StatusOK, "public, max-age=31536000, immutable", "console.log('ok')"},
		{"root favicon", http.MethodGet, "/favicon.svg", http.StatusOK, "no-cache", "<svg>"},
		{"spa client route", http.MethodGet, "/traces/trc_1", http.StatusOK, "no-store", "Board"},
		{"missing asset", http.MethodGet, "/assets/missing.js", http.StatusNotFound, "", ""},
		{"missing extension", http.MethodGet, "/robots.txt", http.StatusNotFound, "", ""},
		{"directory disabled", http.MethodGet, "/sub/", http.StatusNotFound, "", ""},
		{"dotfile blocked", http.MethodGet, "/.env", http.StatusNotFound, "", ""},
		{"traversal blocked", http.MethodGet, "/../outside.txt", http.StatusNotFound, "", ""},
		{"symlink escape blocked", http.MethodGet, "/leak.txt", http.StatusNotFound, "", ""},
		{"post rejected", http.MethodPost, "/", http.StatusMethodNotAllowed, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := sendSweepReq(h, tc.method, tc.path, "")
			if rec.Code != tc.wantCode {
				t.Fatalf("%s %s: status=%d want=%d body=%s", tc.method, tc.path, rec.Code, tc.wantCode, rec.Body.String())
			}
			if acao := rec.Header().Get("Access-Control-Allow-Origin"); acao != "" {
				t.Fatalf("%s %s leaked CORS ACAO=%q", tc.method, tc.path, acao)
			}
			if tc.wantCode == http.StatusOK {
				if nosniff := rec.Header().Get("X-Content-Type-Options"); nosniff != "nosniff" {
					t.Fatalf("%s %s: X-Content-Type-Options=%q", tc.method, tc.path, nosniff)
				}
				if cc := rec.Header().Get("Cache-Control"); cc != tc.wantCache {
					t.Fatalf("%s %s: Cache-Control=%q want=%q", tc.method, tc.path, cc, tc.wantCache)
				}
				if tc.method == http.MethodHead && rec.Body.Len() != 0 {
					t.Fatalf("HEAD %s wrote non-empty body: %d bytes", tc.path, rec.Body.Len())
				}
				if tc.wantBody != "" && !strings.Contains(rec.Body.String(), tc.wantBody) {
					t.Fatalf("%s %s body=%q want substring %q", tc.method, tc.path, rec.Body.String(), tc.wantBody)
				}
			}
		})
	}
}

func TestWebControlPathBoundaries(t *testing.T) {
	t.Parallel()
	webDir, _ := buildTestWebFixture(t)
	h, closeRoot := newWebTestHandler(t, webDir)
	defer closeRoot()

	// Unknown /api/* must return JSON 404 (not SPA index.html).
	for _, path := range []string{"/api", "/api/", "/api/does-not-exist"} {
		rec := sendSweepReq(h, http.MethodGet, path, "")
		if rec.Code != http.StatusNotFound {
			t.Fatalf("GET %s: status=%d want=404", path, rec.Code)
		}
		var errBody map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &errBody); err != nil || errBody["error"] != "not found" {
			t.Fatalf("GET %s body=%q want JSON not found", path, rec.Body.String())
		}
	}

	// Known API endpoint with wrong method preserves 405 Method Not Allowed.
	recMethod := sendSweepReq(h, http.MethodGet, "/api/events", "")
	if recMethod.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET /api/events: status=%d want=405", recMethod.Code)
	}

	// /healthz wrong method and subpath do not fall back to SPA.
	if rec := sendSweepReq(h, http.MethodPost, "/healthz", ""); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /healthz: status=%d want=405", rec.Code)
	}
	if rec := sendSweepReq(h, http.MethodGet, "/healthz/extra", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("GET /healthz/extra: status=%d want=404", rec.Code)
	}

	// /metrics remains raw and never leaks CORS ACAO.
	recMetrics := sendSweepReq(h, http.MethodGet, "/metrics", "")
	if recMetrics.Code != http.StatusOK {
		t.Fatalf("GET /metrics: status=%d want=200", recMetrics.Code)
	}
	if acao := recMetrics.Header().Get("Access-Control-Allow-Origin"); acao != "" {
		t.Fatalf("GET /metrics leaked ACAO=%q", acao)
	}
}

func TestWebDirValidation(t *testing.T) {
	t.Parallel()
	if _, _, err := resolveWebRoot(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("expected error for invalid explicit -web-dir")
	}

	// Directory without index.html must be rejected when explicitly passed.
	emptyDir := t.TempDir()
	if _, _, err := resolveWebRoot(emptyDir); err == nil {
		t.Fatal("expected error when explicit -web-dir lacks index.html")
	}

	// Without webUI configured, / returns 404 (API-only mode).
	srv := &Server{metrics: newBridgeMetrics()}
	h := srv.newHandler(nil)
	if rec := sendSweepReq(h, http.MethodGet, "/", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("GET / without webUI: status=%d want=404", rec.Code)
	}
}

func TestAutoDetectWebDir(t *testing.T) {
	t.Parallel()
	// 1. Source checkout with Vite template (web/package.json present, no web/dist) must NOT auto-detect web/.
	srcRoot := t.TempDir()
	exeSrc := filepath.Join(srcRoot, "bin", "bus-bridge")
	if err := os.MkdirAll(filepath.Join(srcRoot, "web", "assets"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcRoot, "web", "index.html"), []byte("<script src='/src/main.tsx'>"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcRoot, "web", "package.json"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got, ok := findWebBundle(exeSrc); ok {
		t.Fatalf("expected source web/ skipped, got %q", got)
	}

	// 2. Source checkout with built web/dist auto-detects web/dist.
	distDir := filepath.Join(srcRoot, "web", "dist")
	if err := os.MkdirAll(filepath.Join(distDir, "assets"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(distDir, "index.html"), []byte("<html>built</html>"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got, ok := findWebBundle(exeSrc); !ok || got != distDir {
		t.Fatalf("expected %q, got (%q, %v)", distDir, got, ok)
	}

	// 3. Binary bundle layout (web/ without package.json, with web/assets/) auto-detects web/.
	bundleRoot := t.TempDir()
	exeBundle := filepath.Join(bundleRoot, "bin", "bus-bridge")
	bundleWeb := filepath.Join(bundleRoot, "web")
	if err := os.MkdirAll(filepath.Join(bundleWeb, "assets"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bundleWeb, "index.html"), []byte("<html>bundle</html>"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got, ok := findWebBundle(exeBundle); !ok || got != bundleWeb {
		t.Fatalf("expected %q, got (%q, %v)", bundleWeb, got, ok)
	}
}

func TestPrebindSkipsNATS(t *testing.T) {
	t.Parallel()
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen test socket: %v", err)
	}
	defer occupied.Close()

	called := false
	_, _, _, _, err = connectWithPrebind(context.Background(), occupied.Addr().String(), "nats://127.0.0.1:4222", func(context.Context, string, string) (*nats.Conn, jetstream.JetStream, jetstream.Stream, error) {
		called = true
		return nil, nil, nil, nil
	})
	if err == nil {
		t.Fatal("expected listen conflict error")
	}
	if called {
		t.Fatal("connectFn must not run when HTTP port bind fails")
	}
}
