package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type natsConnectFn func(context.Context, string, string) (*nats.Conn, jetstream.JetStream, jetstream.Stream, error)

// connectWithPrebind binds the HTTP port before connecting to NATS so a port
// conflict cannot mutate another instance's streams or KV state.
func connectWithPrebind(ctx context.Context, addr, natsURL string, connectFn natsConnectFn) (net.Listener, *nats.Conn, jetstream.JetStream, jetstream.Stream, error) {
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("listen http %s: %w", addr, err)
	}
	nc, js, stream, err := connectFn(ctx, natsURL, "bus-bridge")
	if err != nil {
		_ = ln.Close()
		return nil, nil, nil, nil, fmt.Errorf("connect nats: %w", err)
	}
	return ln, nc, js, stream, nil
}

func runEarlyBridgeCmd(showVersion, healthcheck bool, addr string) bool {
	if showVersion {
		fmt.Printf("bus-bridge %s (protocol_version=%d)\n", version, bus.ProtocolVersion)
		return true
	}
	if healthcheck {
		mustRunHealthcheck(addr)
		return true
	}
	return false
}

func openBridgeWebHandler(webDir string) (http.Handler, func()) {
	root, resolved, err := resolveWebRoot(webDir)
	if err != nil {
		fatal("web dir", err)
	}
	if root == nil {
		return nil, func() {}
	}
	bridgeLog().Info("web.serving", "dir", resolved)
	return newWebStaticHandler(root), func() { _ = root.Close() }
}

// resolveWebRoot returns an os.Root for static web UI serving, or nil when
// neither an explicit -web-dir nor an adjacent <exe>/../web bundle is present.
func resolveWebRoot(explicit string) (*os.Root, string, error) {
	if explicit != "" {
		abs, err := filepath.Abs(explicit)
		if err != nil {
			return nil, "", fmt.Errorf("resolve -web-dir %q: %w", explicit, err)
		}
		root, err := openWebRoot(abs)
		if err != nil {
			return nil, "", fmt.Errorf("open -web-dir %q: %w", abs, err)
		}
		return root, abs, nil
	}
	candidate, ok := autoDetectWebDir()
	if !ok {
		return nil, "", nil
	}
	root, err := openWebRoot(candidate)
	if err != nil {
		return nil, "", nil
	}
	return root, candidate, nil
}

func autoDetectWebDir() (string, bool) {
	exe, err := os.Executable()
	if err != nil {
		return "", false
	}
	resolved, err := filepath.EvalSymlinks(exe)
	if err != nil {
		resolved = exe
	}
	return findWebBundle(resolved)
}

func findWebBundle(exePath string) (string, bool) {
	base := filepath.Dir(exePath)
	for _, candidate := range []string{
		filepath.Clean(filepath.Join(base, "..", "web", "dist")),
		filepath.Clean(filepath.Join(base, "..", "web")),
	} {
		if isBuiltWebDir(candidate) {
			return candidate, true
		}
	}
	return "", false
}

func isBuiltWebDir(dir string) bool {
	if _, err := os.Stat(filepath.Join(dir, "package.json")); err == nil {
		return false
	}
	indexInfo, err := os.Stat(filepath.Join(dir, "index.html"))
	if err != nil || !indexInfo.Mode().IsRegular() {
		return false
	}
	assetsInfo, err := os.Stat(filepath.Join(dir, "assets"))
	return err == nil && assetsInfo.IsDir()
}

func openWebRoot(dir string) (*os.Root, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	info, err := root.Stat("index.html")
	if err != nil {
		_ = root.Close()
		return nil, fmt.Errorf("missing index.html: %w", err)
	}
	if !info.Mode().IsRegular() {
		_ = root.Close()
		return nil, fmt.Errorf("index.html is not a regular file")
	}
	return root, nil
}

func hasHiddenSegment(relPath string) bool {
	if relPath == "" {
		return false
	}
	for _, seg := range strings.Split(relPath, "/") {
		if strings.HasPrefix(seg, ".") {
			return true
		}
	}
	return false
}

func webCacheControl(relPath string) string {
	if relPath == "index.html" {
		return "no-store"
	}
	if strings.HasPrefix(relPath, "assets/") {
		return "public, max-age=31536000, immutable"
	}
	return "no-cache"
}

func serveRootFile(root *os.Root, w http.ResponseWriter, r *http.Request, relPath string) bool {
	f, err := root.Open(relPath)
	if err != nil {
		return false
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return false
	}

	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", webCacheControl(relPath))
	http.ServeContent(w, r, path.Base(relPath), info.ModTime(), f)
	return true
}

func isExactAssetPath(relPath string) bool {
	return relPath == "assets" || strings.HasPrefix(relPath, "assets/") || path.Ext(relPath) != ""
}

// newWebStaticHandler serves built SPA assets strictly confined to root.
func newWebStaticHandler(root *os.Root) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if strings.ContainsRune(r.URL.Path, '\x00') || strings.ContainsRune(r.URL.Path, '\\') {
			http.NotFound(w, r)
			return
		}
		cleaned := path.Clean("/" + r.URL.Path)
		relPath := strings.TrimPrefix(cleaned, "/")
		if hasHiddenSegment(relPath) {
			http.NotFound(w, r)
			return
		}
		if relPath == "" {
			if !serveRootFile(root, w, r, "index.html") {
				http.NotFound(w, r)
			}
			return
		}
		if strings.HasSuffix(r.URL.Path, "/") {
			http.NotFound(w, r)
			return
		}
		if info, err := root.Stat(relPath); err == nil && info.IsDir() {
			http.NotFound(w, r)
			return
		}
		if serveRootFile(root, w, r, relPath) {
			return
		}
		if isExactAssetPath(relPath) {
			http.NotFound(w, r)
			return
		}
		if !serveRootFile(root, w, r, "index.html") {
			http.NotFound(w, r)
		}
	})
}
