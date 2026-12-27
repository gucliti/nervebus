package main

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
)

func sendSweepReq(h http.Handler, method, path, tok string) *httptest.ResponseRecorder {
	return serveMetricsReq(h, method, path, "127.0.0.1:5000", tok, map[string]string{"Origin": "http://127.0.0.1:5173"})
}

func assertRouteAuthOutcome(t *testing.T, h http.Handler, rt routeSpec) {
	t.Helper()
	if rt.policy == policyPublic {
		if rec := sendSweepReq(h, rt.method, rt.probePath, ""); rec.Code != http.StatusOK {
			t.Fatalf("%s without token: status=%d want=200 body=%s", rt.pattern, rec.Code, rec.Body.String())
		}
		return
	}

	if rec := sendSweepReq(h, rt.method, rt.probePath, ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("%s no-token: status=%d want=401 body=%s", rt.pattern, rec.Code, rec.Body.String())
	}
	if rec := sendSweepReq(h, rt.method, rt.probePath, "tok_bad"); rec.Code != http.StatusUnauthorized {
		t.Fatalf("%s bad-token: status=%d want=401 body=%s", rt.pattern, rec.Code, rec.Body.String())
	}

	if rt.policy == policyEnroll {
		return // authenticated by a one-time code, covered in admin_test.go
	}
	if rt.policy == policyOperator || rt.policy == policyMetrics || rt.policy == policyAdmin {
		if rec := sendSweepReq(h, rt.method, rt.probePath, "tok_agent"); rec.Code != http.StatusForbidden {
			t.Fatalf("%s agent-token: status=%d want=403 body=%s", rt.pattern, rec.Code, rec.Body.String())
		}
	}

	// Valid authorized caller must clear auth middleware (never 401/403).
	if rt.policy == policyMetrics {
		rec := sendSweepReq(h, rt.method, rt.probePath, "tok_op")
		if rec.Code != http.StatusOK {
			t.Fatalf("%s operator: status=%d want=200 body=%s", rt.pattern, rec.Code, rec.Body.String())
		}
		if acao := rec.Header().Get("Access-Control-Allow-Origin"); acao != "" {
			t.Fatalf("%s leaked ACAO=%q", rt.pattern, acao)
		}
		return
	}

	tok := "tok_agent"
	switch rt.policy {
	case policyOperator:
		tok = "tok_op"
	case policyAdmin:
		tok = "tok_admin" // the sweep server has no KV, so a valid admin reaches 503, never 401/403
	}
	if rec := sendSweepReq(h, rt.method, rt.probePath, tok); rec.Code == http.StatusUnauthorized || rec.Code == http.StatusForbidden {
		t.Fatalf("%s authorized caller rejected: status=%d body=%s", rt.pattern, rec.Code, rec.Body.String())
	}
}

func assertMetricsRawEdgeCases(t *testing.T, h http.Handler) {
	t.Helper()
	for _, tc := range []struct {
		method, path string
		want         int
	}{
		{http.MethodOptions, "/metrics", http.StatusMethodNotAllowed},
		{http.MethodPost, "/metrics", http.StatusMethodNotAllowed},
		{http.MethodGet, "/metrics/", http.StatusNotFound},
		{http.MethodGet, "/metrics/sub", http.StatusNotFound},
	} {
		rec := sendSweepReq(h, tc.method, tc.path, "tok_op")
		if rec.Code != tc.want {
			t.Fatalf("%s %s: status=%d want=%d", tc.method, tc.path, rec.Code, tc.want)
		}
		if acao := rec.Header().Get("Access-Control-Allow-Origin"); acao != "" {
			t.Fatalf("%s %s leaked ACAO=%q", tc.method, tc.path, acao)
		}
	}
}

func newSweepHubServer(t *testing.T, srv *Server) {
	t.Helper()
	dir := t.TempDir()
	hubInst, err := newHub(srv, hubConfig{
		ledgerPath:     filepath.Join(dir, "ledger.log"),
		checkpointPath: filepath.Join(dir, "checkpoint.json"),
		durable:        "hub-route-sweep",
	})
	if err != nil {
		t.Fatalf("new hub: %v", err)
	}
	srv.hub = hubInst
	t.Cleanup(func() { _ = hubInst.Close() })
}

func assertUnauthedRejected(t *testing.T, h http.Handler, rt routeSpec) {
	t.Helper()
	if rec := sendSweepReq(h, rt.method, rt.probePath, ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("no-token %s: %d", rt.pattern, rec.Code)
	}
	if rec := sendSweepReq(h, rt.method, rt.probePath, "tok_bad"); rec.Code != http.StatusUnauthorized {
		t.Fatalf("bad-token %s: %d", rt.pattern, rec.Code)
	}
}

func assertRouteCase(t *testing.T, h http.Handler, rt routeSpec) {
	t.Helper()
	if rt.pattern == "GET /api/stream" {
		// Avoid blocking SSE tail in unit sweep; verify 401 before opening stream and non-SSE 400 with bad cursor.
		assertUnauthedRejected(t, h, rt)
		if rec := sendSweepReq(h, rt.method, "/api/stream?since_seq=bad", "tok_agent"); rec.Code != http.StatusBadRequest {
			t.Fatalf("authed /api/stream cursor error: %d", rec.Code)
		}
		return
	}
	if rt.pattern == "GET /hub/agent" || rt.pattern == "POST /hub/ack" {
		assertUnauthedRejected(t, h, rt)
		if rec := sendSweepReq(h, rt.method, rt.probePath, "tok_agent"); rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "join required") {
			t.Fatalf("authed unjoined %s: status=%d body=%s", rt.pattern, rec.Code, rec.Body.String())
		}
		return
	}
	assertRouteAuthOutcome(t, h, rt)
}

// newSweepServer builds a bridge with one operator, one agent and one observer token and the
// hub wired in, for tests that probe every declared route.
func newSweepServer(t *testing.T) (*Server, http.Handler) {
	t.Helper()
	natsURL := testutil.StartNATS(t)
	ctx := context.Background()
	nc, js, stream, err := bus.ConnectAndEnsureStream(ctx, natsURL, "bridge-route-sweep")
	if err != nil {
		t.Fatalf("connect stream: %v", err)
	}
	t.Cleanup(nc.Close)
	kv, err := bus.EnsureReviewKV(ctx, js)
	if err != nil {
		t.Fatalf("ensure review kv: %v", err)
	}
	auth := newAuthStore(map[string]Principal{
		"tok_op":    {Token: "tok_op", Name: "human_op", Role: RoleOperator, AllowedWorkspaces: []string{"*"}},
		"tok_agent": {Token: "tok_agent", Name: "pi_a", Team: "team-a", Role: RoleAgent, AllowedWorkspaces: []string{"ws_a"}},
		"tok_admin": {Token: "tok_admin", Name: "root", Role: RoleAdmin},
		"tok_obs":   {Token: "tok_obs", Name: "watcher", Role: RoleObserver, AllowedTeams: []string{"team-a"}, AllowedWorkspaces: []string{"*"}},
	})
	srv := &Server{nc: nc, js: js, stream: stream, reviewKV: kv, auth: auth, shutdownCtx: ctx, metrics: newBridgeMetrics()}
	newSweepHubServer(t, srv)
	h := srv.newHandler([]string{"http://127.0.0.1:5173"})
	return srv, h
}

// TestRoutePolicySweep checks every declared route in Server.routes() against public/authed/operator/metrics policies.
func TestRoutePolicySweep(t *testing.T) {
	t.Parallel()
	srv, h := newSweepServer(t)
	routes := srv.routes()
	seen := make(map[string]bool, len(routes))
	for _, rt := range routes {
		if rt.pattern == "" || rt.probePath == "" || rt.handler == nil || seen[rt.pattern] {
			t.Fatalf("invalid or duplicate routeSpec: %+v", rt)
		}
		seen[rt.pattern] = true
	}
	for _, rt := range routes {
		t.Run(rt.pattern, func(t *testing.T) {
			assertRouteCase(t, h, rt)
		})
	}
	assertMetricsRawEdgeCases(t, h)
}

func isServerRecv(recv *ast.FieldList) bool {
	if recv == nil || len(recv.List) == 0 {
		return false
	}
	t := recv.List[0].Type
	if star, ok := t.(*ast.StarExpr); ok {
		t = star.X
	}
	id, ok := t.(*ast.Ident)
	return ok && id.Name == "Server"
}

func collectServerHandleFuncs(t *testing.T) ([]string, int) {
	t.Helper()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("glob bridge files: %v", err)
	}
	fset := token.NewFileSet()
	var handles []string
	authCalls := 0
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			if fn, ok := n.(*ast.FuncDecl); ok && isServerRecv(fn.Recv) && strings.HasPrefix(fn.Name.Name, "handle") {
				handles = append(handles, fn.Name.Name)
			}
			if sel, ok := n.(*ast.SelectorExpr); ok && sel.Sel.Name == "Authenticate" {
				authCalls++
			}
			return true
		})
	}
	return handles, authCalls
}

// TestRouteTableCompleteness ensures every Server.handle* method is wired through routes() and auth lives in one wrapper.
func TestRouteTableCompleteness(t *testing.T) {
	t.Parallel()
	handles, authCalls := collectServerHandleFuncs(t)
	if authCalls != 1 {
		t.Fatalf("expected exactly 1 auth.Authenticate call (in authed wrapper), found %d", authCalls)
	}
	src, err := os.ReadFile("routes.go")
	if err != nil {
		t.Fatalf("read routes.go: %v", err)
	}
	for _, h := range handles {
		if !strings.Contains(string(src), "s."+h) {
			t.Fatalf("handler %s is not registered in routes.go", h)
		}
	}
}
