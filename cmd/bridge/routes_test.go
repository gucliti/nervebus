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

	if rt.policy == policyOperator || rt.policy == policyMetrics {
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
	if rt.policy == policyOperator {
		tok = "tok_op"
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

// TestRoutePolicySweep checks every declared route in Server.routes() against public/authed/operator/metrics policies.
func TestRoutePolicySweep(t *testing.T) {
	t.Parallel()
	natsURL := testutil.StartNATS(t)
	ctx := context.Background()
	nc, js, stream, err := bus.ConnectAndEnsureStream(ctx, natsURL, "bridge-route-sweep")
	if err != nil {
		t.Fatalf("connect stream: %v", err)
	}
	defer nc.Close()
	pres, err := bus.EnsurePresenceStream(ctx, js)
	if err != nil {
		t.Fatalf("ensure presence: %v", err)
	}
	kv, err := bus.EnsureReviewKV(ctx, js)
	if err != nil {
		t.Fatalf("ensure review kv: %v", err)
	}

	auth := newAuthStore(map[string]Principal{
		"tok_op":    {Token: "tok_op", Name: "human_op", Role: RoleOperator, AllowedWorkspaces: []string{"*"}},
		"tok_agent": {Token: "tok_agent", Name: "pi_a", Team: "team-a", Role: RoleAgent, AllowedWorkspaces: []string{"ws_a"}},
	})
	srv := &Server{nc: nc, js: js, stream: stream, presence: presenceState{stream: pres}, reviewKV: kv, auth: auth, shutdownCtx: ctx, metrics: newBridgeMetrics()}
	routes := srv.routes()
	seen := make(map[string]bool, len(routes))
	for _, rt := range routes {
		if rt.pattern == "" || rt.probePath == "" || rt.handler == nil || seen[rt.pattern] {
			t.Fatalf("invalid or duplicate routeSpec: %+v", rt)
		}
		seen[rt.pattern] = true
	}

	h := srv.newHandler([]string{"http://127.0.0.1:5173"})
	for _, rt := range routes {
		t.Run(rt.pattern, func(t *testing.T) {
			if rt.pattern == "GET /api/stream" {
				// Avoid blocking SSE tail in unit sweep; verify 401 before opening stream and non-SSE 400 with bad cursor.
				if rec := sendSweepReq(h, rt.method, rt.probePath, ""); rec.Code != http.StatusUnauthorized {
					t.Fatalf("no-token /api/stream: %d", rec.Code)
				}
				if rec := sendSweepReq(h, rt.method, rt.probePath, "tok_bad"); rec.Code != http.StatusUnauthorized {
					t.Fatalf("bad-token /api/stream: %d", rec.Code)
				}
				if rec := sendSweepReq(h, rt.method, "/api/stream?since_seq=bad", "tok_agent"); rec.Code != http.StatusBadRequest {
					t.Fatalf("authed /api/stream cursor error: %d", rec.Code)
				}
				return
			}
			assertRouteAuthOutcome(t, h, rt)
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
