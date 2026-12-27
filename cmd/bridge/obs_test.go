package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/testutil"
)

// seriesValue returns the value of the exact series line, or -1 when it is absent.
func seriesValue(out, series string) int {
	for _, line := range strings.Split(out, "\n") {
		if v, ok := strings.CutPrefix(line, series+" "); ok {
			n, err := strconv.Atoi(strings.TrimSpace(v))
			if err != nil {
				return -1
			}
			return n
		}
	}
	return -1
}

func authReloadSeriesName(source, trigger, result string) string {
	return `nervebus_auth_reload_total{source="` + source + `",trigger="` + trigger + `",result="` + result + `"}`
}

// TestAuthReloadMetrics: only an applied change is a success, a no-op is not counted, every
// failed attempt is, and the entries gauge keeps the last good snapshot through a failure.
func TestAuthReloadMetrics(t *testing.T) {
	var buf bytes.Buffer
	useBridgeLog(t, &buf, logFormatText, "info")
	path := filepath.Join(t.TempDir(), "auth.json")
	writeEntries(t, path, agentEntry("tok-a", "team", "a"))
	src := authSource{file: path}
	store, err := LoadAuthSources(src)
	if err != nil {
		t.Fatal(err)
	}
	scrape := func() string {
		var b strings.Builder
		writeAuthMetrics(&b, store)
		return b.String()
	}
	if out := scrape(); seriesValue(out, authReloadSeriesName("file", "poll", "success")) != 0 || seriesValue(out, "nervebus_auth_entries") != 1 {
		t.Fatalf("startup must not count and series must be pre-emitted:\n%s", out)
	}
	writeEntries(t, path, agentEntry("tok-a", "team", "a"), agentEntry("tok-b", "team", "b"))
	reloadAuth(store, src, "poll", func() kicks { return kicks{} })
	reloadAuth(store, src, "poll", func() kicks { return kicks{} }) // nothing new
	out := scrape()
	if got := seriesValue(out, authReloadSeriesName("file", "poll", "success")); got != 1 {
		t.Fatalf("success=%d, want 1 (the no-op reload must not count):\n%s", got, out)
	}
	if seriesValue(out, "nervebus_auth_entries") != 2 {
		t.Fatalf("entries gauge:\n%s", out)
	}
	if err := os.WriteFile(path, []byte(`[{"token":"tok-x","role":"root"}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	reloadAuth(store, src, "sighup", func() kicks { return kicks{} })
	reloadAuth(store, src, "sighup", func() kicks { return kicks{} })
	out = scrape()
	if got := seriesValue(out, authReloadSeriesName("file", "sighup", "failure")); got != 2 {
		t.Fatalf("failure=%d, want one per attempt:\n%s", got, out)
	}
	if seriesValue(out, "nervebus_auth_entries") != 2 {
		t.Fatalf("a failed reload changed the gauge:\n%s", out)
	}
	var off strings.Builder
	writeAuthMetrics(&off, NewDisabledAuth())
	if seriesValue(off.String(), "nervebus_auth_entries") != 0 {
		t.Fatalf("disabled auth must report 0:\n%s", off.String())
	}
	if strings.Contains(out, "team") || strings.Contains(out, "tok-") {
		t.Fatalf("a metric label carries identity or token material:\n%s", out)
	}
}

// TestKVAdminMetrics: an admin change counts once as kv/admin/success, and the admin and
// enroll routes appear in the existing RED series without a duplicate counter.
func TestKVAdminMetrics(t *testing.T) {
	s := startKVStack(t, "team-a")
	scrape := func() string {
		code, raw, _ := s.call(t, http.MethodGet, "/metrics", tokObs, "")
		if code != http.StatusOK {
			t.Fatalf("/metrics = %d", code)
		}
		return string(raw)
	}
	before := scrape()
	if seriesValue(before, authReloadSeriesName("kv", "admin", "success")) != 0 {
		t.Fatalf("seed must not count as a reload:\n%s", before)
	}
	s.call(t, http.MethodPost, "/api/admin/entries", tokAdmin, `{"role":"observer","name":"metrics-obs","allowed_teams":["*"],"allowed_workspaces":["*"]}`)
	s.call(t, http.MethodGet, "/api/admin/entries", tokAdmin, "")
	s.call(t, http.MethodPost, "/api/enroll", "nb_enr_bogus", "")
	code, _ := s.mustCode(t, RoleAgent, "metered", "team-a", "ws")
	s.call(t, http.MethodPost, "/api/enroll", code, "")
	out := scrape()
	if got := seriesValue(out, authReloadSeriesName("kv", "admin", "success")); got != 2 {
		t.Fatalf("kv/admin/success=%d, want 2 (one added entry, one redeemed enrollment):\n%s", got, out)
	}
	if got := seriesValue(out, authReloadSeriesName("kv", "admin", "failure")); got != -1 {
		t.Fatalf("an admin refusal is an HTTP outcome, not a reload failure:\n%s", out)
	}
	for _, want := range []string{
		`nervebus_http_requests_total{route="POST /api/admin/entries",code="201"}`,
		`nervebus_http_requests_total{route="GET /api/admin/entries",code="200"}`,
		`nervebus_http_requests_total{route="POST /api/enroll",code="401"}`,
		`nervebus_http_requests_total{route="POST /api/enroll",code="201"}`,
	} {
		if seriesValue(out, want) < 1 {
			t.Errorf("missing RED series %s", want)
		}
	}
	if strings.Contains(out, "admin_requests") || strings.Contains(out, "enroll_total") {
		t.Fatalf("a duplicate admin/enroll counter exists:\n%s", out)
	}
	if want := s.srv.auth.tokenCount(); seriesValue(out, "nervebus_auth_entries") != want {
		t.Fatalf("entries gauge != %d:\n%s", want, out)
	}
}

func TestDeliveryIndexMetrics(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_000, 0)
	x := newDeliveryIndex(2, time.Hour)
	x.now = func() time.Time { return now }
	for _, id := range []string{"e1", "e2", "e3"} {
		x.add(&deliveryRec{id: id, kind: 'q'})
	}
	if x.size() != 2 || x.evictions(evictCapacity) != 1 || x.evictions(evictTTL) != 0 {
		t.Fatalf("after overflow: size=%d cap=%d ttl=%d", x.size(), x.evictions(evictCapacity), x.evictions(evictTTL))
	}
	now = now.Add(2 * time.Hour)
	var scan strings.Builder
	writeDeliveryMetrics(&scan, x)
	if x.size() != 2 || x.evictions(evictTTL) != 0 {
		t.Fatal("a scrape must not sweep or change the index")
	}
	if _, ok := x.lookup("e2"); ok {
		t.Fatal("expired record served")
	}
	if x.evictions(evictTTL) != 1 || x.size() != 1 {
		t.Fatalf("ttl eviction: size=%d ttl=%d", x.size(), x.evictions(evictTTL))
	}
	// The ring slot of a record already dropped by TTL is reused without counting a capacity eviction.
	x.add(&deliveryRec{id: "e4", kind: 'q'})
	x.add(&deliveryRec{id: "e5", kind: 'q'})
	if got := x.evictions(evictCapacity); got != 2 {
		t.Fatalf("capacity evictions=%d, want only real deletions (2)", got)
	}
	var out, none strings.Builder
	writeDeliveryMetrics(&out, x)
	writeDeliveryMetrics(&none, nil)
	if seriesValue(out.String(), `nervebus_delivery_index_evictions_total{reason="ttl"}`) != 1 || seriesValue(none.String(), "nervebus_delivery_index_entries") != 0 ||
		seriesValue(none.String(), `nervebus_delivery_index_evictions_total{reason="capacity"}`) != 0 {
		t.Fatalf("export:\n%s\n%s", out.String(), none.String())
	}
}

func TestSessionKickKinds(t *testing.T) {
	t.Parallel()
	s := &Server{auth: newAuthStore(map[string]Principal{
		"tok-keep": {Token: "tok-keep", Name: "keep", Team: "t", Role: RoleAgent},
		"tok-gone": {Token: "tok-gone", Name: "gone", Team: "t", Role: RoleAgent},
	})}
	var hubKicks, sseKicks int
	track := func(tok, kind string, n *int) {
		t.Cleanup(s.trackAuthSession(&Principal{Token: tok, Name: strings.TrimPrefix(tok, "tok-"), Team: "t", Role: RoleAgent}, kind, func() { *n++ }))
	}
	track("tok-gone", sessionHub, &hubKicks)
	track("tok-gone", sessionSSE, &sseKicks)
	track("tok-keep", sessionSSE, new(int))
	cur := *s.auth.tokens.Load()
	delete(cur, "tok-gone")
	s.auth.tokens.Store(&cur)
	if got := s.applyAuthReload(); got != (kicks{hub: 1, sse: 1}) || hubKicks != 1 || sseKicks != 1 {
		t.Fatalf("kicks=%+v hub=%d sse=%d", got, hubKicks, sseKicks)
	}
}

// TestStartupLogFormats starts the real binary: both formats report the bound address in the
// bridge.listening record, and a bad value exits non-zero before anything listens.
func TestStartupLogFormats(t *testing.T) {
	natsURL := testutil.StartNATS(t)
	for _, format := range []string{"text", "json"} {
		p := testutil.StartBridge(t, "-nats", natsURL, "-hub-ledger", filepath.Join(t.TempDir(), "hub.log"), "-log-format", format, "-log-level", "debug")
		resp, err := http.Get("http://" + p.Addr + "/healthz")
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: healthz: %v", format, err)
		}
		_ = resp.Body.Close()
	}
	bin := testutil.BridgeBinary(t)
	firstJSONRecord(t, bin, natsURL)
	for _, args := range [][]string{{"-log-level", "trace"}, {"-log-format", "yaml"}} {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		cmd := exec.CommandContext(ctx, bin, append([]string{"-addr", "127.0.0.1:0", "-hub-ledger", filepath.Join(t.TempDir(), "x.log")}, args...)...)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		err := cmd.Run()
		cancel()
		var ee *exec.ExitError
		if !errors.As(err, &ee) || ee.ExitCode() == 0 || strings.Contains(stderr.String(), "bridge.listening") || !strings.Contains(stderr.String(), args[0]) {
			t.Fatalf("%v: err=%v stderr=%s", args, err, stderr.String())
		}
	}
}

// firstJSONRecord starts the binary with -log-format json and checks that the listening
// record is a valid JSON object with the common fields, so a format flag that is parsed but
// not applied cannot pass.
func firstJSONRecord(t *testing.T, bin, natsURL string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "-addr", "127.0.0.1:0", "-nats", natsURL, "-hub-ledger", filepath.Join(t.TempDir(), "j.log"), "-log-format", "json")
	pipe, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { cancel(); _ = cmd.Wait() }()
	sc := bufio.NewScanner(pipe)
	for sc.Scan() {
		if !strings.Contains(sc.Text(), "bridge.listening") {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal(sc.Bytes(), &rec); err != nil {
			t.Fatalf("listening record is not JSON: %q", sc.Text())
		}
		if rec["msg"] != "bridge.listening" || rec["service"] != "bus-bridge" || rec["addr"] == "" || rec["level"] != "INFO" {
			t.Fatalf("listening record: %v", rec)
		}
		return
	}
	t.Fatal("bridge never logged bridge.listening")
}
