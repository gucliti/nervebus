package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gucliti/nervebus/internal/authfile"
	"github.com/gucliti/nervebus/internal/testutil"
)

func TestNoAuthLoopbackGate(t *testing.T) {
	t.Parallel()
	for _, addr := range []string{"127.0.0.1:8081", "localhost:8081", "LocalHost:8081", "[::1]:8081", "127.5.5.5:1"} {
		if err := checkNoAuthBind(addr); err != nil {
			t.Fatalf("%s must be allowed: %v", addr, err)
		}
	}
	for _, addr := range []string{":8081", "0.0.0.0:8081", "[::]:8081", "192.168.1.5:8081", "10.0.0.1:1", "example.com:80", "8081", ""} {
		if err := checkNoAuthBind(addr); err == nil {
			t.Fatalf("%q must be refused without token auth", addr)
		}
	}
}

func writeEntries(t *testing.T, path string, entries ...authfile.Entry) {
	t.Helper()
	if err := authfile.Write(path, entries); err != nil {
		t.Fatal(err)
	}
}

func agentEntry(token, team, name string) authfile.Entry {
	return authfile.Entry{Token: token, Team: team, Name: name, AllowedWorkspaces: []string{"ws"}, Role: RoleAgent}
}

// endSignal drains the stream in one goroutine and closes the channel when it ends. Use it
// instead of calling streamEnds twice on one stream, which would read it concurrently.
func endSignal(s *hubStream) <-chan struct{} {
	ch := make(chan struct{})
	go func() {
		defer close(ch)
		for {
			if _, err := s.st.Next(); err != nil {
				return
			}
		}
	}()
	return ch
}

func endsWithin(ch <-chan struct{}, d time.Duration) bool {
	select {
	case <-ch:
		return true
	case <-time.After(d):
		return false
	}
}

func tokenValid(a *AuthStore, tok string) bool {
	r := httptest.NewRequest(http.MethodGet, "/api/whoami", nil)
	r.Header.Set("Authorization", "Bearer "+tok)
	_, ok := a.Authenticate(r)
	return ok
}

// TestAuthDirFailClosed: one bad file, or an identity clash across files, rejects the
// whole directory batch and the last-known-good tokens stay active.
func TestAuthDirFailClosed(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writeEntries(t, filepath.Join(dir, "10-a.json"), agentEntry("tok-a", "team", "a"))
	src := authSource{dir: dir}
	store, err := LoadAuthSources(src)
	if err != nil {
		t.Fatal(err)
	}
	extra := filepath.Join(dir, "20-b.json")
	if err := os.WriteFile(extra, []byte("{broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Reload(src); err == nil {
		t.Fatal("a corrupt file must reject the batch")
	}
	writeEntries(t, extra, agentEntry("tok-b", "team", "a")) // same (team, ws, name) as tok-a
	if _, _, err := store.Reload(src); err == nil || !strings.Contains(err.Error(), "already defined") {
		t.Fatalf("identity clash across files: %v", err)
	}
	if !tokenValid(store, "tok-a") || tokenValid(store, "tok-b") {
		t.Fatal("a rejected batch must keep exactly the previous tokens")
	}
	writeEntries(t, extra, agentEntry("tok-b", "team", "b"))
	diff, unchanged, err := store.Reload(src)
	if err != nil || unchanged || len(diff.Added) != 1 || diff.Added[0] != "agent:team/b" {
		t.Fatalf("good batch: diff=%+v unchanged=%v err=%v", diff, unchanged, err)
	}
	if _, unchanged, _ := store.Reload(src); !unchanged {
		t.Fatal("identical content must report unchanged")
	}
}

// TestAuthPollHotReload: with no signal at all, the poller admits a new agent, ends exactly
// the removed agent's stream, survives a bad file, and stops with its context.
func TestAuthPollHotReload(t *testing.T) {
	t.Parallel()
	tokens, agents := makeHubTokens([]string{"team-a"}, 2)
	st := startHubTest(t, hubTestOpts{tokens: tokens, agents: agents, durable: "auth-poll"})
	dir := t.TempDir()
	base, extra := filepath.Join(dir, "10-base.json"), filepath.Join(dir, "20-extra.json")
	op := authfile.Entry(tokens["tok-op"])
	a0, a1 := authfile.Entry(tokens[agents[0].token]), authfile.Entry(tokens[agents[1].token])
	writeEntries(t, base, op, a0, a1)
	src := authSource{dir: dir}
	store, err := LoadAuthSources(src)
	if err != nil {
		t.Fatal(err)
	}
	st.srv.auth = store
	s0 := openHubStream(t, st.ts.URL, agents[0].token)
	s1 := openHubStream(t, st.ts.URL, agents[1].token)
	end0, end1 := endSignal(s0), endSignal(s1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := startAuthReloader(ctx, store, src, 30*time.Millisecond, st.srv.applyAuthReload)

	// Admit a new agent: no restart, and the running streams stay up.
	writeEntries(t, extra, agentEntry("tok-new", "team-a", "newcomer"))
	testutil.WaitUntil(t, 5*time.Second, "new token admitted by the poller", func() bool { return tokenValid(store, "tok-new") })
	if endsWithin(end0, 200*time.Millisecond) || endsWithin(end1, 200*time.Millisecond) {
		t.Fatal("admitting an agent ended an unchanged stream")
	}

	// A bad file in between (its effect is pinned by TestAuthReloaderLoop) does not stop a
	// later good file from being picked up.
	if err := os.WriteFile(extra, []byte("{broken"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Remove the second agent: only its stream ends.
	writeEntries(t, base, op, a0)
	writeEntries(t, extra, agentEntry("tok-new", "team-a", "newcomer"))
	testutil.WaitUntil(t, 5*time.Second, "removed token revoked", func() bool { return !tokenValid(store, agents[1].token) })
	if !endsWithin(end1, 3*time.Second) {
		t.Fatal("the removed agent's stream stayed open")
	}
	if endsWithin(end0, 200*time.Millisecond) {
		t.Fatal("the remaining agent's stream was ended")
	}

	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("the reloader goroutine outlived its context")
	}
}

// TestAuthReloaderLoop drives the reload loop on a fake clock: a nil tick never polls, a
// hup reloads, a broken file keeps the last good tokens and a later good file is applied.
// synctest.Wait returns only once the loop is blocked again, so no assertion races a poll.
func TestAuthReloaderLoop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "auth.json")
		writeEntries(t, path, agentEntry("tok-a", "team", "a"))
		src := authSource{file: path}
		store, err := LoadAuthSources(src)
		if err != nil {
			t.Fatal(err)
		}
		run := func(tick <-chan time.Time, hup <-chan os.Signal) func() {
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() {
				defer close(done)
				runAuthReloader(ctx, store, src, authfile.Signature(src.file, src.dir), hup, tick, func() kicks { return kicks{} })
			}()
			return func() { cancel(); <-done }
		}

		hup := make(chan os.Signal, 1)
		stop := run(nil, hup)
		writeEntries(t, path, agentEntry("tok-a", "team", "a"), agentEntry("tok-b", "team", "b"))
		time.Sleep(time.Hour)
		synctest.Wait()
		if tokenValid(store, "tok-b") {
			t.Fatal("a nil tick must not poll")
		}
		hup <- syscall.SIGHUP
		synctest.Wait()
		if !tokenValid(store, "tok-b") {
			t.Fatal("hup did not reload")
		}
		stop()

		ticker := time.NewTicker(30 * time.Millisecond)
		defer ticker.Stop()
		stop = run(ticker.C, nil)
		defer stop()
		if err := os.WriteFile(path, []byte("{broken"), 0o600); err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		if !tokenValid(store, "tok-a") || !tokenValid(store, "tok-b") {
			t.Fatal("a bad file changed the active tokens")
		}
		writeEntries(t, path, agentEntry("tok-c", "team", "c"))
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		if !tokenValid(store, "tok-c") || tokenValid(store, "tok-a") {
			t.Fatal("a good file after a bad one was not applied")
		}
	})
}

// TestAuthSighupOnly: with interval 0 a real SIGHUP applies the change.
func TestAuthSighupOnly(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "auth.json")
	writeEntries(t, path, agentEntry("tok-a", "team", "a"))
	src := authSource{file: path}
	store, err := LoadAuthSources(src)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := startAuthReloader(ctx, store, src, 0, func() kicks { return kicks{} })
	defer func() {
		cancel()
		<-done
	}()
	writeEntries(t, path, agentEntry("tok-a", "team", "a"), agentEntry("tok-b", "team", "b"))
	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	testutil.WaitUntil(t, 5*time.Second, "SIGHUP reload", func() bool { return tokenValid(store, "tok-b") })
}

// TestAuthAuditNoToken captures the reload log (global writer, so not parallel) and checks
// that it names identities and counts but never a token or a token prefix.
func TestAuthAuditNoToken(t *testing.T) {
	var buf bytes.Buffer
	useBridgeLog(t, &buf, logFormatText, "debug")

	const secretA, secretB, secretC = "nb_SECRET_aaaaaaaaaaaaaaaa", "nb_SECRET_bbbbbbbbbbbbbbbb", "nb_SECRET_cccccccccccccccc"
	path := filepath.Join(t.TempDir(), "auth.json")
	writeEntries(t, path, agentEntry(secretA, "team", "keep"), agentEntry(secretB, "team", "drop"))
	src := authSource{file: path}
	store, err := LoadAuthSources(src)
	if err != nil {
		t.Fatal(err)
	}
	writeEntries(t, path, agentEntry(secretA, "team", "keep"), agentEntry(secretC, "team", "fresh"))
	if !reloadAuth(store, src, "poll", func() kicks { return kicks{hub: 1} }) {
		t.Fatal("reload failed")
	}
	if err := os.WriteFile(path, []byte(`[{"token":"`+secretB+`","role":"root"}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	if reloadAuth(store, src, "poll", func() kicks { return kicks{} }) {
		t.Fatal("an invalid entry must fail the reload")
	}
	out := buf.String()
	for _, want := range []string{"msg=auth.reloaded", "trigger=poll", "tokens=2", "added=1", "removed=1", "kicked=1", "kicked_hub=1", "kicked_sse=0", "agent:team/fresh", "agent:team/drop", "msg=auth.reload_failed"} {
		if !strings.Contains(out, want) {
			t.Fatalf("audit log lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "SECRET") || strings.Contains(out, "nb_") {
		t.Fatalf("log leaks token material:\n%s", out)
	}
}

func TestAuthAuditCaps(t *testing.T) {
	var ids []string
	for i := 0; i < auditListMax+5; i++ {
		ids = append(ids, "agent:t/n")
	}
	if got := capAuditList(ids); !strings.HasSuffix(got, ",+5 more") || strings.Count(got, "agent:t/n") != auditListMax {
		t.Fatalf("list cap: %s", got)
	}
	var buf bytes.Buffer
	useBridgeLog(t, &buf, logFormatText, "info")
	logAuthAudit("f", "sighup", 7, authfile.Diff{Added: ids}, kicks{})
	if !strings.Contains(buf.String(), "added=25") {
		t.Fatalf("audit line: %s", buf.String())
	}
}
