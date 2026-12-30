package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/gucliti/nervebus/internal/authfile"
)

const (
	defaultAuthReloadInterval = 10 * time.Second
	auditListMax              = 20 // identities named per category in one audit line
)

// checkNoAuthBind refuses to run without tokens on anything but a loopback address: with
// no auth every client is an operator, so the listener must not be reachable off-host.
// An address that cannot be parsed is refused too.
func checkNoAuthBind(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("running without token auth requires a loopback -addr, got unparseable %q: %w", addr, err)
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return nil
	}
	return fmt.Errorf("running without token auth (-no-auth, or no -auth-file/-auth-dir) requires a loopback -addr (127.0.0.1, ::1 or localhost), got %q; configure -auth-file or -auth-dir to listen on other addresses", addr)
}

// startAuthReloader re-reads the auth sources on SIGHUP and, when interval > 0, whenever
// their stat signature moves and the content hash then differs. onReloaded runs after each
// applied reload and returns how many sessions it ended. The goroutine exits with ctx; the
// returned channel closes once it has.
func startAuthReloader(ctx context.Context, auth *AuthStore, src authSource, interval time.Duration, onReloaded func() kicks) <-chan struct{} {
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	done := make(chan struct{})
	sig := authfile.Signature(src.file, src.dir)
	go func() {
		defer close(done)
		defer signal.Stop(hup)
		var tick <-chan time.Time
		if interval > 0 {
			t := time.NewTicker(interval)
			defer t.Stop()
			tick = t.C
		}
		runAuthReloader(ctx, auth, src, sig, hup, tick, onReloaded)
	}()
	return done
}

// runAuthReloader is the reload loop: a hup reloads unconditionally, a tick reloads only when
// the stat signature moved from sig. A nil tick never polls. It returns when ctx ends.
func runAuthReloader(ctx context.Context, auth *AuthStore, src authSource, sig string, hup <-chan os.Signal, tick <-chan time.Time, onReloaded func() kicks) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-hup:
			sig = authfile.Signature(src.file, src.dir)
			reloadAuth(auth, src, "sighup", onReloaded)
		case <-tick:
			// A failed reload is not retried until the sources change again, so a
			// broken file is reported once rather than every tick.
			if cur := authfile.Signature(src.file, src.dir); cur != sig {
				sig = cur
				reloadAuth(auth, src, "poll", onReloaded)
			}
		}
	}
}

// reloadAuth swaps in the auth sources and then runs onReloaded. Sources that fail to
// load as a batch keep the last-known-good tokens and end no connection.
func reloadAuth(auth *AuthStore, src authSource, trigger string, onReloaded func() kicks) bool {
	diff, unchanged, err := auth.Reload(src)
	if err != nil {
		auth.countReload(authSourceFile, trigger, false)
		bridgeLog().Error("auth.reload_failed", "source", src.String(), "trigger", trigger, "kept", "last_known_good", errAttr(err))
		return false
	}
	if unchanged {
		return true
	}
	auth.countReload(authSourceFile, trigger, true)
	logAuthAudit(src.String(), trigger, auth.tokenCount(), diff, onReloaded())
	return true
}

// logAuthAudit records one applied reload. It names identities (agent:team/name) and
// counts only; token values never reach it.
func logAuthAudit(src, trigger string, tokens int, d authfile.Diff, k kicks) {
	attrs := []any{
		"source", src, "trigger", trigger, "tokens", tokens,
		"added", len(d.Added), "removed", len(d.Removed), "changed", len(d.Changed),
		"kicked", k.total(), "kicked_hub", k.hub, "kicked_sse", k.sse,
	}
	for _, c := range []struct {
		key string
		ids []string
	}{{"added_ids", d.Added}, {"removed_ids", d.Removed}, {"changed_ids", d.Changed}} {
		if len(c.ids) > 0 {
			attrs = append(attrs, c.key, capAuditList(c.ids))
		}
	}
	bridgeLog().Info("auth.reloaded", attrs...)
}

// capAuditList joins at most auditListMax identities and counts the rest.
func capAuditList(ids []string) string {
	shown := ids
	if len(shown) > auditListMax {
		shown = shown[:auditListMax]
	}
	out := strings.Join(shown, ",")
	if extra := len(ids) - len(shown); extra > 0 {
		out += fmt.Sprintf(",+%d more", extra)
	}
	return out
}
