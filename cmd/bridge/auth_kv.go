package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/gucliti/nervebus/internal/authfile"
)

const (
	authBucket = "MSGBUS_AUTH"
	authKey    = "auth.entries"

	// kvResyncInterval is the backstop for an update the watcher missed without noticing.
	// A watcher that closes is re-opened and followed at once by a full read, so a dropped
	// connection does not wait for this interval.
	kvResyncInterval = 120 * time.Second
	authKVTimeout    = 5 * time.Second
	// kvWatchBackoffMax caps the pause before re-opening a watcher that fails or closes at once.
	kvWatchBackoffMax = 5 * time.Second
)

var (
	// errAuthConflict means another writer changed the document first (HTTP 409).
	errAuthConflict = errors.New("auth document changed concurrently; retry")
	// errAuthUnavailable means the KV could not be read or written (HTTP 503).
	errAuthUnavailable = errors.New("auth store unavailable")
)

// invalidDocError carries a validation failure of a proposed document (HTTP 400).
type invalidDocError struct{ err error }

func (e *invalidDocError) Error() string { return e.err.Error() }
func (e *invalidDocError) Unwrap() error { return e.err }

// ensureAuthKV creates the auth bucket. History keeps a few revisions so an operator can
// inspect or restore a previous document with the NATS tools.
func ensureAuthKV(ctx context.Context, js jetstream.JetStream) (jetstream.KeyValue, error) {
	return js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:      authBucket,
		Description: "Bridge principals and pending enrollments (single-key document)",
		Storage:     jetstream.FileStorage,
		History:     10,
	})
}

// bootstrapAuthKV returns the document the bridge starts from. The local sources seed the
// KV only while the key does not exist, and kv.Create has one winner when replicas race; an
// existing key always wins and the local files are ignored.
func bootstrapAuthKV(ctx context.Context, kv jetstream.KeyValue, src authSource) (*authfile.Document, uint64, error) {
	if doc, rev, err := readAuthDoc(ctx, kv); err == nil {
		if !src.empty() {
			bridgeLog().Info("auth.kv_seed_ignored", "bucket", authBucket, "source", src.String())
		}
		return doc, rev, nil
	} else if !errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, 0, err
	}
	if src.empty() {
		return nil, 0, fmt.Errorf("auth KV %s is empty: seed it with -auth-file or -auth-dir holding at least one admin", authBucket)
	}
	snap, err := authfile.Load(src.file, src.dir)
	if err != nil {
		return nil, 0, fmt.Errorf("seed auth KV: %w", err)
	}
	doc := &authfile.Document{Version: authfile.DocVersion, Entries: snap.Entries, Enrollments: []authfile.Enrollment{}}
	if err := doc.Validate(); err != nil {
		return nil, 0, fmt.Errorf("seed auth KV from %s: %w", src, err)
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, 0, err
	}
	_, err = kv.Create(ctx, authKey, raw)
	switch {
	case err == nil:
		bridgeLog().Info("auth.kv_seeded", "bucket", authBucket, "source", src.String(), "entries", len(doc.Entries))
	case errors.Is(err, jetstream.ErrKeyExists):
		bridgeLog().Info("auth.kv_seed_adopted", "bucket", authBucket, "source", src.String())
	default:
		return nil, 0, fmt.Errorf("seed auth KV: %w", err)
	}
	return readAuthDoc(ctx, kv)
}

func readAuthDoc(ctx context.Context, kv jetstream.KeyValue) (*authfile.Document, uint64, error) {
	entry, err := kv.Get(ctx, authKey)
	if err != nil {
		return nil, 0, err
	}
	doc, err := authfile.ParseDocument(entry.Value())
	if err != nil {
		return nil, 0, err
	}
	return doc, entry.Revision(), nil
}

// kvAuth keeps one replica's AuthStore in step with the shared KV document and is the only
// writer of that document.
type kvAuth struct {
	kv      jetstream.KeyValue
	auth    *AuthStore
	onApply func() kicks // ends sessions whose principal changed; may be nil

	mu         sync.Mutex
	appliedRev uint64
	health     kvHealth
	syncs      atomic.Int64 // completed resync attempts, for tests
}

// kvHealth holds the outcome of the newest KV operation. An operation takes a ticket when it
// starts and reports with it, so a slow operation that began before a newer one cannot undo
// the newer outcome: a read that started before an outage must not mark the KV healthy again.
// The zero value is healthy.
type kvHealth struct {
	mu     sync.Mutex
	issued uint64 // last ticket handed out
	latest uint64 // ticket of the outcome that down reflects
	down   atomic.Bool
}

// begin numbers an operation in the order it starts.
func (h *kvHealth) begin() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.issued++
	return h.issued
}

// report records the outcome of the operation holding ticket. It returns whether the KV was
// healthy before and whether the outcome counted; one from an older operation than the
// recorded one is dropped.
func (h *kvHealth) report(ticket uint64, ok bool) (was, recorded bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if ticket < h.latest {
		return !h.down.Load(), false
	}
	was = !h.down.Load()
	h.latest = ticket
	h.down.Store(!ok)
	return was, true
}

func newKVAuth(kv jetstream.KeyValue, auth *AuthStore, onApply func() kicks) *kvAuth {
	auth.source = authSourceKV
	return &kvAuth{kv: kv, auth: auth, onApply: onApply}
}

// Healthy reports whether the newest KV read or write succeeded.
func (k *kvAuth) Healthy() bool { return !k.health.down.Load() }

// apply makes a validated document the active one unless a newer revision already is.
// Only entry changes touch the AuthStore, so enrollment churn never ends a session.
func (k *kvAuth) apply(doc *authfile.Document, rev uint64, trigger string) {
	k.mu.Lock()
	if rev <= k.appliedRev {
		k.mu.Unlock()
		return
	}
	k.appliedRev = rev
	diff, unchanged := k.auth.ReplaceEntries(doc.Entries)
	k.mu.Unlock()
	if unchanged {
		return
	}
	var kicked kicks
	if k.onApply != nil {
		kicked = k.onApply()
	}
	if trigger != "startup" {
		k.auth.countReload(authSourceKV, trigger, true)
	}
	logAuthAudit("kv:"+authBucket, trigger, k.auth.tokenCount(), diff, kicked)
}

// kvAuthWhenEnabled starts the KV auth source when enabled and returns nil otherwise.
func kvAuthWhenEnabled(enabled bool, ctx context.Context, js jetstream.JetStream, auth *AuthStore, src authSource, onApply func() kicks) (*kvAuth, error) {
	if !enabled {
		return nil, nil
	}
	return startKVAuth(ctx, js, auth, src, onApply)
}

// startKVAuth seeds or reads the auth KV, makes it the active principal set and starts
// following it. It fails when the final document has no admin, so a bridge never starts
// without a way to manage itself.
func startKVAuth(ctx context.Context, js jetstream.JetStream, auth *AuthStore, src authSource, onApply func() kicks) (*kvAuth, error) {
	bctx, cancel := context.WithTimeout(ctx, 3*authKVTimeout)
	defer cancel()
	kv, err := ensureAuthKV(bctx, js)
	if err != nil {
		return nil, fmt.Errorf("ensure auth bucket: %w", err)
	}
	doc, rev, err := bootstrapAuthKV(bctx, kv, src)
	if err != nil {
		return nil, err
	}
	k := newKVAuth(kv, auth, onApply)
	k.apply(doc, rev, "startup")
	bridgeLog().Info("auth.enabled", "source", authSourceKV, "bucket", authBucket, "tokens", auth.tokenCount(), "admins", doc.CountRole(authfile.RoleAdmin))
	k.Run(ctx, kvResyncInterval)
	return k, nil
}

// Mutate applies fn to a fresh copy of the document and commits it with a revision CAS. fn
// errors pass through; a failed validation is an *invalidDocError. A lost race is retried
// up to attempts times before it surfaces as errAuthConflict.
func (k *kvAuth) Mutate(ctx context.Context, attempts int, fn func(*authfile.Document) error) (*authfile.Document, error) {
	for range attempts {
		doc, err := k.commitOnce(ctx, fn)
		if !errors.Is(err, errAuthConflict) {
			return doc, err
		}
	}
	return nil, errAuthConflict
}

func (k *kvAuth) commitOnce(ctx context.Context, fn func(*authfile.Document) error) (*authfile.Document, error) {
	ctx, cancel := context.WithTimeout(ctx, authKVTimeout)
	defer cancel()
	ticket := k.health.begin()
	cur, rev, err := readAuthDoc(ctx, k.kv)
	if err != nil {
		k.health.report(ticket, false)
		return nil, fmt.Errorf("%w: %w", errAuthUnavailable, err)
	}
	k.health.report(ticket, true)
	next := cur.Clone()
	if err := fn(next); err != nil {
		return nil, err
	}
	if err := next.Validate(); err != nil {
		return nil, &invalidDocError{err}
	}
	raw, err := json.Marshal(next)
	if err != nil {
		return nil, err
	}
	newRev, err := k.kv.Update(ctx, authKey, raw, rev)
	switch {
	case errors.Is(err, jetstream.ErrKeyRevisionMismatch):
		return nil, errAuthConflict
	case err != nil:
		k.health.report(ticket, false)
		return nil, fmt.Errorf("%w: %w", errAuthUnavailable, err)
	}
	k.apply(next, newRev, "admin")
	return next, nil
}

// Read returns the current document straight from the KV.
func (k *kvAuth) Read(ctx context.Context) (*authfile.Document, error) {
	ctx, cancel := context.WithTimeout(ctx, authKVTimeout)
	defer cancel()
	ticket := k.health.begin()
	doc, _, err := readAuthDoc(ctx, k.kv)
	if err != nil {
		k.health.report(ticket, false)
		return nil, fmt.Errorf("%w: %w", errAuthUnavailable, err)
	}
	k.health.report(ticket, true)
	return doc, nil
}

// resync reads the document and applies it. A failure keeps the last-known-good entries
// serving the data plane and only marks the control plane unavailable.
func (k *kvAuth) resync(ctx context.Context, trigger string) {
	defer k.syncs.Add(1)
	rctx, cancel := context.WithTimeout(ctx, authKVTimeout)
	defer cancel()
	ticket := k.health.begin()
	doc, rev, err := readAuthDoc(rctx, k.kv)
	if err != nil {
		if ctx.Err() == nil {
			k.auth.countReload(authSourceKV, trigger, false)
			if was, recorded := k.health.report(ticket, false); recorded && was {
				bridgeLog().Warn("auth.kv_unavailable", "kept", "last_known_good", errAttr(err))
			}
		}
		return
	}
	if was, recorded := k.health.report(ticket, true); recorded && !was {
		bridgeLog().Info("auth.kv_available")
	}
	k.apply(doc, rev, trigger)
}

// kvWatch follows the auth key with a watcher and re-opens it when it ends: a watcher that
// closes is re-opened at once and followed by a full read (updates between the two were
// missed), and one that fails or closes right after opening is retried with a growing pause.
type kvWatch struct {
	k       *kvAuth
	w       jetstream.KeyWatcher
	updates <-chan jetstream.KeyValueEntry
	opened  time.Time
	backoff time.Duration
	retry   <-chan time.Time
	reopen  bool // the last watcher ended: read the document once the next one is open
}

// pause schedules the next open attempt after a doubled pause (100ms up to kvWatchBackoffMax).
func (kw *kvWatch) pause() {
	kw.backoff = min(max(kw.backoff*2, 100*time.Millisecond), kvWatchBackoffMax)
	kw.retry = time.After(kw.backoff)
}

// ensure opens the watcher unless one is open or a retry pause is pending.
func (kw *kvWatch) ensure(ctx context.Context) {
	if kw.w != nil || kw.retry != nil {
		return
	}
	nw, err := kw.k.kv.Watch(ctx, authKey, jetstream.UpdatesOnly())
	if err != nil {
		kw.pause()
		return
	}
	kw.w, kw.updates, kw.opened = nw, nw.Updates(), time.Now()
	if kw.reopen {
		kw.reopen = false
		kw.k.resync(ctx, "watch")
	}
}

// ended handles a closed update channel.
func (kw *kvWatch) ended() {
	kw.w, kw.updates, kw.reopen = nil, nil, true
	if time.Since(kw.opened) < time.Second {
		kw.pause() // closed right after opening: do not spin
	} else {
		kw.backoff = 0
	}
}

func (kw *kvWatch) stop() {
	if kw.w != nil {
		_ = kw.w.Stop()
	}
}

// Run follows the KV until ctx ends: a watcher gives prompt updates, a periodic full read
// repairs anything the watcher missed without noticing, and SIGHUP forces a full read
// (so a reload signal never kills the process, as the Go default would).
func (k *kvAuth) Run(ctx context.Context, resync time.Duration) <-chan struct{} {
	done := make(chan struct{})
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	go func() {
		defer close(done)
		defer signal.Stop(hup)
		tick := time.NewTicker(resync)
		defer tick.Stop()
		kw := &kvWatch{k: k}
		defer kw.stop()
		for {
			kw.ensure(ctx)
			select {
			case <-ctx.Done():
				return
			case e, ok := <-kw.updates:
				if !ok {
					kw.ended()
				} else if e != nil {
					kw.backoff = 0
					k.resync(ctx, "watch")
				}
			case <-kw.retry:
				kw.retry = nil
			case <-hup:
				k.resync(ctx, "sighup")
			case <-tick.C:
				k.resync(ctx, "resync")
			}
		}
	}()
	return done
}
