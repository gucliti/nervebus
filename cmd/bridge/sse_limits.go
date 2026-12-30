package main

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	// defaultOrderedConsumerInactiveTTL is 2x the ordered consumers' pull expiry
	// (orderedPullExpiry), so an idle but live ordered consumer is never reaped between pulls
	// while a leaked one disappears within three minutes.
	defaultOrderedConsumerInactiveTTL = 180 * time.Second
	// orderedPullExpiry and orderedPullHeartbeat shape the Board reader's long pull: the
	// request is renewed every expiry and the server heartbeats every heartbeat when idle.
	orderedPullExpiry         = 90 * time.Second
	orderedPullHeartbeat      = 30 * time.Second
	defaultMaxSSEPerPrincipal = 16
	// defaultBodySlots bounds concurrent body reads per principal so slow
	// POSTs cannot pin unlimited connections; generous so normal clients never see it.
	defaultBodySlots             = 64
	orderedConsumerDeleteTimeout = 2 * time.Second
	noAuthSSEBucket              = "__no_auth__"
)

// sseState configures ordered-consumer lifetime and the per-principal SSE cap.
// The zero value is usable: defaults apply for unset fields.
type sseState struct {
	// maxPerPrincipal is the Board connection cap (0 = default 16, <0 = unlimited).
	maxPerPrincipal int
	inactiveTTL     time.Duration // 0 = defaultOrderedConsumerInactiveTTL
	writeTimeout    time.Duration // per-write deadline for a stream client; 0 = 15s

	slots keyedLimiter
	// shared is the one shared Board reader/fanout for this bridge.
	shared     atomic.Pointer[sseShared]
	sharedOnce sync.Once
}

// keyedLimiter counts in-flight holders per key. The zero value is ready to use.
type keyedLimiter struct {
	mu     sync.Mutex
	active map[string]int
}

// acquire reserves a slot for key. limit <= 0 means unlimited. release is idempotent.
func (l *keyedLimiter) acquire(key string, limit int) (release func(), ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if limit > 0 && l.active[key] >= limit {
		return nil, false
	}
	if l.active == nil {
		l.active = make(map[string]int)
	}
	l.active[key]++
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			defer l.mu.Unlock()
			if l.active[key]--; l.active[key] <= 0 {
				delete(l.active, key)
			}
		})
	}, true
}

// sseCapFromFlag maps the -max-sse-per-principal flag (0 = unlimited) to sseState.maxPerPrincipal.
func sseCapFromFlag(v int) (int, error) {
	switch {
	case v < 0:
		return 0, fmt.Errorf("-max-sse-per-principal must be >= 0, got %d", v)
	case v == 0:
		return -1, nil
	}
	return v, nil
}

// mustSSECap validates the flag at startup and exits on a negative value.
func mustSSECap(v int) int {
	n, err := sseCapFromFlag(v)
	if err != nil {
		fatal("max-sse-per-principal", err)
	}
	return n
}

func (s *Server) sseInactiveTTL() time.Duration {
	return cmp.Or(s.sse.inactiveTTL, defaultOrderedConsumerInactiveTTL)
}

// ssePrincipalKey buckets by token digest; unauthenticated callers share one fixed bucket.
func ssePrincipalKey(p *Principal) string {
	if p == nil || p.Token == "" {
		return noAuthSSEBucket
	}
	sum := sha256.Sum256([]byte(p.Token))
	return hex.EncodeToString(sum[:])
}

// acquireSSE reserves a stream slot for p. It returns ok=false at the cap.
// MaxConsumers (bus.MaxConsumers) remains the shared global bound across all
// principals, presence scans, and durable inbox consumers.
func (s *Server) acquireSSE(p *Principal) (release func(), ok bool) {
	limit := s.sse.maxPerPrincipal
	if limit == 0 {
		limit = defaultMaxSSEPerPrincipal
	}
	return s.sse.slots.acquire(ssePrincipalKey(p), limit)
}

// acquireBody reserves a request-body-read slot for p and writes 429 (Retry-After: 1)
// at the cap. Call after auth and before reading r.Body; defer the returned release.
func (s *Server) acquireBody(w http.ResponseWriter, p *Principal) (release func(), ok bool) {
	release, ok = s.bodySlots.acquire(ssePrincipalKey(p), defaultBodySlots)
	if !ok {
		w.Header().Set("Retry-After", "1")
		writeJSONError(w, http.StatusTooManyRequests, "too many concurrent request bodies for this principal")
	}
	return release, ok
}

// deleteOrderedConsumer best-effort deletes the server-side consumer currently backing an
// ordered consumer. It uses a fresh context so a cancelled request cannot skip the delete.
func deleteOrderedConsumer(stream jetstream.Stream, cons jetstream.Consumer) {
	if stream == nil || cons == nil {
		return
	}
	info := cons.CachedInfo()
	if info == nil || info.Name == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), orderedConsumerDeleteTimeout)
	defer cancel()
	if err := stream.DeleteConsumer(ctx, info.Name); err != nil && !errors.Is(err, jetstream.ErrConsumerNotFound) {
		bridgeLog().Warn("sse.consumer_delete_failed", "consumer", info.Name, errAttr(err))
	}
}
