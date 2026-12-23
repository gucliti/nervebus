package main

import (
	"sync"
	"time"
)

// genCache is a concurrency-safe generation-guarded snapshot cache.
// Callers provide a clone function when T contains slices or maps so cached data cannot be mutated.
type genCache[T any] struct {
	once        sync.Once
	mu          sync.Mutex
	val         T
	valid       bool
	gen         uint64
	at          time.Time
	ttl         time.Duration
	ttlOverride func() time.Duration
	clone       func(T) T
	now         func() time.Time
}

func (c *genCache[T]) initOnce(defaultTTL time.Duration, ttlOverride func() time.Duration, clone func(T) T) {
	c.once.Do(func() {
		c.mu.Lock()
		c.ttl = defaultTTL
		c.ttlOverride = ttlOverride
		c.clone = clone
		c.mu.Unlock()
	})
}

func (c *genCache[T]) effectiveTTL() time.Duration {
	if c.ttlOverride != nil {
		if d := c.ttlOverride(); d > 0 {
			return d
		}
	}
	return c.ttl
}

// Get returns a cloned cached value if populated and within TTL, else the current generation token.
func (c *genCache[T]) Get() (T, uint64, bool) {
	now := time.Now
	if c.now != nil {
		now = c.now
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.valid && now().Sub(c.at) <= c.effectiveTTL() {
		hit := c.val
		if c.clone != nil {
			hit = c.clone(hit)
		}
		return hit, c.gen, true
	}
	var zero T
	return zero, c.gen, false
}

// StoreIfCurrent saves v iff no Invalidate happened since gen was observed.
func (c *genCache[T]) StoreIfCurrent(gen uint64, v T) {
	now := time.Now
	if c.now != nil {
		now = c.now
	}
	c.mu.Lock()
	if c.gen == gen {
		if c.clone != nil {
			v = c.clone(v)
		}
		c.val = v
		c.valid = true
		c.at = now()
	}
	c.mu.Unlock()
}

// Invalidate clears the cached value and advances the generation counter.
func (c *genCache[T]) Invalidate() {
	c.mu.Lock()
	c.gen++
	var zero T
	c.val = zero
	c.valid = false
	c.at = time.Time{}
	c.mu.Unlock()
}
