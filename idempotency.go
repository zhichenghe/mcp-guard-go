package mcpguard

import (
	"context"
	"encoding/json"
	"sync"
	"time"
)

// IdempotencyResult represents a cached tool execution outcome.
type IdempotencyResult struct {
	Output json.RawMessage
	Err    error
}

// IdempotencyStore caches and deduplicates tool executions by key.
// Implementations can back this with Redis or PostgreSQL in multi-node deployments.
type IdempotencyStore interface {
	// Do executes fn at most once for key within the retention window.
	// Concurrent callers with the same key wait for the in-flight execution.
	// The boolean return indicates whether the result was served from cache/dedupe.
	Do(ctx context.Context, key string, fn func(context.Context) (json.RawMessage, error)) (json.RawMessage, bool, error)
}

type cachedEntry struct {
	output    json.RawMessage
	expiresAt time.Time
}

type inflightCall struct {
	done   chan struct{}
	output json.RawMessage
	err    error
}

// MemoryIdempotencyStore is a concurrency-safe in-memory IdempotencyStore
// with TTL eviction and in-flight singleflight deduplication.
// Failed executions are not cached so callers can safely retry transient errors.
type MemoryIdempotencyStore struct {
	mu       sync.Mutex
	ttl      time.Duration
	maxItems int
	now      func() time.Time
	entries  map[string]cachedEntry
	inflight map[string]*inflightCall
}

// NewMemoryIdempotencyStore creates an in-memory idempotency store.
// If ttl <= 0, it defaults to 10 minutes. If maxItems <= 0, it defaults to 10,000.
func NewMemoryIdempotencyStore(ttl time.Duration, maxItems int) *MemoryIdempotencyStore {
	if ttl <= 0 {
		ttl = 10 * time.Minute
	}
	if maxItems <= 0 {
		maxItems = 10_000
	}
	return &MemoryIdempotencyStore{
		ttl:      ttl,
		maxItems: maxItems,
		now:      time.Now,
		entries:  make(map[string]cachedEntry),
		inflight: make(map[string]*inflightCall),
	}
}

// Do deduplicates concurrent and repeated calls sharing key.
func (s *MemoryIdempotencyStore) Do(
	ctx context.Context,
	key string,
	fn func(context.Context) (json.RawMessage, error),
) (json.RawMessage, bool, error) {
	if key == "" {
		out, err := fn(ctx)
		return out, false, err
	}

	s.mu.Lock()
	now := s.now()
	if ent, ok := s.entries[key]; ok {
		if now.Before(ent.expiresAt) {
			out := cloneBytes(ent.output)
			s.mu.Unlock()
			return out, true, nil
		}
		delete(s.entries, key)
	}

	if call, ok := s.inflight[key]; ok {
		s.mu.Unlock()
		select {
		case <-call.done:
			return cloneBytes(call.output), true, call.err
		case <-ctx.Done():
			return nil, false, ctx.Err()
		}
	}

	call := &inflightCall{done: make(chan struct{})}
	s.inflight[key] = call
	s.mu.Unlock()

	var (
		out json.RawMessage
		err error
	)
	func() {
		defer func() {
			if r := recover(); r != nil {
				s.mu.Lock()
				delete(s.inflight, key)
				close(call.done)
				s.mu.Unlock()
				panic(r)
			}
		}()
		out, err = fn(ctx)
	}()

	s.mu.Lock()
	call.output = cloneBytes(out)
	call.err = err
	delete(s.inflight, key)
	if err == nil && out != nil {
		s.evictIfNeededLocked(s.now())
		s.entries[key] = cachedEntry{
			output:    cloneBytes(out),
			expiresAt: s.now().Add(s.ttl),
		}
	}
	close(call.done)
	s.mu.Unlock()

	return cloneBytes(out), false, err
}

func (s *MemoryIdempotencyStore) evictIfNeededLocked(now time.Time) {
	if len(s.entries) < s.maxItems {
		return
	}
	for k, ent := range s.entries {
		if !now.Before(ent.expiresAt) {
			delete(s.entries, k)
		}
	}
	if len(s.entries) < s.maxItems {
		return
	}
	// Evict earliest-expiring entry when still at capacity.
	var (
		oldestKey string
		oldestExp time.Time
		first     = true
	)
	for k, ent := range s.entries {
		if first || ent.expiresAt.Before(oldestExp) {
			oldestKey = k
			oldestExp = ent.expiresAt
			first = false
		}
	}
	if !first {
		delete(s.entries, oldestKey)
	}
}

func cloneBytes(b json.RawMessage) json.RawMessage {
	if b == nil {
		return nil
	}
	cp := make(json.RawMessage, len(b))
	copy(cp, b)
	return cp
}
