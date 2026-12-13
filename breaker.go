package mcpguard

import (
	"sync"
	"time"
)

// BreakerState represents the current state of a circuit breaker.
type BreakerState string

const (
	BreakerClosed   BreakerState = "closed"
	BreakerOpen     BreakerState = "open"
	BreakerHalfOpen BreakerState = "half-open"
)

// BreakerConfig configures the three-state circuit breaker.
type BreakerConfig struct {
	// FailureThreshold is the number of consecutive failures required to open the circuit.
	// Defaults to 5.
	FailureThreshold int

	// OpenTimeout is how long the circuit stays Open before transitioning to Half-Open.
	// Defaults to 30 seconds.
	OpenTimeout time.Duration

	// HalfOpenMaxRequests is the maximum concurrent probe requests allowed in Half-Open state.
	// Defaults to 1.
	HalfOpenMaxRequests int

	// SuccessThreshold is the consecutive successes in Half-Open required to close the circuit.
	// Defaults to 1.
	SuccessThreshold int
}

type breakerBucket struct {
	state           BreakerState
	failures        int
	halfOpenSuccess int
	halfOpenActive  int
	openedAt        time.Time
}

// CircuitBreaker tracks isolated three-state circuits per key (e.g. tool or tenant:tool).
type CircuitBreaker struct {
	mu                  sync.Mutex
	failureThreshold    int
	openTimeout         time.Duration
	halfOpenMaxRequests int
	successThreshold    int
	now                 func() time.Time
	buckets             map[string]*breakerBucket
}

// NewCircuitBreaker creates a keyed three-state circuit breaker.
func NewCircuitBreaker(cfg BreakerConfig) *CircuitBreaker {
	if cfg.FailureThreshold <= 0 {
		cfg.FailureThreshold = 5
	}
	if cfg.OpenTimeout <= 0 {
		cfg.OpenTimeout = 30 * time.Second
	}
	if cfg.HalfOpenMaxRequests <= 0 {
		cfg.HalfOpenMaxRequests = 1
	}
	if cfg.SuccessThreshold <= 0 {
		cfg.SuccessThreshold = 1
	}
	return &CircuitBreaker{
		failureThreshold:    cfg.FailureThreshold,
		openTimeout:         cfg.OpenTimeout,
		halfOpenMaxRequests: cfg.HalfOpenMaxRequests,
		successThreshold:    cfg.SuccessThreshold,
		now:                 time.Now,
		buckets:             make(map[string]*breakerBucket),
	}
}

// Allow checks if a call for key may proceed. When permitted, the returned
// callback MUST be invoked with true (success) or false (failure) once the call finishes.
func (cb *CircuitBreaker) Allow(key string) (func(success bool), error) {
	if cb == nil {
		return func(bool) {}, nil
	}

	cb.mu.Lock()
	b := cb.getBucketLocked(key)
	now := cb.now()

	switch b.state {
	case BreakerOpen:
		if now.Sub(b.openedAt) < cb.openTimeout {
			cb.mu.Unlock()
			return nil, ErrCircuitOpen
		}
		b.state = BreakerHalfOpen
		b.halfOpenActive = 0
		b.halfOpenSuccess = 0
		fallthrough

	case BreakerHalfOpen:
		if b.halfOpenActive >= cb.halfOpenMaxRequests {
			cb.mu.Unlock()
			return nil, ErrCircuitOpen
		}
		b.halfOpenActive++
		cb.mu.Unlock()

		var once sync.Once
		return func(success bool) {
			once.Do(func() {
				cb.recordHalfOpen(key, success)
			})
		}, nil

	default: // BreakerClosed
		cb.mu.Unlock()
		var once sync.Once
		return func(success bool) {
			once.Do(func() {
				cb.recordClosed(key, success)
			})
		}, nil
	}
}

// State returns the current breaker state for key.
func (cb *CircuitBreaker) State(key string) BreakerState {
	if cb == nil {
		return BreakerClosed
	}
	cb.mu.Lock()
	defer cb.mu.Unlock()
	b, ok := cb.buckets[key]
	if !ok {
		return BreakerClosed
	}
	if b.state == BreakerOpen && cb.now().Sub(b.openedAt) >= cb.openTimeout {
		return BreakerHalfOpen
	}
	return b.state
}

func (cb *CircuitBreaker) recordClosed(key string, success bool) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	b := cb.getBucketLocked(key)
	if b.state != BreakerClosed {
		return
	}
	if success {
		b.failures = 0
		return
	}
	b.failures++
	if b.failures >= cb.failureThreshold {
		b.state = BreakerOpen
		b.openedAt = cb.now()
		b.failures = 0
	}
}

func (cb *CircuitBreaker) recordHalfOpen(key string, success bool) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	b := cb.getBucketLocked(key)
	if b.halfOpenActive > 0 {
		b.halfOpenActive--
	}
	if b.state != BreakerHalfOpen {
		return
	}
	if !success {
		b.state = BreakerOpen
		b.openedAt = cb.now()
		b.halfOpenSuccess = 0
		return
	}
	b.halfOpenSuccess++
	if b.halfOpenSuccess >= cb.successThreshold {
		b.state = BreakerClosed
		b.failures = 0
		b.halfOpenSuccess = 0
	}
}

func (cb *CircuitBreaker) getBucketLocked(key string) *breakerBucket {
	b, ok := cb.buckets[key]
	if !ok {
		b = &breakerBucket{state: BreakerClosed}
		cb.buckets[key] = b
	}
	return b
}
