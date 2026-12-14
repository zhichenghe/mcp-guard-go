package mcpguard

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
)

// RetryConfig configures automatic exponential backoff retries with Full Jitter
// for transient downstream tool failures.
type RetryConfig struct {
	// MaxAttempts is the total number of attempts including the initial call (<= 1 disables).
	MaxAttempts int

	// BaseDelay is the initial backoff ceiling before jitter. Defaults to 50ms.
	BaseDelay time.Duration

	// MaxDelay caps the exponential backoff ceiling. Defaults to 2s.
	MaxDelay time.Duration

	// RetryableTools lists tool names safe to retry automatically even without an IdempotencyKey.
	RetryableTools []string

	// RetryAll enables retries for all tools regardless of IdempotencyKey or RetryableTools.
	// By default (false), only calls with an IdempotencyKey or listed in RetryableTools retry
	// to prevent accidental duplicate side effects.
	RetryAll bool

	// ShouldRetry decides whether a handler error is retryable.
	// Defaults to retrying transient errors (excluding context.Canceled and guardrail rejections).
	ShouldRetry func(err error) bool
}

type retryPolicy struct {
	maxAttempts    int
	baseDelay      time.Duration
	maxDelay       time.Duration
	retryableTools map[string]struct{}
	retryAll       bool
	shouldRetry    func(err error) bool
}

func newRetryPolicy(cfg RetryConfig) *retryPolicy {
	if cfg.MaxAttempts <= 1 {
		return nil
	}
	if cfg.BaseDelay <= 0 {
		cfg.BaseDelay = 50 * time.Millisecond
	}
	if cfg.MaxDelay <= 0 {
		cfg.MaxDelay = 2 * time.Second
	}
	if cfg.MaxDelay < cfg.BaseDelay {
		cfg.MaxDelay = cfg.BaseDelay
	}
	shouldRetry := cfg.ShouldRetry
	if shouldRetry == nil {
		shouldRetry = defaultShouldRetry
	}
	return &retryPolicy{
		maxAttempts:    cfg.MaxAttempts,
		baseDelay:      cfg.BaseDelay,
		maxDelay:       cfg.MaxDelay,
		retryableTools: toStringSet(cfg.RetryableTools),
		retryAll:       cfg.RetryAll,
		shouldRetry:    shouldRetry,
	}
}

func (r *retryPolicy) eligible(call Call) bool {
	if r == nil || r.maxAttempts <= 1 {
		return false
	}
	if r.retryAll || call.IdempotencyKey != "" {
		return true
	}
	_, ok := r.retryableTools[call.Tool]
	return ok
}

func (r *retryPolicy) backoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	ceiling := r.baseDelay
	for i := 1; i < attempt; i++ {
		if ceiling >= r.maxDelay/2 {
			ceiling = r.maxDelay
			break
		}
		ceiling *= 2
	}
	if ceiling <= 0 {
		return 0
	}
	// Full Jitter: uniform random duration in [0, ceiling).
	return time.Duration(rand.Int64N(int64(ceiling)))
}

func defaultShouldRetry(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) ||
		errors.Is(err, ErrToolDenied) ||
		errors.Is(err, ErrSchemaValidation) ||
		errors.Is(err, ErrStepBudgetExceeded) ||
		errors.Is(err, ErrTokenBudgetExceeded) ||
		errors.Is(err, ErrOutputTooLarge) ||
		errors.Is(err, ErrInvalidCall) {
		return false
	}
	return true
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
