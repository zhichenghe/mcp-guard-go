package mcpguard

import (
	"context"
	"math"
	"sync"
	"time"
)

// RateQuota defines a token-bucket rate limit in requests per second and burst capacity.
type RateQuota struct {
	// RPS is the sustained refill rate in requests per second (<= 0 disables).
	RPS float64

	// Burst is the maximum token bucket capacity. If <= 0 when RPS > 0, defaults to ceil(RPS).
	Burst int
}

const defaultMaxRateBuckets = 50_000

// RateLimitConfig configures per-tenant and per-tool token-bucket rate limiting.
type RateLimitConfig struct {
	// DefaultRPS is the default sustained requests/sec limit per bucket (<= 0 disables default).
	DefaultRPS float64

	// DefaultBurst is the default burst capacity (<= 0 defaults to ceil(DefaultRPS)).
	DefaultBurst int

	// TenantLimits overrides the default quota for specific tenants.
	TenantLimits map[string]RateQuota

	// ToolLimits overrides the quota for specific tools.
	ToolLimits map[string]RateQuota

	// KeyByTool isolates buckets per tenant:tool instead of per tenant.
	KeyByTool bool

	// WaitTimeout bounds how long Allow waits for a token before returning ErrRateLimited.
	// If <= 0, Allow rejects immediately when the bucket is empty.
	WaitTimeout time.Duration

	// MaxBuckets caps tracked token buckets in memory. Defaults to 50,000.
	MaxBuckets int

	// IdleTTL evicts buckets idle longer than this duration when capacity is reached.
	// Defaults to 10 minutes.
	IdleTTL time.Duration
}

type tokenBucket struct {
	tokens   float64
	burst    float64
	rps      float64
	lastTime time.Time
}

// RateLimiter enforces zero-dependency token-bucket rate limits without background goroutines.
type RateLimiter struct {
	mu           sync.Mutex
	defaultQuota RateQuota
	tenantLimits map[string]RateQuota
	toolLimits   map[string]RateQuota
	keyByTool    bool
	waitTimeout  time.Duration
	maxBuckets   int
	idleTTL      time.Duration
	now          func() time.Time
	buckets      map[string]*tokenBucket
}

// NewRateLimiter creates a token-bucket rate limiter from cfg.
func NewRateLimiter(cfg RateLimitConfig) *RateLimiter {
	tenantLimits := make(map[string]RateQuota, len(cfg.TenantLimits))
	for k, v := range cfg.TenantLimits {
		tenantLimits[k] = v
	}
	toolLimits := make(map[string]RateQuota, len(cfg.ToolLimits))
	for k, v := range cfg.ToolLimits {
		toolLimits[k] = v
	}
	maxBuckets := cfg.MaxBuckets
	if maxBuckets <= 0 {
		maxBuckets = defaultMaxRateBuckets
	}
	idleTTL := cfg.IdleTTL
	if idleTTL <= 0 {
		idleTTL = 10 * time.Minute
	}
	return &RateLimiter{
		defaultQuota: RateQuota{RPS: cfg.DefaultRPS, Burst: cfg.DefaultBurst},
		tenantLimits: tenantLimits,
		toolLimits:   toolLimits,
		keyByTool:    cfg.KeyByTool,
		waitTimeout:  cfg.WaitTimeout,
		maxBuckets:   maxBuckets,
		idleTTL:      idleTTL,
		now:          time.Now,
		buckets:      make(map[string]*tokenBucket),
	}
}

// Allow consumes one token from the resolved bucket or waits up to WaitTimeout.
func (rl *RateLimiter) Allow(ctx context.Context, tenantID, toolName string) error {
	if rl == nil {
		return nil
	}
	key, quota := rl.resolve(tenantID, toolName)
	if quota.RPS <= 0 {
		return nil
	}
	burst := quota.Burst
	if burst <= 0 {
		burst = int(math.Ceil(quota.RPS))
		if burst < 1 {
			burst = 1
		}
	}

	wait := rl.reserve(key, quota.RPS, float64(burst))
	if wait <= 0 {
		return nil
	}
	if rl.waitTimeout <= 0 || wait > rl.waitTimeout {
		rl.cancelReservation(key)
		return ErrRateLimited
	}

	timer := time.NewTimer(wait)
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		rl.cancelReservation(key)
		return ctx.Err()
	}
}

func (rl *RateLimiter) resolve(tenantID, toolName string) (string, RateQuota) {
	if tenantID == "" {
		tenantID = "default"
	}
	if q, ok := rl.toolLimits[toolName]; ok && q.RPS > 0 {
		if rl.keyByTool {
			return tenantID + ":" + toolName, q
		}
		return "tool:" + toolName, q
	}
	quota := rl.defaultQuota
	if q, ok := rl.tenantLimits[tenantID]; ok && q.RPS > 0 {
		quota = q
	}
	if rl.keyByTool {
		return tenantID + ":" + toolName, quota
	}
	return tenantID, quota
}

// reserve consumes 1 token, returning the required wait duration if tokens drop below 0.
func (rl *RateLimiter) reserve(key string, rps, burst float64) time.Duration {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	now := rl.now()
	b, ok := rl.buckets[key]
	if !ok {
		rl.evictIfNeededLocked(now)
		b = &tokenBucket{
			tokens:   burst,
			burst:    burst,
			rps:      rps,
			lastTime: now,
		}
		rl.buckets[key] = b
	}

	elapsed := now.Sub(b.lastTime).Seconds()
	if elapsed > 0 {
		b.tokens = math.Min(b.burst, b.tokens+elapsed*b.rps)
		b.lastTime = now
	}

	b.tokens -= 1.0
	if b.tokens >= 0 {
		return 0
	}
	deficit := -b.tokens
	return time.Duration((deficit / b.rps) * float64(time.Second))
}

func (rl *RateLimiter) cancelReservation(key string) {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	if b, ok := rl.buckets[key]; ok {
		b.tokens = math.Min(b.burst, b.tokens+1.0)
	}
}

func (rl *RateLimiter) evictIfNeededLocked(now time.Time) {
	if len(rl.buckets) < rl.maxBuckets {
		return
	}
	for k, b := range rl.buckets {
		if now.Sub(b.lastTime) >= rl.idleTTL {
			delete(rl.buckets, k)
		}
	}
	if len(rl.buckets) < rl.maxBuckets {
		return
	}
	var (
		oldestKey  string
		oldestTime time.Time
		first      = true
	)
	for k, b := range rl.buckets {
		if first || b.lastTime.Before(oldestTime) {
			oldestKey = k
			oldestTime = b.lastTime
			first = false
		}
	}
	if !first {
		delete(rl.buckets, oldestKey)
	}
}
