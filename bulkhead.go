package mcpguard

import (
	"context"
	"sync"
	"time"
)

// BulkheadConfig configures per-tenant concurrency isolation.
type BulkheadConfig struct {
	// DefaultLimit is the maximum concurrent tool executions per tenant.
	// If <= 0, no default limit is enforced unless an override exists.
	DefaultLimit int

	// TenantLimits overrides DefaultLimit for specific tenant IDs.
	TenantLimits map[string]int

	// AcquireTimeout bounds how long a caller waits for a slot before returning ErrBulkheadFull.
	// If <= 0, acquisition is non-blocking (immediate rejection when full).
	AcquireTimeout time.Duration
}

// TenantBulkhead enforces isolated concurrency quotas per tenant so a slow or
// abusive tenant cannot exhaust shared worker capacity for healthy tenants.
type TenantBulkhead struct {
	mu           sync.Mutex
	defaultLimit int
	tenantLimits map[string]int
	waitTimeout  time.Duration
	semaphores   map[string]chan struct{}
}

// NewTenantBulkhead creates a per-tenant bulkhead limiter.
func NewTenantBulkhead(cfg BulkheadConfig) *TenantBulkhead {
	overrides := make(map[string]int, len(cfg.TenantLimits))
	for k, v := range cfg.TenantLimits {
		overrides[k] = v
	}
	return &TenantBulkhead{
		defaultLimit: cfg.DefaultLimit,
		tenantLimits: overrides,
		waitTimeout:  cfg.AcquireTimeout,
		semaphores:   make(map[string]chan struct{}),
	}
}

// Acquire claims a concurrency slot for tenantID and returns a release function.
// Calling release more than once is safe (idempotent).
func (b *TenantBulkhead) Acquire(ctx context.Context, tenantID string) (func(), error) {
	if b == nil {
		return func() {}, nil
	}
	if tenantID == "" {
		tenantID = "default"
	}

	sem := b.getSemaphore(tenantID)
	if sem == nil {
		return func() {}, nil
	}

	// Fast path: try immediate non-blocking acquire.
	select {
	case sem <- struct{}{}:
		return releaseOnce(sem), nil
	default:
	}

	if b.waitTimeout <= 0 {
		return nil, ErrBulkheadFull
	}

	timer := time.NewTimer(b.waitTimeout)
	defer timer.Stop()

	select {
	case sem <- struct{}{}:
		return releaseOnce(sem), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		return nil, ErrBulkheadFull
	}
}

// InFlight returns the current number of active slots held by tenantID.
func (b *TenantBulkhead) InFlight(tenantID string) int {
	if b == nil {
		return 0
	}
	if tenantID == "" {
		tenantID = "default"
	}
	b.mu.Lock()
	sem := b.semaphores[tenantID]
	b.mu.Unlock()
	if sem == nil {
		return 0
	}
	return len(sem)
}

func (b *TenantBulkhead) getSemaphore(tenantID string) chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()

	if sem, ok := b.semaphores[tenantID]; ok {
		return sem
	}
	limit := b.defaultLimit
	if custom, ok := b.tenantLimits[tenantID]; ok {
		limit = custom
	}
	if limit <= 0 {
		return nil
	}
	sem := make(chan struct{}, limit)
	b.semaphores[tenantID] = sem
	return sem
}

func releaseOnce(sem chan struct{}) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			<-sem
		})
	}
}
