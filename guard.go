package mcpguard

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Call describes a single MCP / AI Agent tool invocation.
type Call struct {
	TenantID        string
	SessionID       string
	Tool            string
	IdempotencyKey  string
	Arguments       json.RawMessage
	EstimatedTokens int
}

// Handler executes the underlying tool call.
type Handler func(ctx context.Context, call Call) (json.RawMessage, error)

// Hooks provides optional observability callbacks for metrics, tracing, or logging.
type Hooks struct {
	OnReject    func(call Call, err error)
	OnDedupeHit func(call Call)
	OnComplete  func(call Call, duration time.Duration, err error)
}

// Stats captures atomic runtime counters for a Guard instance.
type Stats struct {
	TotalCalls uint64
	Allowed    uint64
	Rejected   uint64
	DedupeHits uint64
	ToolErrors uint64
}

// Guard orchestrates deterministic schema validation, idempotency deduplication,
// per-session budgets, per-tenant bulkheads, and circuit breakers around tool calls.
type Guard struct {
	mu              sync.RWMutex
	schemas         map[string]*Schema
	idempotency     IdempotencyStore
	bulkhead        *TenantBulkhead
	breaker         *CircuitBreaker
	breakerByTenant bool
	budget          *BudgetTracker
	hooks           Hooks

	totalCalls atomic.Uint64
	allowed    atomic.Uint64
	rejected   atomic.Uint64
	dedupeHits atomic.Uint64
	toolErrors atomic.Uint64
}

// Option configures a Guard.
type Option func(*Guard)

// WithSchema registers a deterministic JSON Schema for toolName.
func WithSchema(toolName string, schema *Schema) Option {
	return func(g *Guard) {
		g.schemas[toolName] = schema
	}
}

// WithSchemas registers multiple tool schemas at once.
func WithSchemas(schemas map[string]*Schema) Option {
	return func(g *Guard) {
		for name, s := range schemas {
			g.schemas[name] = s
		}
	}
}

// WithIdempotency enables deduplication using store.
func WithIdempotency(store IdempotencyStore) Option {
	return func(g *Guard) {
		g.idempotency = store
	}
}

// WithMemoryIdempotency enables in-memory singleflight + TTL idempotency.
func WithMemoryIdempotency(ttl time.Duration, maxItems int) Option {
	return func(g *Guard) {
		g.idempotency = NewMemoryIdempotencyStore(ttl, maxItems)
	}
}

// WithBulkhead enables per-tenant concurrency isolation.
func WithBulkhead(cfg BulkheadConfig) Option {
	return func(g *Guard) {
		g.bulkhead = NewTenantBulkhead(cfg)
	}
}

// WithCircuitBreaker enables a three-state circuit breaker keyed by tool name.
func WithCircuitBreaker(cfg BreakerConfig) Option {
	return func(g *Guard) {
		g.breaker = NewCircuitBreaker(cfg)
	}
}

// WithTenantCircuitBreaker enables a three-state circuit breaker isolated per tenant+tool.
func WithTenantCircuitBreaker(cfg BreakerConfig) Option {
	return func(g *Guard) {
		g.breaker = NewCircuitBreaker(cfg)
		g.breakerByTenant = true
	}
}

// WithBudget enables per-session MaxSteps and MaxTokens enforcement.
func WithBudget(cfg BudgetConfig) Option {
	return func(g *Guard) {
		g.budget = NewBudgetTracker(cfg)
	}
}

// WithHooks configures optional lifecycle hooks.
func WithHooks(hooks Hooks) Option {
	return func(g *Guard) {
		g.hooks = hooks
	}
}

// New constructs a Guard with the supplied options.
func New(opts ...Option) *Guard {
	g := &Guard{
		schemas: make(map[string]*Schema),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(g)
		}
	}
	return g
}

// RegisterSchema dynamically adds or replaces a tool's argument schema.
func (g *Guard) RegisterSchema(toolName string, schema *Schema) {
	g.mu.Lock()
	g.schemas[toolName] = schema
	g.mu.Unlock()
}

// Stats returns a snapshot of atomic guard counters.
func (g *Guard) Stats() Stats {
	return Stats{
		TotalCalls: g.totalCalls.Load(),
		Allowed:    g.allowed.Load(),
		Rejected:   g.rejected.Load(),
		DedupeHits: g.dedupeHits.Load(),
		ToolErrors: g.toolErrors.Load(),
	}
}

// BudgetUsage returns the current step and token usage for sessionID.
func (g *Guard) BudgetUsage(sessionID string) BudgetUsage {
	return g.budget.Usage(sessionID)
}

// BreakerState returns the current circuit breaker state for a tool (and optional tenant).
func (g *Guard) BreakerState(tenantID, toolName string) BreakerState {
	return g.breaker.State(g.breakerKey(tenantID, toolName))
}

// Execute runs call through the configured guard pipeline before invoking handler.
func (g *Guard) Execute(ctx context.Context, call Call, handler Handler) (json.RawMessage, error) {
	g.totalCalls.Add(1)

	if call.Tool == "" || handler == nil {
		return nil, g.reject(call, fmt.Errorf("%w: tool name and handler are required", ErrInvalidCall))
	}

	// 1. Deterministic schema validation (fail fast before touching budgets/breakers).
	if schema := g.getSchema(call.Tool); schema != nil {
		if err := schema.ValidateRaw(call.Arguments); err != nil {
			return nil, g.reject(call, err)
		}
	}

	runProtected := func(execCtx context.Context) (json.RawMessage, error) {
		// 2. Per-session budget guardrail.
		if g.budget != nil {
			if err := g.budget.Reserve(call.SessionID, call.EstimatedTokens); err != nil {
				return nil, g.reject(call, err)
			}
		}

		// 3. Per-tenant bulkhead isolation.
		releaseBulkhead, err := g.bulkhead.Acquire(execCtx, call.TenantID)
		if err != nil {
			return nil, g.reject(call, err)
		}
		defer releaseBulkhead()

		// 4. Three-state circuit breaker.
		recordBreaker, err := g.breaker.Allow(g.breakerKey(call.TenantID, call.Tool))
		if err != nil {
			return nil, g.reject(call, err)
		}

		g.allowed.Add(1)
		start := time.Now()
		succeeded := false
		defer func() {
			recordBreaker(succeeded)
		}()

		out, execErr := handler(execCtx, call)
		if execErr == nil {
			succeeded = true
		} else {
			g.toolErrors.Add(1)
		}

		if g.hooks.OnComplete != nil {
			g.hooks.OnComplete(call, time.Since(start), execErr)
		}
		return out, execErr
	}

	// 5. Idempotency deduplication (wraps protected execution so retries never double-execute).
	if g.idempotency != nil && call.IdempotencyKey != "" {
		scopedKey := g.idempotencyKey(call)
		out, hit, err := g.idempotency.Do(ctx, scopedKey, runProtected)
		if hit {
			g.dedupeHits.Add(1)
			if g.hooks.OnDedupeHit != nil {
				g.hooks.OnDedupeHit(call)
			}
		}
		return out, err
	}

	return runProtected(ctx)
}

func (g *Guard) getSchema(toolName string) *Schema {
	g.mu.RLock()
	s := g.schemas[toolName]
	g.mu.RUnlock()
	return s
}

func (g *Guard) breakerKey(tenantID, toolName string) string {
	if !g.breakerByTenant {
		return toolName
	}
	if tenantID == "" {
		tenantID = "default"
	}
	return tenantID + ":" + toolName
}

func (g *Guard) idempotencyKey(call Call) string {
	tenant := call.TenantID
	if tenant == "" {
		tenant = "default"
	}
	return tenant + ":" + call.Tool + ":" + call.IdempotencyKey
}

func (g *Guard) reject(call Call, err error) error {
	g.rejected.Add(1)
	if g.hooks.OnReject != nil {
		g.hooks.OnReject(call, err)
	}
	return err
}
