package mcpguard

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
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
	TotalCalls       uint64
	Allowed          uint64
	Rejected         uint64
	DedupeHits       uint64
	ToolErrors       uint64
	TimedOut         uint64
	PolicyRejected   uint64
	SchemaRejected   uint64
	BudgetRejected   uint64
	BulkheadRejected uint64
	BreakerRejected  uint64
}

// Guard orchestrates deterministic tool policies, schema validation, idempotency
// deduplication, per-session budgets, per-tenant bulkheads, circuit breakers,
// and execution timeouts around MCP / AI Agent tool calls.
type Guard struct {
	mu              sync.RWMutex
	policy          *Policy
	schemas         map[string]*Schema
	idempotency     IdempotencyStore
	bulkhead        *TenantBulkhead
	breaker         *CircuitBreaker
	breakerByTenant bool
	budget          *BudgetTracker
	defaultTimeout  time.Duration
	toolTimeouts    map[string]time.Duration
	hooks           Hooks
	logger          *slog.Logger

	totalCalls       atomic.Uint64
	allowed          atomic.Uint64
	rejected         atomic.Uint64
	dedupeHits       atomic.Uint64
	toolErrors       atomic.Uint64
	timedOut         atomic.Uint64
	policyRejected   atomic.Uint64
	schemaRejected   atomic.Uint64
	budgetRejected   atomic.Uint64
	bulkheadRejected atomic.Uint64
	breakerRejected  atomic.Uint64
}

// Option configures a Guard.
type Option func(*Guard)

// WithPolicy enables deterministic tool access control (allowlists, denylists,
// per-tenant rules, and custom rule validators).
func WithPolicy(cfg PolicyConfig) Option {
	return func(g *Guard) {
		g.policy = NewPolicy(cfg)
	}
}

// WithAllowedTools restricts execution to the listed tool names.
func WithAllowedTools(tools ...string) Option {
	return WithPolicy(PolicyConfig{AllowedTools: tools})
}

// WithDeniedTools blocks execution of the listed tool names.
func WithDeniedTools(tools ...string) Option {
	return WithPolicy(PolicyConfig{DeniedTools: tools})
}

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

// MustParseSchema parses raw JSON Schema or panics if invalid.
// Useful for static tool schema initialization with WithSchema.
func MustParseSchema(raw json.RawMessage) *Schema {
	s, err := ParseSchema(raw)
	if err != nil {
		panic(err)
	}
	return s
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

// WithTimeout sets the default per-call execution timeout applied to tool handlers.
func WithTimeout(d time.Duration) Option {
	return func(g *Guard) {
		g.defaultTimeout = d
	}
}

// WithToolTimeout sets an execution timeout override for toolName.
func WithToolTimeout(toolName string, d time.Duration) Option {
	return func(g *Guard) {
		if toolName != "" && d > 0 {
			g.toolTimeouts[toolName] = d
		}
	}
}

// WithHooks configures optional lifecycle hooks.
func WithHooks(hooks Hooks) Option {
	return func(g *Guard) {
		g.hooks = hooks
	}
}

// WithLogger configures an optional structured logger (*slog.Logger) for guardrail events.
func WithLogger(logger *slog.Logger) Option {
	return func(g *Guard) {
		g.logger = logger
	}
}

// New constructs a Guard with the supplied options.
func New(opts ...Option) *Guard {
	g := &Guard{
		schemas:      make(map[string]*Schema),
		toolTimeouts: make(map[string]time.Duration),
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

// RegisterRawSchema parses a raw JSON Schema document (e.g., from MCP tools/list)
// and registers it for toolName.
func (g *Guard) RegisterRawSchema(toolName string, raw json.RawMessage) error {
	schema, err := ParseSchema(raw)
	if err != nil {
		return err
	}
	g.RegisterSchema(toolName, schema)
	return nil
}

// Stats returns a snapshot of atomic guard counters.
func (g *Guard) Stats() Stats {
	return Stats{
		TotalCalls:       g.totalCalls.Load(),
		Allowed:          g.allowed.Load(),
		Rejected:         g.rejected.Load(),
		DedupeHits:       g.dedupeHits.Load(),
		ToolErrors:       g.toolErrors.Load(),
		TimedOut:         g.timedOut.Load(),
		PolicyRejected:   g.policyRejected.Load(),
		SchemaRejected:   g.schemaRejected.Load(),
		BudgetRejected:   g.budgetRejected.Load(),
		BulkheadRejected: g.bulkheadRejected.Load(),
		BreakerRejected:  g.breakerRejected.Load(),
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
	out, _, err := g.execute(ctx, call, handler)
	return out, err
}

func (g *Guard) execute(ctx context.Context, call Call, handler Handler) (json.RawMessage, bool, error) {
	g.totalCalls.Add(1)

	if call.Tool == "" || handler == nil {
		return nil, false, g.reject(call, fmt.Errorf("%w: tool name and handler are required", ErrInvalidCall))
	}

	// 1. Deterministic policy check (O(1) fail-fast before JSON decoding).
	if g.policy != nil {
		if err := g.policy.Check(ctx, call); err != nil {
			return nil, false, g.reject(call, err)
		}
	}

	// 2. Deterministic schema validation (fail fast before touching budgets/breakers).
	if schema := g.getSchema(call.Tool); schema != nil {
		if err := schema.ValidateRaw(call.Arguments); err != nil {
			return nil, false, g.reject(call, err)
		}
	}

	runProtected := func(execCtx context.Context) (json.RawMessage, error) {
		// 3. Per-session budget guardrail (rolled back if bulkhead/breaker rejects).
		budgetReserved := false
		if g.budget != nil && call.SessionID != "" {
			if err := g.budget.Reserve(call.SessionID, call.EstimatedTokens); err != nil {
				return nil, g.reject(call, err)
			}
			budgetReserved = true
		}

		// 4. Per-tenant bulkhead isolation.
		releaseBulkhead, err := g.bulkhead.Acquire(execCtx, call.TenantID)
		if err != nil {
			if budgetReserved {
				g.budget.Refund(call.SessionID, 1, call.EstimatedTokens)
			}
			return nil, g.reject(call, err)
		}
		defer releaseBulkhead()

		// 5. Three-state circuit breaker.
		recordBreaker, err := g.breaker.Allow(g.breakerKey(call.TenantID, call.Tool))
		if err != nil {
			if budgetReserved {
				g.budget.Refund(call.SessionID, 1, call.EstimatedTokens)
			}
			return nil, g.reject(call, err)
		}

		// 6. Optional per-tool or default execution timeout.
		timeout := g.timeoutFor(call.Tool)
		handlerCtx := execCtx
		var cancelTimeout context.CancelFunc
		if timeout > 0 {
			handlerCtx, cancelTimeout = context.WithTimeout(execCtx, timeout)
			defer cancelTimeout()
		}

		g.allowed.Add(1)
		start := time.Now()
		succeeded := false
		defer func() {
			recordBreaker(succeeded)
		}()

		out, execErr := handler(handlerCtx, call)
		if execErr != nil && timeout > 0 && errors.Is(handlerCtx.Err(), context.DeadlineExceeded) && execCtx.Err() == nil {
			g.timedOut.Add(1)
			execErr = fmt.Errorf("%w (%s): %w", ErrExecutionTimeout, timeout, execErr)
		}

		if execErr == nil {
			succeeded = true
		} else {
			g.toolErrors.Add(1)
			if g.logger != nil {
				g.logger.WarnContext(execCtx, "mcpguard tool execution failed",
					slog.String("tenant", call.TenantID),
					slog.String("session", call.SessionID),
					slog.String("tool", call.Tool),
					slog.Duration("duration", time.Since(start)),
					slog.String("error", execErr.Error()),
				)
			}
		}

		if g.hooks.OnComplete != nil {
			g.hooks.OnComplete(call, time.Since(start), execErr)
		}
		return out, execErr
	}

	// 7. Idempotency deduplication (wraps protected execution so retries never double-execute).
	if g.idempotency != nil && call.IdempotencyKey != "" {
		scopedKey := g.idempotencyKey(call)
		out, hit, err := g.idempotency.Do(ctx, scopedKey, runProtected)
		if hit {
			g.dedupeHits.Add(1)
			if g.logger != nil {
				g.logger.DebugContext(ctx, "mcpguard idempotency hit",
					slog.String("tenant", call.TenantID),
					slog.String("tool", call.Tool),
					slog.String("idempotency_key", call.IdempotencyKey),
				)
			}
			if g.hooks.OnDedupeHit != nil {
				g.hooks.OnDedupeHit(call)
			}
		}
		return out, hit, err
	}

	out, err := runProtected(ctx)
	return out, false, err
}

func (g *Guard) getSchema(toolName string) *Schema {
	g.mu.RLock()
	s := g.schemas[toolName]
	g.mu.RUnlock()
	return s
}

func (g *Guard) timeoutFor(toolName string) time.Duration {
	if d, ok := g.toolTimeouts[toolName]; ok && d > 0 {
		return d
	}
	return g.defaultTimeout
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
	switch {
	case errors.Is(err, ErrToolDenied):
		g.policyRejected.Add(1)
	case errors.Is(err, ErrSchemaValidation):
		g.schemaRejected.Add(1)
	case errors.Is(err, ErrStepBudgetExceeded), errors.Is(err, ErrTokenBudgetExceeded):
		g.budgetRejected.Add(1)
	case errors.Is(err, ErrBulkheadFull):
		g.bulkheadRejected.Add(1)
	case errors.Is(err, ErrCircuitOpen):
		g.breakerRejected.Add(1)
	}
	if g.logger != nil {
		g.logger.Warn("mcpguard rejected tool call",
			slog.String("tenant", call.TenantID),
			slog.String("session", call.SessionID),
			slog.String("tool", call.Tool),
			slog.String("error", err.Error()),
		)
	}
	if g.hooks.OnReject != nil {
		g.hooks.OnReject(call, err)
	}
	return err
}
