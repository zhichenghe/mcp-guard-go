package mcpguard

import "sync"

// BudgetConfig configures per-session ReAct loop step and token limits.
type BudgetConfig struct {
	// MaxSteps caps the total number of tool calls per session (<= 0 disables).
	MaxSteps int

	// MaxTokens caps cumulative token consumption per session (<= 0 disables).
	MaxTokens int
}

// BudgetUsage is a point-in-time snapshot of a session's budget usage.
type BudgetUsage struct {
	Steps  int
	Tokens int
}

// BudgetTracker enforces atomic per-session step and token limits.
type BudgetTracker struct {
	mu        sync.Mutex
	maxSteps  int
	maxTokens int
	usage     map[string]*BudgetUsage
}

// NewBudgetTracker creates a per-session budget tracker.
func NewBudgetTracker(cfg BudgetConfig) *BudgetTracker {
	return &BudgetTracker{
		maxSteps:  cfg.MaxSteps,
		maxTokens: cfg.MaxTokens,
		usage:     make(map[string]*BudgetUsage),
	}
}

// Reserve atomically verifies and reserves 1 step and estimatedTokens for sessionID.
// If sessionID is empty, budgeting is skipped.
func (t *BudgetTracker) Reserve(sessionID string, estimatedTokens int) error {
	if t == nil || sessionID == "" {
		return nil
	}
	if estimatedTokens < 0 {
		estimatedTokens = 0
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	u, ok := t.usage[sessionID]
	if !ok {
		u = &BudgetUsage{}
		t.usage[sessionID] = u
	}

	if t.maxSteps > 0 && u.Steps+1 > t.maxSteps {
		return ErrStepBudgetExceeded
	}
	if t.maxTokens > 0 && u.Tokens+estimatedTokens > t.maxTokens {
		return ErrTokenBudgetExceeded
	}

	u.Steps++
	u.Tokens += estimatedTokens
	return nil
}

// Refund atomically rolls back a previously reserved step/token budget when a
// downstream guardrail (such as bulkhead or circuit breaker) rejects the call
// before the tool handler executes.
func (t *BudgetTracker) Refund(sessionID string, steps, tokens int) {
	if t == nil || sessionID == "" {
		return
	}
	if steps < 0 {
		steps = 0
	}
	if tokens < 0 {
		tokens = 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	u, ok := t.usage[sessionID]
	if !ok {
		return
	}
	u.Steps -= steps
	if u.Steps < 0 {
		u.Steps = 0
	}
	u.Tokens -= tokens
	if u.Tokens < 0 {
		u.Tokens = 0
	}
}

// AddTokens records additional post-execution token usage (e.g. from tool responses).
func (t *BudgetTracker) AddTokens(sessionID string, tokens int) {
	if t == nil || sessionID == "" || tokens <= 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	u, ok := t.usage[sessionID]
	if !ok {
		u = &BudgetUsage{}
		t.usage[sessionID] = u
	}
	u.Tokens += tokens
}

// Usage returns a snapshot of the session's current step and token consumption.
func (t *BudgetTracker) Usage(sessionID string) BudgetUsage {
	if t == nil || sessionID == "" {
		return BudgetUsage{}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	u, ok := t.usage[sessionID]
	if !ok {
		return BudgetUsage{}
	}
	return *u
}

// Reset clears usage counters for sessionID.
func (t *BudgetTracker) Reset(sessionID string) {
	if t == nil || sessionID == "" {
		return
	}
	t.mu.Lock()
	delete(t.usage, sessionID)
	t.mu.Unlock()
}
