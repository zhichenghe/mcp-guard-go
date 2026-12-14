package mcpguard

import (
	"sync"
	"time"
)

const defaultMaxSessions = 50_000

// BudgetConfig configures per-session ReAct loop step and token limits.
type BudgetConfig struct {
	// MaxSteps caps the total number of tool calls per session (<= 0 disables).
	MaxSteps int

	// MaxTokens caps cumulative token consumption per session (<= 0 disables).
	MaxTokens int

	// SessionTTL expires idle session counters after this duration (<= 0 disables TTL expiry).
	SessionTTL time.Duration

	// MaxSessions bounds the in-memory session map size to prevent unbounded memory growth
	// in long-running gateways. Defaults to 50,000.
	MaxSessions int
}

// BudgetUsage is a point-in-time snapshot of a session's budget usage.
type BudgetUsage struct {
	Steps  int
	Tokens int
}

type budgetEntry struct {
	usage      BudgetUsage
	lastAccess time.Time
}

// BudgetTracker enforces atomic per-session step and token limits with bounded memory.
type BudgetTracker struct {
	mu          sync.Mutex
	maxSteps    int
	maxTokens   int
	sessionTTL  time.Duration
	maxSessions int
	now         func() time.Time
	usage       map[string]*budgetEntry
}

// NewBudgetTracker creates a per-session budget tracker.
func NewBudgetTracker(cfg BudgetConfig) *BudgetTracker {
	maxSessions := cfg.MaxSessions
	if maxSessions <= 0 {
		maxSessions = defaultMaxSessions
	}
	return &BudgetTracker{
		maxSteps:    cfg.MaxSteps,
		maxTokens:   cfg.MaxTokens,
		sessionTTL:  cfg.SessionTTL,
		maxSessions: maxSessions,
		now:         time.Now,
		usage:       make(map[string]*budgetEntry),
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

	now := t.now()
	ent, ok := t.usage[sessionID]
	if ok && t.sessionTTL > 0 && now.Sub(ent.lastAccess) >= t.sessionTTL {
		delete(t.usage, sessionID)
		ok = false
	}
	if !ok {
		t.evictIfNeededLocked(now)
		ent = &budgetEntry{lastAccess: now}
		t.usage[sessionID] = ent
	}

	if t.maxSteps > 0 && ent.usage.Steps+1 > t.maxSteps {
		ent.lastAccess = now
		return ErrStepBudgetExceeded
	}
	if t.maxTokens > 0 && ent.usage.Tokens+estimatedTokens > t.maxTokens {
		ent.lastAccess = now
		return ErrTokenBudgetExceeded
	}

	ent.usage.Steps++
	ent.usage.Tokens += estimatedTokens
	ent.lastAccess = now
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
	ent, ok := t.usage[sessionID]
	if !ok {
		return
	}
	ent.usage.Steps -= steps
	if ent.usage.Steps < 0 {
		ent.usage.Steps = 0
	}
	ent.usage.Tokens -= tokens
	if ent.usage.Tokens < 0 {
		ent.usage.Tokens = 0
	}
	ent.lastAccess = t.now()
}

// AddTokens records additional post-execution token usage (e.g. from tool responses).
func (t *BudgetTracker) AddTokens(sessionID string, tokens int) {
	if t == nil || sessionID == "" || tokens <= 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	ent, ok := t.usage[sessionID]
	if !ok {
		t.evictIfNeededLocked(now)
		ent = &budgetEntry{lastAccess: now}
		t.usage[sessionID] = ent
	}
	ent.usage.Tokens += tokens
	ent.lastAccess = now
}

// Usage returns a snapshot of the session's current step and token consumption.
func (t *BudgetTracker) Usage(sessionID string) BudgetUsage {
	if t == nil || sessionID == "" {
		return BudgetUsage{}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	ent, ok := t.usage[sessionID]
	if !ok {
		return BudgetUsage{}
	}
	if t.sessionTTL > 0 && t.now().Sub(ent.lastAccess) >= t.sessionTTL {
		delete(t.usage, sessionID)
		return BudgetUsage{}
	}
	return ent.usage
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

// ActiveSessions returns the current number of tracked session entries.
func (t *BudgetTracker) ActiveSessions() int {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.usage)
}

func (t *BudgetTracker) evictIfNeededLocked(now time.Time) {
	if len(t.usage) < t.maxSessions {
		return
	}
	if t.sessionTTL > 0 {
		for k, ent := range t.usage {
			if now.Sub(ent.lastAccess) >= t.sessionTTL {
				delete(t.usage, k)
			}
		}
	}
	if len(t.usage) < t.maxSessions {
		return
	}
	var (
		oldestKey  string
		oldestTime time.Time
		first      = true
	)
	for k, ent := range t.usage {
		if first || ent.lastAccess.Before(oldestTime) {
			oldestKey = k
			oldestTime = ent.lastAccess
			first = false
		}
	}
	if !first {
		delete(t.usage, oldestKey)
	}
}
