package main

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"time"

	mcpguard "github.com/zhichenghe/mcp-guard-go"
)

// ProxyConfig is the declarative JSON configuration loaded by mcp-guard-proxy.
type ProxyConfig struct {
	AllowedTools       []string                   `json:"allowed_tools,omitempty"`
	DeniedTools        []string                   `json:"denied_tools,omitempty"`
	TenantAllowedTools map[string][]string        `json:"tenant_allowed_tools,omitempty"`
	TenantDeniedTools  map[string][]string        `json:"tenant_denied_tools,omitempty"`
	Schemas            map[string]json.RawMessage `json:"schemas,omitempty"`
	Idempotency        *IdempotencyJSONConfig     `json:"idempotency,omitempty"`
	RateLimit          *RateLimitJSONConfig       `json:"rate_limit,omitempty"`
	Budget             *BudgetJSONConfig          `json:"budget,omitempty"`
	Bulkhead           *BulkheadJSONConfig        `json:"bulkhead,omitempty"`
	CircuitBreaker     *CircuitBreakerJSONConfig  `json:"circuit_breaker,omitempty"`
	Retry              *RetryJSONConfig           `json:"retry,omitempty"`
	DefaultTimeout     string                     `json:"default_timeout,omitempty"`
	ToolTimeouts       map[string]string          `json:"tool_timeouts,omitempty"`
	OutputGuard        *OutputGuardJSONConfig     `json:"output_guard,omitempty"`
	IgnoreToolIsError  bool                       `json:"ignore_tool_is_error,omitempty"`
	MaxBodyBytes       int64                      `json:"max_body_bytes,omitempty"`
}

type IdempotencyJSONConfig struct {
	TTL      string `json:"ttl,omitempty"`
	MaxItems int    `json:"max_items,omitempty"`
}

type RateQuotaJSON struct {
	RPS   float64 `json:"rps"`
	Burst int     `json:"burst,omitempty"`
}

type RateLimitJSONConfig struct {
	DefaultRPS   float64                  `json:"default_rps,omitempty"`
	DefaultBurst int                      `json:"default_burst,omitempty"`
	TenantLimits map[string]RateQuotaJSON `json:"tenant_limits,omitempty"`
	ToolLimits   map[string]RateQuotaJSON `json:"tool_limits,omitempty"`
	KeyByTool    bool                     `json:"key_by_tool,omitempty"`
	WaitTimeout  string                   `json:"wait_timeout,omitempty"`
	MaxBuckets   int                      `json:"max_buckets,omitempty"`
	IdleTTL      string                   `json:"idle_ttl,omitempty"`
}

type BudgetJSONConfig struct {
	MaxSteps    int    `json:"max_steps,omitempty"`
	MaxTokens   int    `json:"max_tokens,omitempty"`
	SessionTTL  string `json:"session_ttl,omitempty"`
	MaxSessions int    `json:"max_sessions,omitempty"`
}

type BulkheadJSONConfig struct {
	DefaultLimit   int            `json:"default_limit,omitempty"`
	TenantLimits   map[string]int `json:"tenant_limits,omitempty"`
	AcquireTimeout string         `json:"acquire_timeout,omitempty"`
}

type CircuitBreakerJSONConfig struct {
	ByTenant            bool   `json:"by_tenant,omitempty"`
	FailureThreshold    int    `json:"failure_threshold,omitempty"`
	OpenTimeout         string `json:"open_timeout,omitempty"`
	HalfOpenMaxRequests int    `json:"half_open_max_requests,omitempty"`
	SuccessThreshold    int    `json:"success_threshold,omitempty"`
	MaxBuckets          int    `json:"max_buckets,omitempty"`
	IdleTTL             string `json:"idle_ttl,omitempty"`
}

type RetryJSONConfig struct {
	MaxAttempts    int      `json:"max_attempts,omitempty"`
	BaseDelay      string   `json:"base_delay,omitempty"`
	MaxDelay       string   `json:"max_delay,omitempty"`
	RetryableTools []string `json:"retryable_tools,omitempty"`
	RetryAll       bool     `json:"retry_all,omitempty"`
}

type CustomRedactorJSON struct {
	Name        string `json:"name"`
	Pattern     string `json:"pattern"`
	Replacement string `json:"replacement,omitempty"`
}

type OutputGuardJSONConfig struct {
	MaxOutputBytes     int                  `json:"max_output_bytes,omitempty"`
	TruncateOnOverflow bool                 `json:"truncate_on_overflow,omitempty"`
	RedactSecrets      bool                 `json:"redact_secrets,omitempty"`
	RedactPII          bool                 `json:"redact_pii,omitempty"`
	CustomRedactors    []CustomRedactorJSON `json:"custom_redactors,omitempty"`
}

// LoadConfig reads and decodes a JSON ProxyConfig from path.
func LoadConfig(path string) (*ProxyConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", path, err)
	}
	var cfg ProxyConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config %q: %w", path, err)
	}
	return &cfg, nil
}

// BuildGuard compiles ProxyConfig into a live *mcpguard.Guard.
func (c *ProxyConfig) BuildGuard(logger *slog.Logger) (*mcpguard.Guard, error) {
	var opts []mcpguard.Option
	if logger != nil {
		opts = append(opts, mcpguard.WithLogger(logger))
	}

	if len(c.AllowedTools) > 0 || len(c.DeniedTools) > 0 || len(c.TenantAllowedTools) > 0 || len(c.TenantDeniedTools) > 0 {
		opts = append(opts, mcpguard.WithPolicy(mcpguard.PolicyConfig{
			AllowedTools:       c.AllowedTools,
			DeniedTools:        c.DeniedTools,
			TenantAllowedTools: c.TenantAllowedTools,
			TenantDeniedTools:  c.TenantDeniedTools,
		}))
	}

	for toolName, rawSchema := range c.Schemas {
		schema, err := mcpguard.ParseSchema(rawSchema)
		if err != nil {
			return nil, fmt.Errorf("schema for tool %q: %w", toolName, err)
		}
		opts = append(opts, mcpguard.WithSchema(toolName, schema))
	}

	if c.Idempotency != nil {
		ttl, err := parseOptionalDuration(c.Idempotency.TTL)
		if err != nil {
			return nil, fmt.Errorf("idempotency.ttl: %w", err)
		}
		opts = append(opts, mcpguard.WithMemoryIdempotency(ttl, c.Idempotency.MaxItems))
	}

	if c.RateLimit != nil {
		waitTimeout, err := parseOptionalDuration(c.RateLimit.WaitTimeout)
		if err != nil {
			return nil, fmt.Errorf("rate_limit.wait_timeout: %w", err)
		}
		idleTTL, err := parseOptionalDuration(c.RateLimit.IdleTTL)
		if err != nil {
			return nil, fmt.Errorf("rate_limit.idle_ttl: %w", err)
		}
		rlCfg := mcpguard.RateLimitConfig{
			DefaultRPS:   c.RateLimit.DefaultRPS,
			DefaultBurst: c.RateLimit.DefaultBurst,
			KeyByTool:    c.RateLimit.KeyByTool,
			WaitTimeout:  waitTimeout,
			MaxBuckets:   c.RateLimit.MaxBuckets,
			IdleTTL:      idleTTL,
			TenantLimits: make(map[string]mcpguard.RateQuota, len(c.RateLimit.TenantLimits)),
			ToolLimits:   make(map[string]mcpguard.RateQuota, len(c.RateLimit.ToolLimits)),
		}
		for k, v := range c.RateLimit.TenantLimits {
			rlCfg.TenantLimits[k] = mcpguard.RateQuota{RPS: v.RPS, Burst: v.Burst}
		}
		for k, v := range c.RateLimit.ToolLimits {
			rlCfg.ToolLimits[k] = mcpguard.RateQuota{RPS: v.RPS, Burst: v.Burst}
		}
		opts = append(opts, mcpguard.WithRateLimit(rlCfg))
	}

	if c.Budget != nil {
		sessionTTL, err := parseOptionalDuration(c.Budget.SessionTTL)
		if err != nil {
			return nil, fmt.Errorf("budget.session_ttl: %w", err)
		}
		opts = append(opts, mcpguard.WithBudget(mcpguard.BudgetConfig{
			MaxSteps:    c.Budget.MaxSteps,
			MaxTokens:   c.Budget.MaxTokens,
			SessionTTL:  sessionTTL,
			MaxSessions: c.Budget.MaxSessions,
		}))
	}

	if c.Bulkhead != nil {
		acquireTimeout, err := parseOptionalDuration(c.Bulkhead.AcquireTimeout)
		if err != nil {
			return nil, fmt.Errorf("bulkhead.acquire_timeout: %w", err)
		}
		opts = append(opts, mcpguard.WithBulkhead(mcpguard.BulkheadConfig{
			DefaultLimit:   c.Bulkhead.DefaultLimit,
			TenantLimits:   c.Bulkhead.TenantLimits,
			AcquireTimeout: acquireTimeout,
		}))
	}

	if c.CircuitBreaker != nil {
		openTimeout, err := parseOptionalDuration(c.CircuitBreaker.OpenTimeout)
		if err != nil {
			return nil, fmt.Errorf("circuit_breaker.open_timeout: %w", err)
		}
		idleTTL, err := parseOptionalDuration(c.CircuitBreaker.IdleTTL)
		if err != nil {
			return nil, fmt.Errorf("circuit_breaker.idle_ttl: %w", err)
		}
		cbCfg := mcpguard.BreakerConfig{
			FailureThreshold:    c.CircuitBreaker.FailureThreshold,
			OpenTimeout:         openTimeout,
			HalfOpenMaxRequests: c.CircuitBreaker.HalfOpenMaxRequests,
			SuccessThreshold:    c.CircuitBreaker.SuccessThreshold,
			MaxBuckets:          c.CircuitBreaker.MaxBuckets,
			IdleTTL:             idleTTL,
		}
		if c.CircuitBreaker.ByTenant {
			opts = append(opts, mcpguard.WithTenantCircuitBreaker(cbCfg))
		} else {
			opts = append(opts, mcpguard.WithCircuitBreaker(cbCfg))
		}
	}

	if c.Retry != nil {
		baseDelay, err := parseOptionalDuration(c.Retry.BaseDelay)
		if err != nil {
			return nil, fmt.Errorf("retry.base_delay: %w", err)
		}
		maxDelay, err := parseOptionalDuration(c.Retry.MaxDelay)
		if err != nil {
			return nil, fmt.Errorf("retry.max_delay: %w", err)
		}
		opts = append(opts, mcpguard.WithRetry(mcpguard.RetryConfig{
			MaxAttempts:    c.Retry.MaxAttempts,
			BaseDelay:      baseDelay,
			MaxDelay:       maxDelay,
			RetryableTools: c.Retry.RetryableTools,
			RetryAll:       c.Retry.RetryAll,
		}))
	}

	if c.DefaultTimeout != "" {
		d, err := time.ParseDuration(c.DefaultTimeout)
		if err != nil {
			return nil, fmt.Errorf("default_timeout: %w", err)
		}
		opts = append(opts, mcpguard.WithTimeout(d))
	}

	for toolName, rawDur := range c.ToolTimeouts {
		d, err := time.ParseDuration(rawDur)
		if err != nil {
			return nil, fmt.Errorf("tool_timeouts[%q]: %w", toolName, err)
		}
		opts = append(opts, mcpguard.WithToolTimeout(toolName, d))
	}

	if c.OutputGuard != nil {
		ogCfg := mcpguard.OutputGuardConfig{
			MaxOutputBytes:     c.OutputGuard.MaxOutputBytes,
			TruncateOnOverflow: c.OutputGuard.TruncateOnOverflow,
			RedactSecrets:      c.OutputGuard.RedactSecrets,
			RedactPII:          c.OutputGuard.RedactPII,
		}
		for _, cr := range c.OutputGuard.CustomRedactors {
			re, err := regexp.Compile(cr.Pattern)
			if err != nil {
				return nil, fmt.Errorf("output_guard.custom_redactors[%q]: %w", cr.Name, err)
			}
			ogCfg.CustomRedactors = append(ogCfg.CustomRedactors, mcpguard.RedactionRule{
				Name:        cr.Name,
				Pattern:     re,
				Replacement: cr.Replacement,
			})
		}
		opts = append(opts, mcpguard.WithOutputGuard(ogCfg))
	}

	return mcpguard.New(opts...), nil
}

func parseOptionalDuration(raw string) (time.Duration, error) {
	if raw == "" {
		return 0, nil
	}
	return time.ParseDuration(raw)
}
