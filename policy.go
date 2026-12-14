package mcpguard

import (
	"context"
	"fmt"
)

// PolicyConfig configures deterministic tool access control and custom rule checks
// executed before schema parsing or downstream invocation.
type PolicyConfig struct {
	// AllowedTools restricts execution to the listed tool names when non-empty.
	AllowedTools []string

	// DeniedTools blocks the listed tool names regardless of allowlists.
	DeniedTools []string

	// TenantAllowedTools sets per-tenant tool allowlists (overrides global AllowedTools for that tenant).
	TenantAllowedTools map[string][]string

	// TenantDeniedTools blocks specific tools for a given tenant.
	TenantDeniedTools map[string][]string

	// Validator is an optional custom rule hook (e.g., RBAC, approval check, argument guard).
	// Returning a non-nil error rejects the call (wrapped with ErrToolDenied if not already).
	Validator func(ctx context.Context, call Call) error
}

// Policy enforces deterministic tool-level and tenant-level access control.
type Policy struct {
	allowed       map[string]struct{}
	denied        map[string]struct{}
	tenantAllowed map[string]map[string]struct{}
	tenantDenied  map[string]map[string]struct{}
	validator     func(ctx context.Context, call Call) error
}

// NewPolicy compiles cfg into a read-only, concurrency-safe Policy.
func NewPolicy(cfg PolicyConfig) *Policy {
	p := &Policy{
		allowed:       toStringSet(cfg.AllowedTools),
		denied:        toStringSet(cfg.DeniedTools),
		tenantAllowed: make(map[string]map[string]struct{}, len(cfg.TenantAllowedTools)),
		tenantDenied:  make(map[string]map[string]struct{}, len(cfg.TenantDeniedTools)),
		validator:     cfg.Validator,
	}
	for tenant, tools := range cfg.TenantAllowedTools {
		p.tenantAllowed[tenant] = toStringSet(tools)
	}
	for tenant, tools := range cfg.TenantDeniedTools {
		p.tenantDenied[tenant] = toStringSet(tools)
	}
	return p
}

// Check evaluates whether call is permitted by p.
func (p *Policy) Check(ctx context.Context, call Call) error {
	if p == nil {
		return nil
	}
	if _, blocked := p.denied[call.Tool]; blocked {
		return fmt.Errorf("%w: tool %q is denied", ErrToolDenied, call.Tool)
	}
	if call.TenantID != "" {
		if deniedSet, ok := p.tenantDenied[call.TenantID]; ok {
			if _, blocked := deniedSet[call.Tool]; blocked {
				return fmt.Errorf("%w: tool %q is denied for tenant %q", ErrToolDenied, call.Tool, call.TenantID)
			}
		}
		if allowSet, ok := p.tenantAllowed[call.TenantID]; ok {
			if _, permitted := allowSet[call.Tool]; !permitted {
				return fmt.Errorf("%w: tool %q is not allowed for tenant %q", ErrToolDenied, call.Tool, call.TenantID)
			}
		} else if len(p.allowed) > 0 {
			if _, permitted := p.allowed[call.Tool]; !permitted {
				return fmt.Errorf("%w: tool %q is not in allowlist", ErrToolDenied, call.Tool)
			}
		}
	} else if len(p.allowed) > 0 {
		if _, permitted := p.allowed[call.Tool]; !permitted {
			return fmt.Errorf("%w: tool %q is not in allowlist", ErrToolDenied, call.Tool)
		}
	}

	if p.validator != nil {
		if err := p.validator(ctx, call); err != nil {
			return fmt.Errorf("%w: %w", ErrToolDenied, err)
		}
	}
	return nil
}

func toStringSet(items []string) map[string]struct{} {
	if len(items) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(items))
	for _, item := range items {
		if item != "" {
			set[item] = struct{}{}
		}
	}
	return set
}
