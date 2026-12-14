package mcpguard

import (
	"encoding/json"
	"fmt"
	"regexp"
)

// RedactionRule defines a deterministic regex-based redaction rule applied to tool outputs.
type RedactionRule struct {
	Name        string
	Pattern     *regexp.Regexp
	Replacement string
}

// OutputGuardConfig configures egress guardrails executed on tool outputs before
// returning them to the LLM context window.
type OutputGuardConfig struct {
	// MaxOutputBytes caps the returned payload size in bytes (<= 0 disables).
	MaxOutputBytes int

	// TruncateOnOverflow replaces oversized payloads with a structured JSON truncation
	// notice instead of returning ErrOutputTooLarge.
	TruncateOnOverflow bool

	// RedactSecrets redacts common API keys, tokens, JWTs, and private keys.
	RedactSecrets bool

	// RedactPII redacts common PII patterns (emails, payment card numbers, phone numbers).
	RedactPII bool

	// CustomRedactors appends user-defined regex redaction rules.
	CustomRedactors []RedactionRule
}

// OutputGuard enforces egress size caps and deterministic secret/PII redaction.
type OutputGuard struct {
	maxBytes           int
	truncateOnOverflow bool
	rules              []RedactionRule
}

var (
	rePrivateKey = regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----`)
	reBearerJWT  = regexp.MustCompile(`Bearer\s+eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}`)
	reOpenAIKey  = regexp.MustCompile(`\bsk-(?:proj-|live-|test-)?[A-Za-z0-9_-]{20,}\b`)
	reGitHubTok  = regexp.MustCompile(`\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b|\bgithub_pat_[A-Za-z0-9_]{20,}\b`)
	reAWSAccess  = regexp.MustCompile(`\b(?:AKIA|ASIA)[0-9A-Z]{16}\b`)

	reEmail      = regexp.MustCompile(`\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b`)
	reCNMobile   = regexp.MustCompile(`\b1[3-9][0-9]{9}\b`)
	reCreditCard = regexp.MustCompile(`\b(?:4[0-9]{12}(?:[0-9]{3})?|5[1-5][0-9]{14}|3[47][0-9]{13})\b`)
)

// NewOutputGuard builds an egress OutputGuard from cfg.
func NewOutputGuard(cfg OutputGuardConfig) *OutputGuard {
	var rules []RedactionRule
	if cfg.RedactSecrets {
		rules = append(rules,
			RedactionRule{Name: "private_key", Pattern: rePrivateKey, Replacement: "[REDACTED:PRIVATE_KEY]"},
			RedactionRule{Name: "bearer_jwt", Pattern: reBearerJWT, Replacement: "Bearer [REDACTED:JWT]"},
			RedactionRule{Name: "api_key", Pattern: reOpenAIKey, Replacement: "[REDACTED:API_KEY]"},
			RedactionRule{Name: "github_token", Pattern: reGitHubTok, Replacement: "[REDACTED:GITHUB_TOKEN]"},
			RedactionRule{Name: "aws_access_key", Pattern: reAWSAccess, Replacement: "[REDACTED:AWS_KEY]"},
		)
	}
	if cfg.RedactPII {
		rules = append(rules,
			RedactionRule{Name: "email", Pattern: reEmail, Replacement: "[REDACTED:EMAIL]"},
			RedactionRule{Name: "credit_card", Pattern: reCreditCard, Replacement: "[REDACTED:CARD]"},
			RedactionRule{Name: "phone", Pattern: reCNMobile, Replacement: "[REDACTED:PHONE]"},
		)
	}
	for _, r := range cfg.CustomRedactors {
		if r.Pattern == nil {
			continue
		}
		repl := r.Replacement
		if repl == "" {
			if r.Name != "" {
				repl = "[REDACTED:" + r.Name + "]"
			} else {
				repl = "[REDACTED]"
			}
		}
		rules = append(rules, RedactionRule{
			Name:        r.Name,
			Pattern:     r.Pattern,
			Replacement: repl,
		})
	}
	return &OutputGuard{
		maxBytes:           cfg.MaxOutputBytes,
		truncateOnOverflow: cfg.TruncateOnOverflow,
		rules:              rules,
	}
}

// Apply sanitizes and validates out, returning the sanitized output, the number
// of redactions applied, and an error if the output violates MaxOutputBytes.
func (og *OutputGuard) Apply(out json.RawMessage) (json.RawMessage, int, error) {
	if og == nil || len(out) == 0 {
		return out, 0, nil
	}

	cur := []byte(out)
	redactions := 0
	for _, rule := range og.rules {
		matches := rule.Pattern.FindAllIndex(cur, -1)
		if len(matches) == 0 {
			continue
		}
		redactions += len(matches)
		cur = rule.Pattern.ReplaceAll(cur, []byte(rule.Replacement))
	}

	if og.maxBytes > 0 && len(cur) > og.maxBytes {
		if !og.truncateOnOverflow {
			return nil, redactions, fmt.Errorf("%w: %d bytes > limit %d", ErrOutputTooLarge, len(cur), og.maxBytes)
		}
		previewBudget := og.maxBytes / 2
		if previewBudget > 256 {
			previewBudget = 256
		}
		if previewBudget > len(cur) {
			previewBudget = len(cur)
		}
		truncated, _ := json.Marshal(struct {
			Truncated     bool   `json:"truncated"`
			OriginalBytes int    `json:"original_bytes"`
			MaxBytes      int    `json:"max_bytes"`
			Preview       string `json:"preview"`
		}{
			Truncated:     true,
			OriginalBytes: len(cur),
			MaxBytes:      og.maxBytes,
			Preview:       string(cur[:previewBudget]),
		})
		return json.RawMessage(truncated), redactions, nil
	}

	return json.RawMessage(cur), redactions, nil
}
