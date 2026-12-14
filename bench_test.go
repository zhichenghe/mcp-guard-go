package mcpguard_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	mcpguard "github.com/zhichenghe/mcp-guard-go"
)

func BenchmarkGuardFullPipeline(b *testing.B) {
	guard := mcpguard.New(
		mcpguard.WithAllowedTools("search_docs"),
		mcpguard.WithSchema("search_docs", mcpguard.MustParseSchema(json.RawMessage(`{
			"type": "object",
			"required": ["query"],
			"properties": {
				"query": {"type": "string", "minLength": 1, "maxLength": 128}
			}
		}`))),
		mcpguard.WithBulkhead(mcpguard.BulkheadConfig{DefaultLimit: 64}),
		mcpguard.WithTenantCircuitBreaker(mcpguard.BreakerConfig{FailureThreshold: 5}),
		mcpguard.WithBudget(mcpguard.BudgetConfig{MaxSteps: 1_000_000_000}),
	)

	call := mcpguard.Call{
		TenantID:        "tenant-bench",
		SessionID:       "sess-bench",
		Tool:            "search_docs",
		Arguments:       json.RawMessage(`{"query":"golang bulkhead pattern"}`),
		EstimatedTokens: 64,
	}
	handler := func(_ context.Context, _ mcpguard.Call) (json.RawMessage, error) {
		return json.RawMessage(`{"hits":3}`), nil
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := guard.Execute(context.Background(), call, handler); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGuardPolicyDenyFastPath(b *testing.B) {
	guard := mcpguard.New(
		mcpguard.WithDeniedTools("shell_exec"),
	)
	call := mcpguard.Call{
		TenantID:  "tenant-bench",
		Tool:      "shell_exec",
		Arguments: json.RawMessage(`{"cmd":"rm -rf /"}`),
	}
	handler := func(_ context.Context, _ mcpguard.Call) (json.RawMessage, error) {
		return nil, nil
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = guard.Execute(context.Background(), call, handler)
	}
}

func BenchmarkGuardHTTPMiddleware(b *testing.B) {
	downstream := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"ok":true}}`))
	})
	guard := mcpguard.New(
		mcpguard.WithAllowedTools("search_docs"),
		mcpguard.WithSchema("search_docs", mcpguard.MustParseSchema(json.RawMessage(`{
			"type": "object",
			"required": ["query"],
			"properties": {"query": {"type": "string", "minLength": 1}}
		}`))),
		mcpguard.WithMemoryIdempotency(time.Minute, 10_000),
		mcpguard.WithBulkhead(mcpguard.BulkheadConfig{DefaultLimit: 64}),
		mcpguard.WithTenantCircuitBreaker(mcpguard.BreakerConfig{FailureThreshold: 5}),
	)
	mw := guard.HTTPMiddleware(downstream)
	payload := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search_docs","arguments":{"query":"mcp"}}}`

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(payload))
		req.Header.Set("X-Tenant-ID", "t1")
		req.Header.Set("Mcp-Session-Id", "s1")
		rec := httptest.NewRecorder()
		mw.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("unexpected status %d", rec.Code)
		}
	}
}

func BenchmarkGuardFullDuplexWithRateLimitAndRedaction(b *testing.B) {
	guard := mcpguard.New(
		mcpguard.WithAllowedTools("search_docs"),
		mcpguard.WithSchema("search_docs", mcpguard.MustParseSchema(json.RawMessage(`{
			"type": "object",
			"required": ["query"],
			"properties": {"query": {"type": "string", "minLength": 1}}
		}`))),
		mcpguard.WithRateLimit(mcpguard.RateLimitConfig{DefaultRPS: 1_000_000, DefaultBurst: 1_000_000}),
		mcpguard.WithBulkhead(mcpguard.BulkheadConfig{DefaultLimit: 64}),
		mcpguard.WithTenantCircuitBreaker(mcpguard.BreakerConfig{FailureThreshold: 5}),
		mcpguard.WithBudget(mcpguard.BudgetConfig{MaxSteps: 1_000_000_000}),
		mcpguard.WithOutputGuard(mcpguard.OutputGuardConfig{
			MaxOutputBytes: 64 << 10,
			RedactSecrets:  true,
			RedactPII:      true,
		}),
	)

	call := mcpguard.Call{
		TenantID:        "tenant-bench",
		SessionID:       "sess-bench",
		Tool:            "search_docs",
		Arguments:       json.RawMessage(`{"query":"mcp guardrails"}`),
		EstimatedTokens: 64,
	}
	handler := func(_ context.Context, _ mcpguard.Call) (json.RawMessage, error) {
		return json.RawMessage(`{"result":"clean response with zero leaked secrets"}`), nil
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := guard.Execute(context.Background(), call, handler); err != nil {
			b.Fatal(err)
		}
	}
}
