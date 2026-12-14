package main

import (
	"encoding/json"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"os"
	"time"

	mcpguard "github.com/zhichenghe/mcp-guard-go"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	guard := mcpguard.New(
		mcpguard.WithPolicy(mcpguard.PolicyConfig{
			AllowedTools: []string{"transfer_credits", "search_docs"},
			DeniedTools:  []string{"shell_exec"},
		}),
		mcpguard.WithSchema("transfer_credits", mcpguard.MustParseSchema(json.RawMessage(`{
			"type": "object",
			"required": ["account_id", "amount"],
			"additionalProperties": false,
			"properties": {
				"account_id": {"type": "string", "pattern": "^acct_[a-zA-Z0-9]+$"},
				"amount":     {"type": "number", "exclusiveMinimum": 0, "maximum": 10000}
			}
		}`))),
		mcpguard.WithMemoryIdempotency(5*time.Minute, 10_000),
		mcpguard.WithBulkhead(mcpguard.BulkheadConfig{
			DefaultLimit:   8,
			AcquireTimeout: 50 * time.Millisecond,
		}),
		mcpguard.WithTenantCircuitBreaker(mcpguard.BreakerConfig{
			FailureThreshold: 3,
			OpenTimeout:      15 * time.Second,
		}),
		mcpguard.WithBudget(mcpguard.BudgetConfig{
			MaxSteps:  20,
			MaxTokens: 50_000,
		}),
		mcpguard.WithTimeout(5*time.Second),
		mcpguard.WithLogger(logger),
	)

	mcpHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"result": map[string]any{
				"content": []map[string]string{
					{"type": "text", "text": "transfer completed"},
				},
			},
		})
	})

	mux := http.NewServeMux()
	mux.Handle("/mcp", guard.HTTPMiddleware(mcpHandler))
	mux.Handle("/metrics", guard.PrometheusHandler())

	addr := ":8080"
	fmt.Printf("MCP guarded gateway listening on %s/mcp (metrics at %s/metrics)\n", addr, addr)
	log.Fatal(http.ListenAndServe(addr, mux))
}
