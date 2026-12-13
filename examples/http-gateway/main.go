package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	mcpguard "github.com/zhichenghe/mcp-guard-go"
)

func main() {
	guard := mcpguard.New(
		mcpguard.WithSchema("transfer_credits", &mcpguard.Schema{
			Type:                 "object",
			Required:             []string{"account_id", "amount"},
			AdditionalProperties: mcpguard.BoolPtr(false),
			Properties: map[string]*mcpguard.Schema{
				"account_id": {Type: "string", MinLength: mcpguard.IntPtr(3)},
				"amount":     {Type: "number", Minimum: mcpguard.Float64Ptr(1), Maximum: mcpguard.Float64Ptr(10000)},
			},
		}),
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

	addr := ":8080"
	fmt.Printf("MCP guarded gateway listening on %s/mcp\n", addr)
	log.Fatal(http.ListenAndServe(addr, mux))
}
