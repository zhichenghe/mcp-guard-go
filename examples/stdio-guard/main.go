package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	mcpguard "github.com/zhichenghe/mcp-guard-go"
)

// Demonstrates wrapping a line-delimited JSON-RPC 2.0 stdio MCP handler with
// Guard.HandleJSONRPC using zero external dependencies.
func main() {
	guard := mcpguard.New(
		mcpguard.WithAllowedTools("search_docs", "get_order"),
		mcpguard.WithSchema("search_docs", mcpguard.MustParseSchema(json.RawMessage(`{
			"type": "object",
			"required": ["query"],
			"additionalProperties": false,
			"properties": {
				"query": {"type": "string", "minLength": 1, "maxLength": 256}
			}
		}`))),
		mcpguard.WithMemoryIdempotency(5*time.Minute, 10_000),
		mcpguard.WithBudget(mcpguard.BudgetConfig{MaxSteps: 20, MaxTokens: 50_000}),
		mcpguard.WithTimeout(5*time.Second),
	)

	downstream := func(_ context.Context, raw []byte) ([]byte, error) {
		return []byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"guarded stdio response"}]}}`), nil
	}

	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		resp, err := guard.HandleJSONRPC(context.Background(), mcpguard.CallMeta{
			TenantID:  "local-cli",
			SessionID: "stdio-session-1",
		}, line, downstream)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			continue
		}
		fmt.Println(string(resp))
	}
}
