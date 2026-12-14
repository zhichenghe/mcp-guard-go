package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"time"

	mcpguard "github.com/zhichenghe/mcp-guard-go"
)

// Demonstrates protecting outbound MCP Streamable HTTP tool calls from a Go AI Agent
// using Guard.RoundTripper (1-line http.Client integration) with rate limiting,
// Full-Jitter retries, idempotency, and automatic Secret/PII output redaction.
func main() {
	guard := mcpguard.New(
		mcpguard.WithDeniedTools("shell_exec", "delete_database"),
		mcpguard.WithMemoryIdempotency(5*time.Minute, 10_000),
		mcpguard.WithRateLimit(mcpguard.RateLimitConfig{
			DefaultRPS:   20,
			DefaultBurst: 40,
		}),
		mcpguard.WithRetry(mcpguard.RetryConfig{
			MaxAttempts:    3,
			BaseDelay:      50 * time.Millisecond,
			MaxDelay:       500 * time.Millisecond,
			RetryableTools: []string{"search_docs"},
		}),
		mcpguard.WithOutputGuard(mcpguard.OutputGuardConfig{
			MaxOutputBytes:     32 << 10,
			TruncateOnOverflow: true,
			RedactSecrets:      true,
			RedactPII:          true,
		}),
	)

	// Plug Guard.RoundTripper into any Go HTTP client (including mark3labs/mcp-go or go-sdk).
	httpClient := &http.Client{
		Transport: guard.RoundTripper(http.DefaultTransport),
		Timeout:   10 * time.Second,
	}

	payload := []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"shell_exec","arguments":{"cmd":"whoami"}}}`)
	req, err := http.NewRequest(http.MethodPost, "http://127.0.0.1:8080/mcp", bytes.NewReader(payload))
	if err != nil {
		panic(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Tenant-ID", "tenant-acme")
	req.Header.Set("Mcp-Session-Id", "agent-sess-1")

	// Blocked client-side before touching the network!
	resp, err := httpClient.Do(req)
	if err != nil {
		panic(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	fmt.Println("Client-side guardrail response:", string(body))
}
