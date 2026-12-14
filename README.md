<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./assets/banner-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="./assets/banner-light.svg" />
    <img alt="mcp-guard-go — Full-Duplex Guardrails for Go MCP & AI Agents" src="./assets/banner-light.svg" width="100%" />
  </picture>

  <br /><br />

  <p>
    <a href="https://github.com/zhichenghe/mcp-guard-go/actions/workflows/ci.yml">
      <img src="https://github.com/zhichenghe/mcp-guard-go/actions/workflows/ci.yml/badge.svg" alt="CI" />
    </a>
    <a href="https://pkg.go.dev/github.com/zhichenghe/mcp-guard-go">
      <img src="https://pkg.go.dev/badge/github.com/zhichenghe/mcp-guard-go.svg" alt="Go Reference" />
    </a>
    <a href="https://github.com/zhichenghe/mcp-guard-go/releases/latest">
      <img src="https://img.shields.io/badge/Release-v0.4.0-1F6FEB?style=flat-square" alt="v0.4.0" />
    </a>
    <img src="https://img.shields.io/badge/Go-1.22%2B-00ADD8?style=flat-square&logo=go&logoColor=white" alt="Go 1.22+" />
    <img src="https://img.shields.io/badge/Dependencies-Zero_%28stdlib%29-1A7F37?style=flat-square" alt="Zero Dependencies" />
    <img src="https://img.shields.io/badge/Pipeline-723_ns%2Fop-8250DF?style=flat-square" alt="723 ns/op" />
    <a href="./LICENSE">
      <img src="https://img.shields.io/badge/License-MIT-334155?style=flat-square" alt="MIT License" />
    </a>
  </p>
</div>

**Zero-dependency, full-duplex security & multi-tenant reliability middleware for Go MCP (`JSON-RPC 2.0`) and AI Agent tool execution pipelines.**

> 面向 Go **MCP (`JSON-RPC 2.0`)** 与 AI Agent 工具调用链路的**零外部依赖全双工护栏库**：入站集成 **工具 ACL 策略、原生 MCP `inputSchema` 校验、单飞+TTL 幂等去重、令牌桶限流、可回滚会话预算、多租户 Bulkhead 并发舱壁、三态熔断器、超时与 Full-Jitter 重试**；出站集成 **上下文体积熔断/截断 + 密钥/PII 确定性脱敏**；一套核心无缝覆盖 **HTTP 服务端、出站 `http.Client`、stdio 传输** 与 **零依赖 Prometheus `/metrics`**。

---

## Full-Duplex Architecture

<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./assets/architecture-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="./assets/architecture-light.svg" />
    <img alt="mcp-guard-go Full-Duplex Execution Pipeline" src="./assets/architecture-light.svg" width="100%" />
  </picture>
</div>

---

## Why `mcp-guard-go`?

Production AI Agent gateways fail in eight predictable ways that prompt engineering alone cannot stop:

| Failure Mode | Direction | How `mcp-guard-go` Solves It | Cost |
| :--- | :---: | :--- | :---: |
| **Prompt-injected / unauthorized tool calls** | Ingress | **Policy ACL** (`AllowedTools`, `DeniedTools`, per-tenant rules, custom `Validator`) | **110 ns/op** |
| **Malformed LLM arguments** | Ingress | **Deterministic JSON Schema** (`ParseSchema` ingests raw MCP `inputSchema`, rejects trailing JSON) | fail-fast |
| **Duplicate side effects on retries / restarts** | Ingress | **Singleflight + TTL Idempotency** (dedupes bursts & replays, never caches errors) | **202 ns/op** |
| **High-QPS bursts hammering downstream APIs** | Ingress | **Token-Bucket Rate Limiter** (per-tenant / per-tool RPS + burst, zero background goroutines) | O(1) |
| **Runaway ReAct loops** burning steps & tokens | Ingress | **Atomic Session Budget** (`MaxSteps` & `MaxTokens`, auto-refunded on bulkhead/breaker reject) | atomic |
| **Noisy-neighbor slow-tool starvation** | Ingress | **Per-Tenant Bulkhead** (isolated semaphore quotas + bounded `AcquireTimeout`) | **220 µs P99** |
| **Flaky upstream MCP servers & transient 503s** | Ingress | **3-State Circuit Breaker** + **Per-Tool Timeouts** + **Full-Jitter Retries** (idempotency-safe) | **723 ns/op** |
| **Secret / PII leakage & context-window blowups** | Egress | **Output Guard** (redacts API keys, JWTs, AWS/GH tokens, emails, cards, phones + size cap **before caching**) | **4.94 µs/op** full |

---

## Install

### As a Go Library (Zero External Dependencies)

```bash
go get github.com/zhichenghe/mcp-guard-go
```

### As a Standalone Sidecar Reverse Proxy (Works with Python FastMCP, TypeScript, Go & Rust MCP Servers!)

No Go rewrite required — drop `mcp-guard-proxy` in front of **any** existing HTTP MCP server with a declarative JSON config ([`guard.example.json`](./cmd/mcp-guard-proxy/guard.example.json)):

```bash
go install github.com/zhichenghe/mcp-guard-go/cmd/mcp-guard-proxy@latest
mcp-guard-proxy --listen :8080 --upstream http://127.0.0.1:3000 --config guard.example.json
```

Exposes guarded MCP traffic on `:8080`, Prometheus metrics on `/metrics`, health check on `/healthz`, immediate SSE flushing (`FlushInterval: -1`), and graceful `SIGTERM` shutdown.

---

## Production Guarantees

- **MCP Spec Fidelity**:
  - Detects MCP `tools/call` `result.isError: true` (never caches failed tool outputs in `IdempotencyStore` and tracks them in circuit breakers).
  - Preserves live Streamable HTTP **SSE (`text/event-stream`)** streaming (`http.Flusher` pass-through in `HTTPMiddleware`, unbuffered streaming in `RoundTripper`).
  - Handles **JSON-RPC 2.0 batch requests** (`[{...}, {...}]`) cleanly with fail-fast Policy/Schema validation.
  - Parses real-world **FastMCP / Pydantic / Zod** JSON Schemas including `"type": ["string", "null"]`, `anyOf`, `oneOf`, `allOf`, and `nullable`.
- **Bounded Memory for Long-Running Gateways**: `BudgetTracker`, `RateLimiter`, and `CircuitBreaker` enforce configurable `MaxSessions` / `MaxBuckets` caps and idle `TTL` eviction (preserving active `Open` circuits) with zero background goroutines.
- **Zero External Dependencies & Zero Flag Pollution**: `go.mod` has zero `require` lines (enforced in CI) and production code never imports `net/http/httptest`.

---

## Integration Recipes (Every Go MCP Architecture)

### 1. Server-Side MCP Streamable HTTP Middleware + Prometheus `/metrics`

Works with `mark3labs/mcp-go`, `modelcontextprotocol/go-sdk`, or any `net/http` MCP server. Non-`tools/call` methods (`initialize`, `tools/list`, notifications) pass straight through untouched.

```go
guard := mcpguard.New(
	mcpguard.WithPolicy(mcpguard.PolicyConfig{
		AllowedTools: []string{"transfer_credits", "search_docs"},
		DeniedTools:  []string{"shell_exec"},
	}),
	// Directly ingest raw JSON Schema from MCP tools/list inputSchema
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
	mcpguard.WithRateLimit(mcpguard.RateLimitConfig{DefaultRPS: 20, DefaultBurst: 40}),
	mcpguard.WithBulkhead(mcpguard.BulkheadConfig{DefaultLimit: 8, AcquireTimeout: 50 * time.Millisecond}),
	mcpguard.WithTenantCircuitBreaker(mcpguard.BreakerConfig{FailureThreshold: 3, OpenTimeout: 15 * time.Second}),
	mcpguard.WithBudget(mcpguard.BudgetConfig{MaxSteps: 20, MaxTokens: 50_000}),
	mcpguard.WithRetry(mcpguard.RetryConfig{MaxAttempts: 3, BaseDelay: 50 * time.Millisecond, RetryableTools: []string{"search_docs"}}),
	mcpguard.WithTimeout(5*time.Second),
	mcpguard.WithOutputGuard(mcpguard.OutputGuardConfig{
		MaxOutputBytes:     64 << 10,
		TruncateOnOverflow: true,
		RedactSecrets:      true,
		RedactPII:          true,
	}),
	mcpguard.WithLogger(slog.Default()),
)

mux := http.NewServeMux()
mux.Handle("/mcp", guard.HTTPMiddleware(mcpServerHandler))
mux.Handle("/metrics", guard.PrometheusHandler()) // zero-dependency Prometheus 0.0.4
```

### 2. Outbound MCP Client Guard (`http.RoundTripper`) — 1-Line Protection

Protect your Go AI Agent when calling **external/third-party** MCP servers over HTTP — enforcing ACLs, rate limits, Full-Jitter retries, and redacting leaked secrets/PII from tool responses before they touch the LLM context:

```go
httpClient := &http.Client{
	Transport: guard.RoundTripper(http.DefaultTransport),
	Timeout:   15 * time.Second,
}
// Pass httpClient to mark3labs/mcp-go, modelcontextprotocol/go-sdk, or any net/http client!
```

### 3. Transport-Agnostic `stdio` / WebSocket / Custom MCP Wrapper

```go
resp, err := guard.HandleJSONRPC(ctx, mcpguard.CallMeta{
	TenantID:       "tenant-acme",
	SessionID:      "stdio-sess-1",
	IdempotencyKey: "call-42",
}, rawJSONRPCFrame, downstreamHandler)
```

### 4. Direct Go Tool Handler Wrapper

```go
out, err := guard.Execute(ctx, mcpguard.Call{
	TenantID:        "tenant-acme",
	SessionID:       "sess-001",
	Tool:            "transfer_credits",
	IdempotencyKey:  "step-3-transfer",
	Arguments:       json.RawMessage(`{"account_id":"acct_123","amount":500}`),
	EstimatedTokens: 320,
}, func(ctx context.Context, call mcpguard.Call) (json.RawMessage, error) {
	return json.RawMessage(`{"status":"completed"}`), nil
})
```

See complete runnable examples in [`examples/http-gateway`](./examples/http-gateway/main.go), [`examples/client-roundtripper`](./examples/client-roundtripper/main.go), and [`examples/stdio-guard`](./examples/stdio-guard/main.go).

---

## JSON-RPC 2.0 Error & Header Contract

| Condition | Go Sentinel Error | JSON-RPC Error Code |
| :--- | :--- | :---: |
| Invalid JSON payload | — | `-32700` (`JSONRPCParseError`) |
| Schema validation failure | `ErrSchemaValidation` (`*ValidationError`) | `-32602` (`JSONRPCInvalidParams`) |
| Session step/token budget exceeded | `ErrStepBudgetExceeded` / `ErrTokenBudgetExceeded` | `-32002` (`JSONRPCBudgetExceeded`) |
| Tool denied by ACL / custom policy | `ErrToolDenied` | `-32003` (`JSONRPCToolDenied`) |
| Tool execution timed out | `ErrExecutionTimeout` | `-32004` (`JSONRPCTimeout`) |
| Tool output exceeds `MaxOutputBytes` | `ErrOutputTooLarge` | `-32005` (`JSONRPCOutputTooLarge`) |
| Tenant / tool rate limit exceeded | `ErrRateLimited` | `-32028` (`JSONRPCRateLimited`) |
| Tenant concurrency bulkhead full | `ErrBulkheadFull` | `-32029` (`JSONRPCBulkheadFull`) |
| Tool circuit breaker open | `ErrCircuitOpen` | `-32053` (`JSONRPCCircuitOpen`) |

**Default HTTP Headers (`HTTPMiddleware` & `RoundTripper`):**
- Request: `Mcp-Session-Id` (fallback `X-Session-ID`), `X-Tenant-ID`, `X-Idempotency-Key` (customizable via `HTTPMiddlewareConfig`).
- Response: `X-MCP-Guard-Dedupe: hit` when served from the idempotency cache or in-flight singleflight.

---

## Benchmarks, Chaos & Fuzz Verification

Measured on **Apple M5 (`darwin/arm64`)** via `go test -run=^$ -bench=. -benchmem ./...`:

| Benchmark | Latency | Memory | Allocations |
| :--- | :---: | :---: | :---: |
| `BenchmarkGuardPolicyDenyFastPath` (O(1) ACL reject) | **110 ns/op** | 128 B/op | 3 allocs/op |
| `BenchmarkGuardIdempotencyHit` (TTL / singleflight hit) | **202 ns/op** | 176 B/op | 3 allocs/op |
| `BenchmarkGuardFullPipeline` (Policy + Schema + Budget + Bulkhead + Breaker) | **723 ns/op** | 1,322 B/op | 23 allocs/op |
| `BenchmarkGuardHTTPMiddleware` (end-to-end `net/http` JSON-RPC 2.0) | **3.24 µs/op** | 10,721 B/op | 74 allocs/op |
| `BenchmarkGuardFullDuplexWithRateLimitAndRedaction` (All 8 stages + 8 Secret/PII regex scans) | **4.94 µs/op** | 1,379 B/op | 23 allocs/op |

- **Zero Production Flag Pollution**: Uses an internal `responseCapture` writer instead of `net/http/httptest`.
- **Noisy-Neighbor Chaos (`TestMultiTenantNoisyNeighborChaos`)**: Under 40 concurrent slow/failing calls from `noisy-tenant`, `healthy-tenant` completes **`200/200` (100%)** at **`P99 = 220 µs`**.
- **Native Go Fuzzing (`go test -fuzz`)**: **`817,000+`** combined fuzz executions across `FuzzSchemaValidateRaw`, `FuzzHandleJSONRPC`, and `FuzzOutputGuardApply` with **0 panics**.
- **Race Safety**: Full test suite passes `go test -race` across Go `1.22`, `1.23`, and `1.24` in CI.

---

## Custom Distributed Idempotency Store

For multi-node gateways, implement `IdempotencyStore` (e.g., Redis `SET NX PX` or PostgreSQL `INSERT ... ON CONFLICT`) and plug it in via `WithIdempotency(store)`:

```go
type IdempotencyStore interface {
	Do(ctx context.Context, key string, fn func(context.Context) (json.RawMessage, error)) (json.RawMessage, bool, error)
}
```

---

## License

MIT — see [LICENSE](./LICENSE).
