<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./assets/banner-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="./assets/banner-light.svg" />
    <img alt="mcp-guard-go — Zero-Dependency Guardrails for Go MCP & AI Agents" src="./assets/banner-light.svg" width="100%" />
  </picture>

  <br /><br />

  <p>
    <a href="https://github.com/zhichenghe/mcp-guard-go/actions/workflows/ci.yml">
      <img src="https://github.com/zhichenghe/mcp-guard-go/actions/workflows/ci.yml/badge.svg" alt="CI" />
    </a>
    <a href="https://pkg.go.dev/github.com/zhichenghe/mcp-guard-go">
      <img src="https://pkg.go.dev/badge/github.com/zhichenghe/mcp-guard-go.svg" alt="Go Reference" />
    </a>
    <img src="https://img.shields.io/badge/Go-1.22%2B-00ADD8?style=flat-square&logo=go&logoColor=white" alt="Go 1.22+" />
    <img src="https://img.shields.io/badge/Dependencies-Zero_%28stdlib%29-1A7F37?style=flat-square" alt="Zero Dependencies" />
    <img src="https://img.shields.io/badge/Pipeline-707_ns%2Fop-8250DF?style=flat-square" alt="707 ns/op" />
    <a href="./LICENSE">
      <img src="https://img.shields.io/badge/License-MIT-334155?style=flat-square" alt="MIT License" />
    </a>
  </p>
</div>

**Zero-dependency deterministic guardrails, multi-tenant isolation, and reliability middleware for Go MCP (`JSON-RPC 2.0`) & AI Agent tool execution pipelines.**

> 面向 Go **MCP (`JSON-RPC 2.0`)** 与 AI Agent 工具调用链路的**零外部依赖**护栏库：单条管道集成**工具策略 ACL、原生 MCP `inputSchema` 校验、单飞+TTL 幂等去重、可回滚会话预算、多租户 Bulkhead 并发舱壁、三态熔断器 + 超时控制**，并原生提供 **HTTP / stdio 通用适配器**与**零依赖 Prometheus `/metrics` 导出**。

---

## Why `mcp-guard-go`?

Production AI Agent gateways hit six recurring failure modes that LLM prompts alone cannot prevent:

| Production Failure Mode | How `mcp-guard-go` Prevents It | Overhead |
| :--- | :--- | :---: |
| **Prompt-injected dangerous tool calls** (`shell_exec`, cross-tenant access) | **Policy ACL** (`AllowedTools`, `DeniedTools`, per-tenant overrides, custom `Validator`) | **110 ns/op** |
| **Malformed LLM arguments** reaching side-effecting APIs | **Deterministic JSON Schema** (`ParseSchema` ingests raw MCP `inputSchema`, rejects trailing JSON garbage) | fail-fast |
| **Duplicate side effects** from LLM retries, timeouts, or restarts | **Singleflight + TTL Idempotency** (dedupes in-flight bursts + cached replays, never caches errors) | **201 ns/op** |
| **Runaway ReAct loops** burning unbounded steps & tokens | **Atomic Session Budget** (`MaxSteps` & `MaxTokens`, automatically refunded if bulkhead/breaker rejects) | atomic |
| **Noisy-neighbor starvation** from one tenant's slow MCP server | **Per-Tenant Bulkhead** (isolated semaphore quotas + bounded `AcquireTimeout`) | **188 µs P99** |
| **Cascading downstream failures & hung calls** | **Per-Tenant 3-State Circuit Breaker** (`Closed → Open → Half-Open`) + **Per-Tool Timeouts** | **707 ns/op** full |

### Key Design Guarantees

- **Zero External Dependencies** — Pure Go standard library (`go.mod` has zero `require` lines; enforced in CI).
- **Zero Production Flag Pollution** — Internal lightweight HTTP response capture (never imports `net/http/httptest` in non-test code).
- **MCP Spec Fidelity** — Reads standard Streamable HTTP `Mcp-Session-Id` header, preserves exact large integer JSON-RPC IDs (`> 2^53`), and tracks JSON-RPC server errors (`-32603` & `-32099..-32000`) in circuit breakers.
- **Battle-Tested** — Verified with `go test -race`, multi-tenant chaos isolation tests, and **645k+ Go fuzz executions** (`FuzzSchemaValidateRaw` & `FuzzHandleJSONRPC`).

---

## Install

```bash
go get github.com/zhichenghe/mcp-guard-go
```

---

## Quick Start

### 1. Drop-in MCP Streamable HTTP Middleware + Prometheus `/metrics`

Wrap any MCP `net/http` server (including `mark3labs/mcp-go`, `modelcontextprotocol/go-sdk`, or custom handlers). Non-`tools/call` methods (`initialize`, `tools/list`, notifications) pass straight through untouched.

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
	mcpguard.WithLogger(slog.Default()),
)

mux := http.NewServeMux()
mux.Handle("/mcp", guard.HTTPMiddleware(mcpServerHandler))
mux.Handle("/metrics", guard.PrometheusHandler()) // zero-dependency Prometheus 0.0.4 metrics
```

### 2. Transport-Agnostic `stdio` / WebSocket / Custom MCP Wrapper

Use `Guard.HandleJSONRPC` to enforce the exact same 6-stage pipeline over line-delimited `stdio` MCP servers or custom transports:

```go
resp, err := guard.HandleJSONRPC(ctx, mcpguard.CallMeta{
	TenantID:       "tenant-acme",
	SessionID:      "stdio-sess-1",
	IdempotencyKey: "call-42",
}, rawJSONRPCFrame, downstreamHandler)
```

### 3. Direct Go Agent Tool Execution Wrapper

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

See runnable examples in [`examples/http-gateway`](./examples/http-gateway/main.go) and [`examples/stdio-guard`](./examples/stdio-guard/main.go).

---

## JSON-RPC 2.0 Error & Header Contract

| Condition | Go Sentinel Error | JSON-RPC Error Code |
| :--- | :--- | :---: |
| Invalid JSON payload | — | `-32700` (`JSONRPCParseError`) |
| Schema validation failure | `ErrSchemaValidation` (`*ValidationError`) | `-32602` (`JSONRPCInvalidParams`) |
| Session step/token budget exceeded | `ErrStepBudgetExceeded` / `ErrTokenBudgetExceeded` | `-32002` (`JSONRPCBudgetExceeded`) |
| Tool denied by ACL / custom policy | `ErrToolDenied` | `-32003` (`JSONRPCToolDenied`) |
| Tool execution timed out | `ErrExecutionTimeout` | `-32004` (`JSONRPCTimeout`) |
| Tenant concurrency bulkhead full | `ErrBulkheadFull` | `-32029` (`JSONRPCBulkheadFull`) |
| Tool circuit breaker open | `ErrCircuitOpen` | `-32053` (`JSONRPCCircuitOpen`) |

**Default HTTP Headers (`HTTPMiddleware`):**
- Request: `Mcp-Session-Id` (fallback `X-Session-ID`), `X-Tenant-ID`, `X-Idempotency-Key` (all customizable via `HTTPMiddlewareConfig`).
- Response: `X-MCP-Guard-Dedupe: hit` when served from the idempotency cache or in-flight singleflight.

---

## Benchmarks & Chaos Verification

Measured on **Apple M5 (`darwin/arm64`)** via `go test -run=^$ -bench=. -benchmem ./...`:

| Benchmark | Latency | Memory | Allocations |
| :--- | :---: | :---: | :---: |
| `BenchmarkGuardPolicyDenyFastPath` (O(1) ACL reject) | **110 ns/op** | 128 B/op | 3 allocs/op |
| `BenchmarkGuardIdempotencyHit` (TTL / singleflight hit) | **201 ns/op** | 176 B/op | 3 allocs/op |
| `BenchmarkGuardFullPipeline` (Policy + Schema + Budget + Bulkhead + Breaker) | **707 ns/op** | 1,322 B/op | 23 allocs/op |
| `BenchmarkGuardHTTPMiddleware` (end-to-end `net/http` JSON-RPC 2.0) | **3.19 µs/op** | 10,719 B/op | 74 allocs/op |

- **Noisy-Neighbor Chaos (`TestMultiTenantNoisyNeighborChaos`)**: Under 40 concurrent slow/failing calls from `noisy-tenant`, `healthy-tenant` achieves **`200/200` (100%)** completion at **`P99 = 188 µs`**, while `noisy-tenant` is isolated by its per-tenant bulkhead and tripped circuit breaker.
- **Fuzzing (`go test -fuzz`)**: `645,000+` combined fuzz executions across `FuzzSchemaValidateRaw` and `FuzzHandleJSONRPC` with **0 panics**.

---

## Custom Distributed Stores

In multi-node deployments, implement `IdempotencyStore` (e.g., backed by Redis `SET NX PX` or PostgreSQL `INSERT ... ON CONFLICT`) and plug it in via `WithIdempotency(store)`:

```go
type IdempotencyStore interface {
	Do(ctx context.Context, key string, fn func(context.Context) (json.RawMessage, error)) (json.RawMessage, bool, error)
}
```

---

## License

MIT — see [LICENSE](./LICENSE).
