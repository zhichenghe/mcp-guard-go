# mcp-guard-go

[![CI](https://github.com/zhichenghe/mcp-guard-go/actions/workflows/ci.yml/badge.svg)](https://github.com/zhichenghe/mcp-guard-go/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/zhichenghe/mcp-guard-go.svg)](https://pkg.go.dev/github.com/zhichenghe/mcp-guard-go)
[![Go Version](https://img.shields.io/badge/Go-1.22%2B-00ADD8?style=flat-square&logo=go&logoColor=white)](https://go.dev/)
[![Dependencies](https://img.shields.io/badge/Dependencies-Zero_(stdlib_only)-10B981?style=flat-square)](./go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-334155?style=flat-square)](./LICENSE)

**Zero-dependency deterministic guardrails and multi-tenant reliability primitives for Go MCP (`JSON-RPC 2.0`) & AI Agent tool execution pipelines.**

> 面向 Go MCP (`JSON-RPC 2.0`) 与 AI Agent 工具调用链路的零外部依赖护栏库：集成确定性 JSON Schema 参数校验、单飞+TTL 幂等去重、多租户 Bulkhead 并发舱壁、三态熔断器、会话步数/Token 预算熔断，以及即插即用的 `net/http` MCP 中间件。

---

## Why `mcp-guard-go`?

In production AI Agent systems, tool-calling gateways face five recurring failure modes:

1. **Malformed LLM arguments** slipping into high-sensitivity side-effecting tools.
2. **Duplicate side effects** caused by LLM retries, network timeouts, or agent process restarts.
3. **Noisy-neighbor starvation** when one tenant's slow tool blocks shared worker concurrency.
4. **Cascading downstream failures** when a flaky MCP tool server returns repeated 5xx/timeouts.
5. **Runaway ReAct loops** burning unbounded steps and token budgets.

`mcp-guard-go` solves all five in a single composable pipeline with **zero external dependencies**.

---

## Execution Pipeline

```mermaid
flowchart LR
    A["MCP tools/call"] --> B["1. JSON Schema Guard"]
    B --> C["2. Idempotency Singleflight + TTL"]
    C -- "Cache Hit" --> Z["Cached Output"]
    C -- "Miss" --> D["3. Session Step & Token Budget"]
    D --> E["4. Per-Tenant Bulkhead"]
    E --> F["5. 3-State Circuit Breaker"]
    F --> G["Tool Handler / Upstream MCP"]
```

- **Fail-fast validation** runs before consuming budgets or tripping circuit breakers.
- **Idempotent replays** return cached results without double-charging step/token budgets or re-triggering side effects.
- **Failed executions** are never cached in the idempotency store, keeping transient retries safe.

---

## Install

```bash
go get github.com/zhichenghe/mcp-guard-go
```

---

## Quick Start

### 1. Direct Go Tool Execution Wrapper

```go
package main

import (
	"context"
	"encoding/json"
	"fmt"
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
				"amount":     {Type: "integer", Minimum: mcpguard.Float64Ptr(1), Maximum: mcpguard.Float64Ptr(10000)},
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

	out, err := guard.Execute(context.Background(), mcpguard.Call{
		TenantID:        "tenant-acme",
		SessionID:       "sess-001",
		Tool:            "transfer_credits",
		IdempotencyKey:  "step-3-transfer",
		Arguments:       json.RawMessage(`{"account_id":"acct_123","amount":500}`),
		EstimatedTokens: 320,
	}, func(ctx context.Context, call mcpguard.Call) (json.RawMessage, error) {
		return json.RawMessage(`{"status":"completed"}`), nil
	})

	fmt.Println(string(out), err)
}
```

### 2. Drop-in MCP JSON-RPC 2.0 `net/http` Middleware

`guard.HTTPMiddleware(next)` intercepts JSON-RPC 2.0 `tools/call` requests, enforces the full guard pipeline, and passes all other MCP methods (`initialize`, `tools/list`, notifications) straight through.

```go
mux := http.NewServeMux()
mux.Handle("/mcp", guard.HTTPMiddleware(mcpServerHandler))
```

By default, metadata is read from `X-Tenant-ID`, `X-Session-ID`, and `X-Idempotency-Key` headers (all customizable via `HTTPMiddlewareConfig`). See [examples/http-gateway/main.go](./examples/http-gateway/main.go) for a complete runnable server.

### JSON-RPC 2.0 Error Mapping

| Guard Error | JSON-RPC Code | Meaning |
| :--- | :---: | :--- |
| `ErrSchemaValidation` | `-32602` | Invalid tool arguments |
| `ErrStepBudgetExceeded` / `ErrTokenBudgetExceeded` | `-32002` | Session budget exhausted |
| `ErrBulkheadFull` | `-32029` | Tenant concurrency bulkhead full |
| `ErrCircuitOpen` | `-32053` | Tool circuit breaker open |

---

## Extensibility

- **Distributed Idempotency**: Implement the single-method `IdempotencyStore` interface to plug in Redis or PostgreSQL (`INSERT ... ON CONFLICT`) in multi-node deployments.
- **Observability Hooks**: Pass `WithHooks(Hooks{OnReject, OnDedupeHit, OnComplete})` to export Prometheus metrics, OpenTelemetry spans, or `log/slog` structured logs.

---

## Benchmarks & Race Verification

Verified race-free under `go test -race -v -cover ./...` (zero data races).

Measured on Apple M5 (`darwin/arm64`, 10 cores) via `go test -bench=. -benchmem ./...`:

| Benchmark | Latency | Allocations |
| :--- | ---: | ---: |
| `BenchmarkGuardExecuteAllow-10` (Schema + Budget + Bulkhead + Circuit Breaker) | **870.2 ns/op** | 1340 B/op · 25 allocs/op |
| `BenchmarkGuardIdempotencyHit-10` (Idempotent Replay) | **203.3 ns/op** | 176 B/op · 3 allocs/op |

---

## License

[MIT](./LICENSE) © 2026 Zhicheng He
