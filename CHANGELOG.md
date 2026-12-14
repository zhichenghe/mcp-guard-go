# Changelog

All notable changes to `mcp-guard-go` are documented in this file.

## [v0.3.0] - 2026-12-14

### Added
- **Per-Tenant & Per-Tool Token-Bucket Rate Limiter (`ratelimit.go`)**: `WithRateLimit(RateLimitConfig{...})` supporting sustained RPS + burst quotas, tenant/tool overrides, optional `KeyByTool` isolation, and bounded `WaitTimeout` with zero background goroutines (`ErrRateLimited`, JSON-RPC `-32028`).
- **Egress Output Guardrails & Secret/PII Redaction (`output.go`)**: `WithOutputGuard(OutputGuardConfig{...})` enforcing `MaxOutputBytes` (strict `ErrOutputTooLarge` `-32005` or structured JSON truncation) plus built-in deterministic redaction for API keys (`sk-...`), GitHub tokens, AWS keys, Bearer JWTs, PEM private keys, emails, payment cards, mobile numbers, and custom regex rules — executed **before** idempotency caching so raw secrets are never cached.
- **Full-Jitter Exponential Backoff Retries (`retry.go`)**: `WithRetry(RetryConfig{...})` using Go 1.22+ `math/rand/v2` Full Jitter; safely retries only idempotent calls (`IdempotencyKey != ""`), explicitly allowlisted `RetryableTools`, or opt-in `RetryAll`.
- **Outbound MCP Client `http.RoundTripper` (`client.go`)**: `Guard.RoundTripper(base)` wraps any Go `http.Client` (including `mark3labs/mcp-go` and `modelcontextprotocol/go-sdk` HTTP clients) with full-duplex ingress + egress guardrails in one line.
- **Expanded Prometheus Metrics (`metrics.go`)**: Added `mcp_guard_retries_total`, `mcp_guard_redactions_total`, `reason="rate_limit"`, and `reason="output"` counters.
- **Visual Blueprint & Examples**: Added Dark/Light Full-Duplex Architecture Blueprint SVGs (`assets/architecture-*.svg`), `examples/client-roundtripper`, and `FuzzOutputGuardApply`.

## [v0.2.0] - 2026-12-14

### Added
- **Tool Access-Control Policy (`policy.go`)**: `WithPolicy`, `WithAllowedTools`, `WithDeniedTools`, per-tenant allow/deny overrides, and custom `Validator` hooks (`ErrToolDenied`, `-32003`).
- **Direct MCP `inputSchema` Ingestion (`schema.go`)**: `ParseSchema`, `MustParseSchema`, and `Guard.RegisterRawSchema`; added `pattern`, `const`, `exclusiveMinimum`, `exclusiveMaximum`, `multipleOf`, and `uniqueItems`.
- **Execution Timeouts (`guard.go`)**: `WithTimeout` and `WithToolTimeout` (`ErrExecutionTimeout`, `-32004`).
- **Zero-Dependency Observability (`metrics.go`, `guard.go`)**: `Guard.PrometheusHandler()` serving Prometheus 0.0.4 `/metrics`, granular rejection counters, and `WithLogger(*slog.Logger)`.
- **Transport-Agnostic JSON-RPC Adapter (`mcp.go`)**: `Guard.HandleJSONRPC` for stdio/WebSocket/gRPC MCP servers and `X-MCP-Guard-Dedupe: hit` HTTP header.

### Fixed
- Removed `net/http/httptest` from production code (`mcp.go`) via internal `responseCapture`.
- Added atomic `BudgetTracker.Refund` on bulkhead/breaker rejections.
- Added `Mcp-Session-Id` header support, exact large integer JSON-RPC ID preservation (`> 2^53`), JSON-RPC server error detection (`-32603` & `-32099..-32000`), and trailing JSON token rejection.

## [v0.1.0] - 2026-12-13

- Initial release with deterministic JSON Schema validation, singleflight + TTL idempotency, session budgets, per-tenant bulkhead, three-state circuit breaker, and `net/http` MCP middleware.
