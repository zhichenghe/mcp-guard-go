# Changelog

All notable changes to `mcp-guard-go` are documented in this file.

## [v0.2.0] - 2026-12-14

### Added
- **Tool Access-Control Policy (`policy.go`)**: `WithPolicy`, `WithAllowedTools`, `WithDeniedTools`, per-tenant allow/deny overrides, and custom `Validator` hooks with fail-fast `ErrToolDenied` (`-32003`).
- **Direct MCP `inputSchema` Ingestion (`schema.go`)**: `ParseSchema`, `MustParseSchema`, and `Guard.RegisterRawSchema` to load raw JSON Schema documents directly from MCP `tools/list` definitions; added `pattern`, `const`, `exclusiveMinimum`, `exclusiveMaximum`, `multipleOf`, and `uniqueItems`.
- **Execution Timeouts (`guard.go`)**: `WithTimeout` and `WithToolTimeout` mapping handler timeouts to `ErrExecutionTimeout` (`-32004`) and tracking them in the circuit breaker.
- **Zero-Dependency Observability (`metrics.go`, `guard.go`)**: `Guard.PrometheusHandler()` serving standard Prometheus 0.0.4 `/metrics`, granular rejection counters in `Stats`, and structured `WithLogger(*slog.Logger)` support.
- **Transport-Agnostic JSON-RPC Adapter (`mcp.go`)**: `Guard.HandleJSONRPC` for wrapping stdio, WebSocket, gRPC, or custom MCP servers; `X-MCP-Guard-Dedupe: hit` HTTP header on idempotency replays.
- **Resilience & Fuzz Verification**: Multi-tenant noisy-neighbor chaos test (`TestMultiTenantNoisyNeighborChaos`), native Go fuzz targets (`FuzzSchemaValidateRaw`, `FuzzHandleJSONRPC`), and micro-benchmarks.

### Fixed
- **Zero `httptest` in Production Code (`mcp.go`)**: Replaced `httptest.NewRecorder()` with an internal `responseCapture`, preventing `testing` flags from polluting user binaries.
- **Budget Atomicity (`budget.go`, `guard.go`)**: Added `BudgetTracker.Refund` so bulkhead or circuit-breaker rejections never burn phantom session steps or tokens.
- **MCP Streamable HTTP Compatibility (`mcp.go`)**: Default session extractor now reads the standard `Mcp-Session-Id` header before falling back to `X-Session-ID`.
- **JSON-RPC Fidelity (`mcp.go`)**: Preserved large integer JSON-RPC IDs (`> 2^53`) via `json.RawMessage` and fixed server error code detection (`-32603` and `-32099..-32000`).
- **Strict JSON Validation (`schema.go`)**: Rejected trailing non-whitespace tokens in `Schema.ValidateRaw`.

## [v0.1.0] - 2026-12-13

- Initial release with deterministic JSON Schema validation, singleflight + TTL idempotency store, per-session step/token budgets, per-tenant bulkhead, three-state circuit breaker, and `net/http` MCP JSON-RPC 2.0 middleware.
