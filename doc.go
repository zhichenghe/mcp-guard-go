// Package mcpguard provides zero-dependency deterministic guardrails and
// multi-tenant reliability primitives for Go MCP (Model Context Protocol,
// JSON-RPC 2.0) and AI Agent tool execution pipelines.
//
// Core capabilities (Go stdlib only):
//   - Tool access-control policies (allowlists, denylists, per-tenant rules, custom validators)
//   - Deterministic JSON Schema validation (including ParseSchema for raw MCP inputSchema)
//   - In-flight singleflight + TTL idempotency deduplication
//   - Per-session step & token budgets with automatic rollback on bulkhead/breaker rejection
//   - Per-tenant concurrency bulkhead isolation
//   - Three-state circuit breakers (Closed / Open / Half-Open)
//   - Per-tool and default execution timeouts
//   - Zero-dependency Prometheus /metrics exposition and net/http + transport-agnostic JSON-RPC adapters
package mcpguard
