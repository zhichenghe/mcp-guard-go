// Package mcpguard provides zero-dependency full-duplex deterministic guardrails
// and multi-tenant reliability middleware for Go MCP (Model Context Protocol,
// JSON-RPC 2.0) and AI Agent tool execution pipelines.
//
// Core capabilities (Go 1.22+ stdlib only):
//   - Ingress tool access-control policies (allowlists, denylists, per-tenant rules, custom validators)
//   - Deterministic JSON Schema validation (including ParseSchema for raw MCP inputSchema)
//   - In-flight singleflight + TTL idempotency deduplication
//   - Per-tenant and per-tool token-bucket rate limiting
//   - Per-session step & token budgets with automatic rollback on bulkhead/breaker rejection
//   - Per-tenant concurrency bulkhead isolation
//   - Three-state circuit breakers (Closed / Open / Half-Open), execution timeouts, and Full-Jitter retries
//   - Egress output size caps, structured truncation, and deterministic Secret/PII redaction
//   - Zero-dependency Prometheus /metrics exposition plus server HTTPMiddleware,
//     outbound client http.RoundTripper, and transport-agnostic HandleJSONRPC adapters
package mcpguard
