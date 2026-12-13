// Package mcpguard provides zero-dependency deterministic guardrails and
// multi-tenant reliability primitives for Go MCP (Model Context Protocol,
// JSON-RPC 2.0) and AI Agent tool execution pipelines.
//
// Core capabilities:
//   - Deterministic JSON Schema argument validation before side effects run
//   - In-flight singleflight + TTL idempotency deduplication
//   - Per-tenant Bulkhead concurrency isolation against noisy-neighbor tools
//   - Three-state (Closed / Open / Half-Open) per-tool circuit breaker
//   - Per-session MaxSteps and MaxTokens budget enforcement
//   - Drop-in net/http middleware for JSON-RPC 2.0 MCP "tools/call" endpoints
package mcpguard
