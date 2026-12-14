package mcpguard

import (
	"fmt"
	"net/http"
)

// PrometheusHandler returns a zero-dependency http.Handler serving Guard metrics
// in the standard Prometheus text exposition format (version 0.0.4).
//
// Mount it directly on any net/http mux:
//
//	mux.Handle("/metrics", guard.PrometheusHandler())
func (g *Guard) PrometheusHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		s := g.Stats()
		otherRejected := uint64(0)
		known := s.PolicyRejected + s.SchemaRejected + s.RateLimitRejected + s.BudgetRejected + s.BulkheadRejected + s.BreakerRejected + s.OutputRejected
		if s.Rejected > known {
			otherRejected = s.Rejected - known
		}

		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)

		_, _ = fmt.Fprintf(w,
			"# HELP mcp_guard_calls_total Total number of tool calls evaluated by mcp-guard-go.\n"+
				"# TYPE mcp_guard_calls_total counter\n"+
				"mcp_guard_calls_total %d\n"+
				"# HELP mcp_guard_allowed_total Total number of tool calls allowed to execute downstream.\n"+
				"# TYPE mcp_guard_allowed_total counter\n"+
				"mcp_guard_allowed_total %d\n"+
				"# HELP mcp_guard_dedupe_hits_total Total number of calls satisfied from the idempotency cache or singleflight.\n"+
				"# TYPE mcp_guard_dedupe_hits_total counter\n"+
				"mcp_guard_dedupe_hits_total %d\n"+
				"# HELP mcp_guard_tool_errors_total Total number of downstream tool execution errors.\n"+
				"# TYPE mcp_guard_tool_errors_total counter\n"+
				"mcp_guard_tool_errors_total %d\n"+
				"# HELP mcp_guard_timeouts_total Total number of tool executions terminated by Guard timeout.\n"+
				"# TYPE mcp_guard_timeouts_total counter\n"+
				"mcp_guard_timeouts_total %d\n"+
				"# HELP mcp_guard_retries_total Total number of automatic Full-Jitter retry attempts performed.\n"+
				"# TYPE mcp_guard_retries_total counter\n"+
				"mcp_guard_retries_total %d\n"+
				"# HELP mcp_guard_redactions_total Total number of secret/PII redactions applied to tool outputs.\n"+
				"# TYPE mcp_guard_redactions_total counter\n"+
				"mcp_guard_redactions_total %d\n"+
				"# HELP mcp_guard_rejections_total Total number of tool calls rejected by guardrail stage.\n"+
				"# TYPE mcp_guard_rejections_total counter\n"+
				"mcp_guard_rejections_total{reason=\"policy\"} %d\n"+
				"mcp_guard_rejections_total{reason=\"schema\"} %d\n"+
				"mcp_guard_rejections_total{reason=\"rate_limit\"} %d\n"+
				"mcp_guard_rejections_total{reason=\"budget\"} %d\n"+
				"mcp_guard_rejections_total{reason=\"bulkhead\"} %d\n"+
				"mcp_guard_rejections_total{reason=\"circuit_breaker\"} %d\n"+
				"mcp_guard_rejections_total{reason=\"output\"} %d\n"+
				"mcp_guard_rejections_total{reason=\"other\"} %d\n",
			s.TotalCalls,
			s.Allowed,
			s.DedupeHits,
			s.ToolErrors,
			s.TimedOut,
			s.Retries,
			s.Redactions,
			s.PolicyRejected,
			s.SchemaRejected,
			s.RateLimitRejected,
			s.BudgetRejected,
			s.BulkheadRejected,
			s.BreakerRejected,
			s.OutputRejected,
			otherRejected,
		)
	})
}
