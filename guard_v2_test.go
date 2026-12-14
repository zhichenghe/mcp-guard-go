package mcpguard_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mcpguard "github.com/zhichenghe/mcp-guard-go"
)

func TestPolicyAllowDenyAndTenantOverrides(t *testing.T) {
	guard := mcpguard.New(
		mcpguard.WithPolicy(mcpguard.PolicyConfig{
			AllowedTools: []string{"search_docs", "transfer_credits", "shell_exec"},
			DeniedTools:  []string{"shell_exec"}, // deny always overrides allow
			TenantAllowedTools: map[string][]string{
				"tenant-free": {"search_docs"},
			},
			TenantDeniedTools: map[string][]string{
				"tenant-restricted": {"transfer_credits"},
			},
			Validator: func(_ context.Context, call mcpguard.Call) error {
				if call.Tool == "transfer_credits" && strings.Contains(string(call.Arguments), "forbidden") {
					return errors.New("blocked recipient")
				}
				return nil
			},
		}),
	)

	noop := func(_ context.Context, _ mcpguard.Call) (json.RawMessage, error) {
		return json.RawMessage(`{"ok":true}`), nil
	}

	// Global deny overrides global allow.
	_, err := guard.Execute(context.Background(), mcpguard.Call{
		TenantID: "tenant-pro",
		Tool:     "shell_exec",
	}, noop)
	if !errors.Is(err, mcpguard.ErrToolDenied) {
		t.Fatalf("expected ErrToolDenied for globally denied tool, got %v", err)
	}

	// Free tenant cannot call transfer_credits.
	_, err = guard.Execute(context.Background(), mcpguard.Call{
		TenantID: "tenant-free",
		Tool:     "transfer_credits",
	}, noop)
	if !errors.Is(err, mcpguard.ErrToolDenied) {
		t.Fatalf("expected ErrToolDenied for tenant-free transfer_credits, got %v", err)
	}

	// Restricted tenant denied transfer_credits.
	_, err = guard.Execute(context.Background(), mcpguard.Call{
		TenantID: "tenant-restricted",
		Tool:     "transfer_credits",
	}, noop)
	if !errors.Is(err, mcpguard.ErrToolDenied) {
		t.Fatalf("expected ErrToolDenied for tenant-restricted, got %v", err)
	}

	// Custom validator rejects forbidden recipient.
	_, err = guard.Execute(context.Background(), mcpguard.Call{
		TenantID:  "tenant-pro",
		Tool:      "transfer_credits",
		Arguments: json.RawMessage(`{"to":"forbidden"}`),
	}, noop)
	if !errors.Is(err, mcpguard.ErrToolDenied) {
		t.Fatalf("expected ErrToolDenied from custom validator, got %v", err)
	}

	// Valid call passes.
	out, err := guard.Execute(context.Background(), mcpguard.Call{
		TenantID:  "tenant-pro",
		Tool:      "transfer_credits",
		Arguments: json.RawMessage(`{"to":"acct_123"}`),
	}, noop)
	if err != nil || string(out) != `{"ok":true}` {
		t.Fatalf("expected valid call to succeed, got out=%s err=%v", out, err)
	}

	stats := guard.Stats()
	if stats.PolicyRejected != 4 || stats.Allowed != 1 {
		t.Fatalf("unexpected policy stats: %+v", stats)
	}
}

func TestParseSchemaAndAdvancedKeywords(t *testing.T) {
	rawSchema := json.RawMessage(`{
		"type": "object",
		"required": ["account_id", "amount", "currency", "tags"],
		"additionalProperties": false,
		"properties": {
			"account_id": {
				"type": "string",
				"pattern": "^acct_[0-9]{4}$"
			},
			"amount": {
				"type": "number",
				"exclusiveMinimum": 0,
				"exclusiveMaximum": 10000,
				"multipleOf": 0.5
			},
			"currency": {
				"const": "USD"
			},
			"tags": {
				"type": "array",
				"minItems": 1,
				"uniqueItems": true,
				"items": { "type": "string" }
			}
		}
	}`)

	guard := mcpguard.New()
	if err := guard.RegisterRawSchema("payout", rawSchema); err != nil {
		t.Fatalf("RegisterRawSchema failed: %v", err)
	}

	noop := func(_ context.Context, _ mcpguard.Call) (json.RawMessage, error) {
		return json.RawMessage(`{"ok":true}`), nil
	}

	valid := json.RawMessage(`{"account_id":"acct_1234","amount":12.5,"currency":"USD","tags":["payroll","q4"]}`)
	if _, err := guard.Execute(context.Background(), mcpguard.Call{Tool: "payout", Arguments: valid}, noop); err != nil {
		t.Fatalf("expected valid payload to pass, got %v", err)
	}

	cases := []struct {
		name string
		arg  string
	}{
		{"pattern mismatch", `{"account_id":"bad_id","amount":12.5,"currency":"USD","tags":["a"]}`},
		{"exclusiveMinimum violated", `{"account_id":"acct_1234","amount":0,"currency":"USD","tags":["a"]}`},
		{"exclusiveMaximum violated", `{"account_id":"acct_1234","amount":10000,"currency":"USD","tags":["a"]}`},
		{"multipleOf violated", `{"account_id":"acct_1234","amount":12.3,"currency":"USD","tags":["a"]}`},
		{"const mismatch", `{"account_id":"acct_1234","amount":12.5,"currency":"EUR","tags":["a"]}`},
		{"duplicate array items", `{"account_id":"acct_1234","amount":12.5,"currency":"USD","tags":["a","a"]}`},
		{"trailing garbage JSON", `{"account_id":"acct_1234","amount":12.5,"currency":"USD","tags":["a"]} {"extra":1}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := guard.Execute(context.Background(), mcpguard.Call{
				Tool:      "payout",
				Arguments: json.RawMessage(tc.arg),
			}, noop)
			if !errors.Is(err, mcpguard.ErrSchemaValidation) {
				t.Fatalf("expected ErrSchemaValidation for %s, got %v", tc.name, err)
			}
		})
	}
}

func TestBudgetRefundOnBulkheadAndBreakerRejection(t *testing.T) {
	guard := mcpguard.New(
		mcpguard.WithBudget(mcpguard.BudgetConfig{MaxSteps: 2, MaxTokens: 1000}),
		mcpguard.WithBulkhead(mcpguard.BulkheadConfig{DefaultLimit: 1, AcquireTimeout: 0}),
		mcpguard.WithCircuitBreaker(mcpguard.BreakerConfig{FailureThreshold: 1, OpenTimeout: time.Minute}),
	)

	// 1. Hold bulkhead slot for tenant-a, then attempt a second call in sess-bh.
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = guard.Execute(context.Background(), mcpguard.Call{
			TenantID:        "tenant-a",
			SessionID:       "sess-holder",
			Tool:            "slow_tool",
			EstimatedTokens: 100,
		}, func(_ context.Context, _ mcpguard.Call) (json.RawMessage, error) {
			close(entered)
			<-release
			return json.RawMessage(`{}`), nil
		})
	}()
	<-entered

	_, err := guard.Execute(context.Background(), mcpguard.Call{
		TenantID:        "tenant-a",
		SessionID:       "sess-bh",
		Tool:            "slow_tool",
		EstimatedTokens: 500,
	}, func(_ context.Context, _ mcpguard.Call) (json.RawMessage, error) {
		return nil, nil
	})
	if !errors.Is(err, mcpguard.ErrBulkheadFull) {
		t.Fatalf("expected ErrBulkheadFull, got %v", err)
	}
	close(release)
	<-done

	if u := guard.BudgetUsage("sess-bh"); u.Steps != 0 || u.Tokens != 0 {
		t.Fatalf("expected budget refunded after bulkhead rejection, got %+v", u)
	}

	// 2. Trip circuit breaker on flaky_tool, then verify rejected call does not burn budget.
	_, _ = guard.Execute(context.Background(), mcpguard.Call{
		TenantID:  "tenant-b",
		SessionID: "sess-trip",
		Tool:      "flaky_tool",
	}, func(_ context.Context, _ mcpguard.Call) (json.RawMessage, error) {
		return nil, errors.New("boom")
	})

	_, err = guard.Execute(context.Background(), mcpguard.Call{
		TenantID:        "tenant-b",
		SessionID:       "sess-cb",
		Tool:            "flaky_tool",
		EstimatedTokens: 400,
	}, func(_ context.Context, _ mcpguard.Call) (json.RawMessage, error) {
		return json.RawMessage(`{}`), nil
	})
	if !errors.Is(err, mcpguard.ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen, got %v", err)
	}
	if u := guard.BudgetUsage("sess-cb"); u.Steps != 0 || u.Tokens != 0 {
		t.Fatalf("expected budget refunded after breaker rejection, got %+v", u)
	}
}

func TestExecutionTimeoutAndBreakerTracking(t *testing.T) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	guard := mcpguard.New(
		mcpguard.WithTimeout(200*time.Millisecond),
		mcpguard.WithToolTimeout("hung_tool", 25*time.Millisecond),
		mcpguard.WithCircuitBreaker(mcpguard.BreakerConfig{FailureThreshold: 1, OpenTimeout: time.Minute}),
		mcpguard.WithLogger(logger),
	)

	_, err := guard.Execute(context.Background(), mcpguard.Call{
		TenantID: "t1",
		Tool:     "hung_tool",
	}, func(ctx context.Context, _ mcpguard.Call) (json.RawMessage, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	if !errors.Is(err, mcpguard.ErrExecutionTimeout) {
		t.Fatalf("expected ErrExecutionTimeout, got %v", err)
	}
	if guard.BreakerState("t1", "hung_tool") != mcpguard.BreakerOpen {
		t.Fatalf("expected timeout to trip circuit breaker")
	}
	stats := guard.Stats()
	if stats.TimedOut != 1 || stats.ToolErrors != 1 {
		t.Fatalf("expected TimedOut=1 ToolErrors=1, got %+v", stats)
	}
	if !strings.Contains(logBuf.String(), "mcpguard tool execution failed") {
		t.Fatalf("expected structured slog warning on failure, got %q", logBuf.String())
	}
}

func TestHTTPMiddlewareStandardMCPSessionHeaderAndLargeID(t *testing.T) {
	var calls atomic.Int32
	downstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(string(body), `"name":"flaky"`) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32050,"message":"upstream overloaded"}}`))
			return
		}
		calls.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":9007199254740993,"result":{"content":[{"type":"text","text":"ok"}]}}`))
	})

	guard := mcpguard.New(
		mcpguard.WithDeniedTools("forbidden_tool"),
		mcpguard.WithMemoryIdempotency(time.Minute, 100),
		mcpguard.WithBudget(mcpguard.BudgetConfig{MaxSteps: 5}),
		mcpguard.WithCircuitBreaker(mcpguard.BreakerConfig{FailureThreshold: 1, OpenTimeout: time.Minute}),
	)
	handler := guard.HTTPMiddleware(downstream)

	// 1. Large integer JSON-RPC ID (> 2^53) must be preserved verbatim on policy rejection.
	denyBody := `{"jsonrpc":"2.0","id":9007199254740993,"method":"tools/call","params":{"name":"forbidden_tool","arguments":{}}}`
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(denyBody))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if !strings.Contains(rec.Body.String(), `"id":9007199254740993`) {
		t.Fatalf("expected exact large integer ID preserved, got %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `-32003`) {
		t.Fatalf("expected JSONRPCToolDenied (-32003), got %s", rec.Body.String())
	}

	// 2. Standard MCP header "Mcp-Session-Id" feeds BudgetTracker, and second call sets X-MCP-Guard-Dedupe: hit.
	okBody := `{"jsonrpc":"2.0","id":9007199254740993,"method":"tools/call","params":{"name":"echo","arguments":{}}}`
	for i := 0; i < 2; i++ {
		r := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(okBody))
		r.Header.Set("Mcp-Session-Id", "mcp-sess-42")
		r.Header.Set("X-Idempotency-Key", "idem-42")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("attempt %d: expected 200, got %d", i, w.Code)
		}
		if i == 1 && w.Header().Get(mcpguard.HeaderDedupeStatus) != "hit" {
			t.Fatalf("expected %s: hit on cached replay, got %q", mcpguard.HeaderDedupeStatus, w.Header().Get(mcpguard.HeaderDedupeStatus))
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("expected downstream called once, got %d", calls.Load())
	}
	if u := guard.BudgetUsage("mcp-sess-42"); u.Steps != 1 {
		t.Fatalf("expected Mcp-Session-Id budget steps=1, got %+v", u)
	}

	// 3. JSON-RPC server error (-32050 in -32099..-32000) must trip the circuit breaker.
	flakyBody := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"flaky","arguments":{}}}`
	r1 := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(flakyBody))
	w1 := httptest.NewRecorder()
	handler.ServeHTTP(w1, r1)
	if guard.BreakerState("", "flaky") != mcpguard.BreakerOpen {
		t.Fatalf("expected JSON-RPC -32050 server error to open circuit breaker")
	}
}

func TestHandleJSONRPCTransportAgnostic(t *testing.T) {
	guard := mcpguard.New(
		mcpguard.WithSchema("add", mcpguard.MustParseSchema(json.RawMessage(`{
			"type":"object",
			"required":["a","b"],
			"properties":{"a":{"type":"integer"},"b":{"type":"integer"}}
		}`))),
		mcpguard.WithMemoryIdempotency(time.Minute, 100),
	)

	var downstreamCalls atomic.Int32
	next := func(_ context.Context, raw []byte) ([]byte, error) {
		downstreamCalls.Add(1)
		return []byte(`{"jsonrpc":"2.0","id":7,"result":{"content":[{"type":"text","text":"3"}]}}`), nil
	}

	// Non-tools/call passes straight through.
	resp, err := guard.HandleJSONRPC(context.Background(), mcpguard.CallMeta{}, []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`), next)
	if err != nil || len(resp) == 0 || downstreamCalls.Load() != 1 {
		t.Fatalf("expected tools/list passthrough, got resp=%s err=%v calls=%d", resp, err, downstreamCalls.Load())
	}

	// Invalid args rejected without invoking next.
	bad := []byte(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"add","arguments":{"a":"oops","b":2}}}`)
	resp, err = guard.HandleJSONRPC(context.Background(), mcpguard.CallMeta{TenantID: "t1"}, bad, next)
	if err != nil || !strings.Contains(string(resp), `-32602`) || downstreamCalls.Load() != 1 {
		t.Fatalf("expected JSONRPCInvalidParams (-32602), got resp=%s err=%v calls=%d", resp, err, downstreamCalls.Load())
	}

	// Valid call deduplicated across retries.
	good := []byte(`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"add","arguments":{"a":1,"b":2}}}`)
	meta := mcpguard.CallMeta{TenantID: "t1", SessionID: "s1", IdempotencyKey: "k7"}
	for i := 0; i < 2; i++ {
		resp, err = guard.HandleJSONRPC(context.Background(), meta, good, next)
		if err != nil || !strings.Contains(string(resp), `"text":"3"`) {
			t.Fatalf("attempt %d: unexpected resp=%s err=%v", i, resp, err)
		}
	}
	if downstreamCalls.Load() != 2 {
		t.Fatalf("expected 1 passthrough + 1 deduplicated add call = 2, got %d", downstreamCalls.Load())
	}
}

func TestPrometheusMetricsHandler(t *testing.T) {
	guard := mcpguard.New(
		mcpguard.WithDeniedTools("blocked"),
		mcpguard.WithMemoryIdempotency(time.Minute, 100),
	)
	noop := func(_ context.Context, _ mcpguard.Call) (json.RawMessage, error) {
		return json.RawMessage(`{"ok":true}`), nil
	}

	_, _ = guard.Execute(context.Background(), mcpguard.Call{Tool: "blocked"}, noop)
	_, _ = guard.Execute(context.Background(), mcpguard.Call{Tool: "ok", IdempotencyKey: "k1"}, noop)
	_, _ = guard.Execute(context.Background(), mcpguard.Call{Tool: "ok", IdempotencyKey: "k1"}, noop)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	guard.PrometheusHandler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"mcp_guard_calls_total 3",
		"mcp_guard_allowed_total 1",
		"mcp_guard_dedupe_hits_total 1",
		`mcp_guard_rejections_total{reason="policy"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %q in metrics output:\n%s", want, body)
		}
	}
}

func TestMultiTenantNoisyNeighborChaos(t *testing.T) {
	guard := mcpguard.New(
		mcpguard.WithBulkhead(mcpguard.BulkheadConfig{
			DefaultLimit:   4,
			AcquireTimeout: 2 * time.Millisecond,
		}),
		mcpguard.WithTenantCircuitBreaker(mcpguard.BreakerConfig{
			FailureThreshold: 3,
			OpenTimeout:      5 * time.Second,
		}),
	)

	var wg sync.WaitGroup

	// Noisy tenant floods slow & failing calls.
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = guard.Execute(context.Background(), mcpguard.Call{
				TenantID: "noisy-tenant",
				Tool:     "search_tool",
			}, func(_ context.Context, _ mcpguard.Call) (json.RawMessage, error) {
				time.Sleep(15 * time.Millisecond)
				return nil, errors.New("upstream 503")
			})
		}()
	}

	// Healthy tenant runs 200 calls across 4 concurrent workers (within its quota)
	// while noisy-tenant floods 40 slow/failing calls, and must achieve 200/200 completion.
	const (
		healthyWorkers = 4
		callsPerWorker = 50
		healthyTotal   = healthyWorkers * callsPerWorker
	)
	latencies := make([]time.Duration, healthyTotal)
	var healthyOK atomic.Int32
	for w := 0; w < healthyWorkers; w++ {
		workerID := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < callsPerWorker; i++ {
				idx := workerID*callsPerWorker + i
				start := time.Now()
				_, err := guard.Execute(context.Background(), mcpguard.Call{
					TenantID: "healthy-tenant",
					Tool:     "search_tool",
				}, func(_ context.Context, _ mcpguard.Call) (json.RawMessage, error) {
					return json.RawMessage(`{"status":"ok"}`), nil
				})
				latencies[idx] = time.Since(start)
				if err == nil {
					healthyOK.Add(1)
				}
			}
		}()
	}

	wg.Wait()

	if healthyOK.Load() != healthyTotal {
		t.Fatalf("healthy tenant expected %d/%d completions, got %d", healthyTotal, healthyTotal, healthyOK.Load())
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p99 := latencies[int(float64(len(latencies))*0.99)]
	t.Logf("healthy tenant: %d/%d completed under noisy flood, P99=%s", healthyOK.Load(), healthyTotal, p99)
}
