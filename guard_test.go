package mcpguard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSchemaValidation(t *testing.T) {
	schema := &Schema{
		Type:                 "object",
		Required:             []string{"account_id", "amount", "currency"},
		AdditionalProperties: BoolPtr(false),
		Properties: map[string]*Schema{
			"account_id": {Type: "string", MinLength: IntPtr(3), MaxLength: IntPtr(16)},
			"amount":     {Type: "integer", Minimum: Float64Ptr(1), Maximum: Float64Ptr(1000)},
			"currency":   {Type: "string", Enum: []any{"USD", "CNY"}},
			"tags": {
				Type:     "array",
				MinItems: IntPtr(1),
				MaxItems: IntPtr(3),
				Items:    &Schema{Type: "string", MinLength: IntPtr(2)},
			},
			"meta": {
				Type:     "object",
				Required: []string{"source"},
				Properties: map[string]*Schema{
					"source": {Type: "string"},
				},
			},
		},
	}

	valid := json.RawMessage(`{
		"account_id": "acct_123",
		"amount": 500,
		"currency": "CNY",
		"tags": ["vip", "urgent"],
		"meta": {"source": "agent"}
	}`)
	if err := schema.ValidateRaw(valid); err != nil {
		t.Fatalf("expected valid payload, got %v", err)
	}

	cases := []struct {
		name string
		raw  string
	}{
		{"missing required", `{"account_id":"acct_123","amount":10}`},
		{"non-integer amount", `{"account_id":"acct_123","amount":10.5,"currency":"USD"}`},
		{"below min", `{"account_id":"acct_123","amount":0,"currency":"USD"}`},
		{"invalid enum", `{"account_id":"acct_123","amount":10,"currency":"EUR"}`},
		{"additional property", `{"account_id":"acct_123","amount":10,"currency":"USD","hack":true}`},
		{"short string", `{"account_id":"ab","amount":10,"currency":"USD"}`},
		{"nested missing required", `{"account_id":"acct_123","amount":10,"currency":"USD","meta":{}}`},
		{"array item invalid", `{"account_id":"acct_123","amount":10,"currency":"USD","tags":["x"]}`},
		{"malformed json", `{"account_id":`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := schema.ValidateRaw(json.RawMessage(tc.raw))
			if !errors.Is(err, ErrSchemaValidation) {
				t.Fatalf("expected ErrSchemaValidation, got %v", err)
			}
		})
	}
}

func TestIdempotencySingleflightAndRetry(t *testing.T) {
	var calls atomic.Int32
	g := New(
		WithMemoryIdempotency(time.Minute, 100),
		WithBudget(BudgetConfig{MaxSteps: 1}),
	)

	const concurrency = 30
	var wg sync.WaitGroup
	start := make(chan struct{})
	results := make([]string, concurrency)
	errs := make([]error, concurrency)

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			out, err := g.Execute(context.Background(), Call{
				TenantID:       "tenant-a",
				SessionID:      "sess-1",
				Tool:           "charge_card",
				IdempotencyKey: "req-42",
			}, func(ctx context.Context, call Call) (json.RawMessage, error) {
				calls.Add(1)
				time.Sleep(15 * time.Millisecond)
				return json.RawMessage(`{"status":"ok"}`), nil
			})
			results[idx] = string(out)
			errs[idx] = err
		}(i)
	}

	close(start)
	wg.Wait()

	if got := calls.Load(); got != 1 {
		t.Fatalf("expected handler to execute exactly once, got %d", got)
	}
	for i := 0; i < concurrency; i++ {
		if errs[i] != nil {
			t.Fatalf("goroutine %d failed: %v", i, errs[i])
		}
		if results[i] != `{"status":"ok"}` {
			t.Fatalf("goroutine %d unexpected result: %s", i, results[i])
		}
	}

	// Sequential replay must also return cached output without exceeding MaxSteps=1.
	out, err := g.Execute(context.Background(), Call{
		TenantID:       "tenant-a",
		SessionID:      "sess-1",
		Tool:           "charge_card",
		IdempotencyKey: "req-42",
	}, func(ctx context.Context, call Call) (json.RawMessage, error) {
		t.Fatal("handler must not be re-invoked on idempotent replay")
		return nil, nil
	})
	if err != nil {
		t.Fatalf("unexpected replay error: %v", err)
	}
	if string(out) != `{"status":"ok"}` {
		t.Fatalf("unexpected replay output: %s", out)
	}
	if usage := g.BudgetUsage("sess-1"); usage.Steps != 1 {
		t.Fatalf("expected budget steps=1 after deduped replays, got %d", usage.Steps)
	}
}

func TestIdempotencyDoesNotCacheErrors(t *testing.T) {
	g := New(WithMemoryIdempotency(time.Minute, 100))
	var attempts atomic.Int32

	call := Call{TenantID: "t1", Tool: "fetch", IdempotencyKey: "k1"}
	_, err := g.Execute(context.Background(), call, func(ctx context.Context, c Call) (json.RawMessage, error) {
		attempts.Add(1)
		return nil, errors.New("temporary 503")
	})
	if err == nil {
		t.Fatal("expected first attempt to fail")
	}

	out, err := g.Execute(context.Background(), call, func(ctx context.Context, c Call) (json.RawMessage, error) {
		attempts.Add(1)
		return json.RawMessage(`{"ok":true}`), nil
	})
	if err != nil {
		t.Fatalf("expected retry to succeed, got %v", err)
	}
	if string(out) != `{"ok":true}` || attempts.Load() != 2 {
		t.Fatalf("unexpected retry outcome: out=%s attempts=%d", out, attempts.Load())
	}
}

func TestBulkheadNoisyNeighborIsolation(t *testing.T) {
	g := New(WithBulkhead(BulkheadConfig{
		DefaultLimit:   4,
		AcquireTimeout: 5 * time.Millisecond,
	}))

	releaseSlow := make(chan struct{})
	var slowEntered sync.WaitGroup
	slowEntered.Add(4)

	// Saturate noisy tenant's bulkhead with 4 blocked slow calls.
	var noisyWG sync.WaitGroup
	for i := 0; i < 4; i++ {
		noisyWG.Add(1)
		go func() {
			defer noisyWG.Done()
			_, _ = g.Execute(context.Background(), Call{
				TenantID: "noisy-tenant",
				Tool:     "slow_tool",
			}, func(ctx context.Context, call Call) (json.RawMessage, error) {
				slowEntered.Done()
				<-releaseSlow
				return json.RawMessage(`{}`), nil
			})
		}()
	}
	slowEntered.Wait()

	// 5th concurrent call for noisy tenant must be rejected with ErrBulkheadFull.
	_, err := g.Execute(context.Background(), Call{
		TenantID: "noisy-tenant",
		Tool:     "slow_tool",
	}, func(ctx context.Context, call Call) (json.RawMessage, error) {
		return json.RawMessage(`{}`), nil
	})
	if !errors.Is(err, ErrBulkheadFull) {
		t.Fatalf("expected ErrBulkheadFull for noisy tenant, got %v", err)
	}

	// Meanwhile, healthy tenant must finish 200/200 calls without interference.
	var healthyOK atomic.Int32
	var healthyWG sync.WaitGroup
	for i := 0; i < 200; i++ {
		healthyWG.Add(1)
		go func() {
			defer healthyWG.Done()
			_, err := g.Execute(context.Background(), Call{
				TenantID: "healthy-tenant",
				Tool:     "fast_tool",
			}, func(ctx context.Context, call Call) (json.RawMessage, error) {
				return json.RawMessage(`{"healthy":true}`), nil
			})
			if err == nil {
				healthyOK.Add(1)
			}
		}()
	}
	healthyWG.Wait()
	close(releaseSlow)
	noisyWG.Wait()

	if healthyOK.Load() != 200 {
		t.Fatalf("expected 200/200 healthy tenant calls to succeed, got %d", healthyOK.Load())
	}
}

func TestCircuitBreakerLifecycle(t *testing.T) {
	now := time.Now()
	cb := NewCircuitBreaker(BreakerConfig{
		FailureThreshold:    2,
		OpenTimeout:         10 * time.Second,
		HalfOpenMaxRequests: 1,
		SuccessThreshold:    1,
	})
	cb.now = func() time.Time { return now }

	g := New()
	g.breaker = cb

	failHandler := func(ctx context.Context, c Call) (json.RawMessage, error) {
		return nil, errors.New("upstream 503")
	}
	okHandler := func(ctx context.Context, c Call) (json.RawMessage, error) {
		return json.RawMessage(`{"ok":true}`), nil
	}

	// 2 consecutive failures open the circuit.
	for i := 0; i < 2; i++ {
		_, _ = g.Execute(context.Background(), Call{Tool: "search"}, failHandler)
	}
	if st := g.BreakerState("", "search"); st != BreakerOpen {
		t.Fatalf("expected BreakerOpen, got %s", st)
	}

	// Immediate call is rejected fast with ErrCircuitOpen.
	_, err := g.Execute(context.Background(), Call{Tool: "search"}, okHandler)
	if !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen, got %v", err)
	}

	// Advance clock past OpenTimeout -> Half-Open probe succeeds -> Closed.
	now = now.Add(11 * time.Second)
	if st := g.BreakerState("", "search"); st != BreakerHalfOpen {
		t.Fatalf("expected BreakerHalfOpen, got %s", st)
	}
	if _, err := g.Execute(context.Background(), Call{Tool: "search"}, okHandler); err != nil {
		t.Fatalf("expected half-open probe to succeed, got %v", err)
	}
	if st := g.BreakerState("", "search"); st != BreakerClosed {
		t.Fatalf("expected BreakerClosed after successful probe, got %s", st)
	}
}

func TestBudgetEnforcement(t *testing.T) {
	g := New(WithBudget(BudgetConfig{
		MaxSteps:  2,
		MaxTokens: 100,
	}))
	noop := func(ctx context.Context, c Call) (json.RawMessage, error) {
		return json.RawMessage(`{}`), nil
	}

	if _, err := g.Execute(context.Background(), Call{SessionID: "s1", Tool: "t", EstimatedTokens: 60}, noop); err != nil {
		t.Fatalf("step 1 failed: %v", err)
	}
	// Exceeds token budget (60 + 50 > 100).
	if _, err := g.Execute(context.Background(), Call{SessionID: "s1", Tool: "t", EstimatedTokens: 50}, noop); !errors.Is(err, ErrTokenBudgetExceeded) {
		t.Fatalf("expected ErrTokenBudgetExceeded, got %v", err)
	}
	// Within token budget (60 + 40 <= 100), uses step 2.
	if _, err := g.Execute(context.Background(), Call{SessionID: "s1", Tool: "t", EstimatedTokens: 40}, noop); err != nil {
		t.Fatalf("step 2 failed: %v", err)
	}
	// Exceeds step budget (3 > 2).
	if _, err := g.Execute(context.Background(), Call{SessionID: "s1", Tool: "t", EstimatedTokens: 0}, noop); !errors.Is(err, ErrStepBudgetExceeded) {
		t.Fatalf("expected ErrStepBudgetExceeded, got %v", err)
	}
}

func TestHTTPMiddlewareMCP(t *testing.T) {
	var (
		downstreamCalls atomic.Int32
		return500       atomic.Bool
	)
	downstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls.Add(1)
		if return500.Load() {
			http.Error(w, `{"error":"internal failure"}`, http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"done"}]}}`))
	})

	g := New(
		WithSchema("get_weather", &Schema{
			Type:     "object",
			Required: []string{"city"},
			Properties: map[string]*Schema{
				"city": {Type: "string", MinLength: IntPtr(2)},
			},
		}),
		WithMemoryIdempotency(time.Minute, 100),
		WithBudget(BudgetConfig{MaxSteps: 3}),
		WithCircuitBreaker(BreakerConfig{FailureThreshold: 2, OpenTimeout: time.Minute}),
	)

	handler := g.HTTPMiddleware(downstream)

	post := func(payload string, headers map[string]string) (*httptest.ResponseRecorder, map[string]any) {
		req := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewBufferString(payload))
		req.Header.Set("Content-Type", "application/json")
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		var out map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		return rec, out
	}

	// 1. tools/list passes straight through without affecting budget.
	_, _ = post(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`, map[string]string{"X-Session-ID": "s1"})
	if downstreamCalls.Load() != 1 {
		t.Fatalf("expected tools/list passthrough")
	}

	// 2. Invalid tools/call rejected with -32602 before reaching downstream.
	_, errResp := post(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"get_weather","arguments":{"city":"A"}}}`, map[string]string{"X-Session-ID": "s1"})
	errObj, ok := errResp["error"].(map[string]any)
	if !ok || int(errObj["code"].(float64)) != JSONRPCInvalidParams {
		t.Fatalf("expected JSON-RPC -32602, got %v", errResp)
	}
	if downstreamCalls.Load() != 1 {
		t.Fatalf("invalid call should not reach downstream")
	}

	// 3. Valid idempotent tools/call executes once and replays cached response.
	validBody := `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"get_weather","arguments":{"city":"Shanghai"}}}`
	hdrs := map[string]string{"X-Tenant-ID": "t1", "X-Session-ID": "s1", "X-Idempotency-Key": "idem-1"}
	_, resp1 := post(validBody, hdrs)
	_, resp2 := post(validBody, hdrs)
	if resp1["result"] == nil || resp2["result"] == nil {
		t.Fatalf("expected valid results, got %v / %v", resp1, resp2)
	}
	if downstreamCalls.Load() != 2 {
		t.Fatalf("expected downstream to be called once for idempotent replay, total=%d", downstreamCalls.Load())
	}

	// 4. Downstream 500s trip the circuit breaker -> subsequent call gets -32053.
	return500.Store(true)
	rec1, _ := post(`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"flaky_tool","arguments":{}}}`, map[string]string{"X-Session-ID": "s2"})
	rec2, _ := post(`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"flaky_tool","arguments":{}}}`, map[string]string{"X-Session-ID": "s2"})
	if rec1.Code != http.StatusInternalServerError || rec2.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 forwarding, got %d / %d", rec1.Code, rec2.Code)
	}
	_, openResp := post(`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"flaky_tool","arguments":{}}}`, map[string]string{"X-Session-ID": "s2"})
	openErr, ok := openResp["error"].(map[string]any)
	if !ok || int(openErr["code"].(float64)) != JSONRPCCircuitOpen {
		t.Fatalf("expected JSON-RPC -32053 circuit open, got %v", openResp)
	}
}

func BenchmarkGuardExecuteAllow(b *testing.B) {
	g := New(
		WithSchema("query_db", &Schema{
			Type:     "object",
			Required: []string{"table", "limit"},
			Properties: map[string]*Schema{
				"table": {Type: "string", MinLength: IntPtr(1)},
				"limit": {Type: "integer", Minimum: Float64Ptr(1), Maximum: Float64Ptr(100)},
			},
		}),
		WithBulkhead(BulkheadConfig{DefaultLimit: 64}),
		WithCircuitBreaker(BreakerConfig{FailureThreshold: 10}),
		WithBudget(BudgetConfig{MaxSteps: 10_000_000}),
	)

	call := Call{
		TenantID:  "tenant-bench",
		SessionID: "sess-bench",
		Tool:      "query_db",
		Arguments: json.RawMessage(`{"table":"orders","limit":20}`),
	}
	handler := func(ctx context.Context, c Call) (json.RawMessage, error) {
		return json.RawMessage(`{"rows":20}`), nil
	}
	ctx := context.Background()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := g.Execute(ctx, call, handler); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkGuardIdempotencyHit(b *testing.B) {
	g := New(WithMemoryIdempotency(time.Minute, 1000))
	call := Call{
		TenantID:       "tenant-bench",
		Tool:           "transfer",
		IdempotencyKey: "fixed-key",
	}
	handler := func(ctx context.Context, c Call) (json.RawMessage, error) {
		return json.RawMessage(`{"status":"ok"}`), nil
	}
	ctx := context.Background()
	if _, err := g.Execute(ctx, call, handler); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := g.Execute(ctx, call, handler); err != nil {
				b.Fatal(err)
			}
		}
	})
}
