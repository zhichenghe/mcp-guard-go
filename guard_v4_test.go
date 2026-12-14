package mcpguard_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	mcpguard "github.com/zhichenghe/mcp-guard-go"
)

func TestMCPToolIsErrorNotCachedAndTripsBreaker(t *testing.T) {
	var downstreamCalls atomic.Int32
	downstream := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := downstreamCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if n <= 2 {
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"db timeout"}],"isError":true}}`))
			return
		}
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"recovered"}]}}`))
	})

	guard := mcpguard.New(
		mcpguard.WithMemoryIdempotency(time.Minute, 100),
		mcpguard.WithCircuitBreaker(mcpguard.BreakerConfig{
			FailureThreshold: 2,
			OpenTimeout:      time.Minute,
		}),
	)
	handler := guard.HTTPMiddleware(downstream)
	body := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"query_db","arguments":{}}}`

	// 1st call returns MCP result.isError=true: must forward exact body, NOT cache it.
	for i := 1; i <= 2; i++ {
		req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
		req.Header.Set("X-Idempotency-Key", "same-key")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"isError":true`) {
			t.Fatalf("attempt %d: expected forwarded isError body, got %d %s", i, rec.Code, rec.Body.String())
		}
		if rec.Header().Get(mcpguard.HeaderDedupeStatus) == "hit" {
			t.Fatalf("attempt %d: failed isError=true response must never be served from idempotency cache", i)
		}
	}

	if downstreamCalls.Load() != 2 {
		t.Fatalf("expected both attempts to execute downstream (no caching of isError=true), got %d", downstreamCalls.Load())
	}
	if guard.BreakerState("", "query_db") != mcpguard.BreakerOpen {
		t.Fatalf("expected 2 consecutive MCP isError=true responses to trip circuit breaker")
	}

	// 3rd call is fast-rejected by open circuit breaker (-32053).
	req3 := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
	req3.Header.Set("X-Idempotency-Key", "same-key")
	rec3 := httptest.NewRecorder()
	handler.ServeHTTP(rec3, req3)
	if !strings.Contains(rec3.Body.String(), "-32053") {
		t.Fatalf("expected circuit breaker open (-32053), got %s", rec3.Body.String())
	}
}

func TestHTTPMiddlewareAndRoundTripperSSEStreaming(t *testing.T) {
	var serverCalls atomic.Int32
	sseHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		serverCalls.Add(1)
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Error("expected HTTPMiddleware ResponseWriter to implement http.Flusher for SSE")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("event: message\ndata: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\"}\n\n"))
		if ok {
			flusher.Flush()
		}
		_, _ = w.Write([]byte("event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"content\":[{\"type\":\"text\",\"text\":\"done\"}]}}\n\n"))
		if ok {
			flusher.Flush()
		}
	})

	guard := mcpguard.New(
		mcpguard.WithMemoryIdempotency(time.Minute, 100),
		mcpguard.WithAllowedTools("long_running_tool"),
	)
	mw := guard.HTTPMiddleware(sseHandler)

	body := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"long_running_tool","arguments":{}}}`
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
		req.Header.Set("X-Idempotency-Key", "sse-key")
		rec := httptest.NewRecorder()
		mw.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK || !strings.Contains(rec.Header().Get("Content-Type"), "text/event-stream") {
			t.Fatalf("attempt %d: expected live SSE response, got %d %q", i, rec.Code, rec.Header().Get("Content-Type"))
		}
		if !rec.Flushed {
			t.Fatalf("attempt %d: expected Flush() forwarded to underlying ResponseWriter", i)
		}
		if !strings.Contains(rec.Body.String(), "notifications/progress") || !strings.Contains(rec.Body.String(), `"text":"done"`) {
			t.Fatalf("attempt %d: missing SSE frames in body: %s", i, rec.Body.String())
		}
	}
	if serverCalls.Load() != 2 {
		t.Fatalf("live SSE stream must not cache empty nil entry in idempotency store, got serverCalls=%d", serverCalls.Load())
	}

	// Verify outbound RoundTripper hands live SSE streams directly back without buffering.
	base := roundTripperFunc(func(_ *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader("data: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\n\n")),
		}, nil
	})
	client := &http.Client{Transport: guard.RoundTripper(base)}
	req, _ := http.NewRequest(http.MethodPost, "http://mcp.local/mcp", bytes.NewReader([]byte(body)))
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("RoundTripper SSE failed: %v", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if !strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") || !strings.Contains(string(raw), `"result":{}`) {
		t.Fatalf("unexpected RoundTripper SSE response: hdr=%v body=%s", resp.Header, raw)
	}
}

func TestJSONRPCBatchRequests(t *testing.T) {
	guard := mcpguard.New(
		mcpguard.WithDeniedTools("shell_exec"),
		mcpguard.WithSchema("echo", mcpguard.MustParseSchema(json.RawMessage(`{
			"type": "object",
			"required": ["msg"],
			"properties": {"msg": {"type": "string", "minLength": 1}}
		}`))),
	)

	// 1. HandleJSONRPC processes batch array cleanly.
	batch := []byte(`[
		{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"echo","arguments":{"msg":"hi"}}},
		{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"shell_exec","arguments":{}}}
	]`)
	out, err := guard.HandleJSONRPC(context.Background(), mcpguard.CallMeta{TenantID: "t1"}, batch, func(_ context.Context, _ []byte) ([]byte, error) {
		return []byte(`{"jsonrpc":"2.0","id":1,"result":{"ok":true}}`), nil
	})
	if err != nil {
		t.Fatalf("HandleJSONRPC batch failed: %v", err)
	}
	var resps []json.RawMessage
	if err := json.Unmarshal(out, &resps); err != nil || len(resps) != 2 {
		t.Fatalf("expected 2 batch responses, got %s (err=%v)", out, err)
	}
	if !strings.Contains(string(resps[0]), `"ok":true`) || !strings.Contains(string(resps[1]), `-32003`) {
		t.Fatalf("unexpected batch responses: [0]=%s [1]=%s", resps[0], resps[1])
	}

	// 2. HTTPMiddleware prechecks batch and blocks denied tool fail-fast.
	var downstreamHits atomic.Int32
	mw := guard.HTTPMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		downstreamHits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`[{"jsonrpc":"2.0","id":1,"result":{}}]`))
	}))

	recDeny := httptest.NewRecorder()
	mw.ServeHTTP(recDeny, httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(batch)))
	if !strings.Contains(recDeny.Body.String(), "-32003") || downstreamHits.Load() != 0 {
		t.Fatalf("expected HTTP batch policy block without hitting downstream, body=%s hits=%d", recDeny.Body.String(), downstreamHits.Load())
	}

	validBatch := []byte(`[{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"echo","arguments":{"msg":"ok"}}}]`)
	recOK := httptest.NewRecorder()
	mw.ServeHTTP(recOK, httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(validBatch)))
	if recOK.Code != http.StatusOK || downstreamHits.Load() != 1 {
		t.Fatalf("expected valid HTTP batch forwarded, code=%d hits=%d", recOK.Code, downstreamHits.Load())
	}
}

func TestRealWorldFastMCPAndZodSchemas(t *testing.T) {
	// Typical Pydantic / FastMCP / Zod MCP tools/list inputSchema using union types, anyOf, oneOf, nullable.
	raw := json.RawMessage(`{
		"type": "object",
		"required": ["id"],
		"properties": {
			"id": {
				"anyOf": [
					{"type": "integer", "minimum": 1},
					{"type": "string", "pattern": "^usr_[0-9]+$"}
				]
			},
			"nickname": {
				"type": ["string", "null"],
				"maxLength": 20
			},
			"score": {
				"type": "number",
				"nullable": true
			},
			"selector": {
				"oneOf": [
					{"type": "object", "required": ["email"], "additionalProperties": false, "properties": {"email": {"type": "string"}}},
					{"type": "object", "required": ["phone"], "additionalProperties": false, "properties": {"phone": {"type": "string"}}}
				]
			}
		}
	}`)

	schema, err := mcpguard.ParseSchema(raw)
	if err != nil {
		t.Fatalf("ParseSchema failed on real-world FastMCP/Zod schema: %v", err)
	}

	validCases := []string{
		`{"id": 42, "nickname": null, "score": null, "selector": {"email": "a@b.com"}}`,
		`{"id": "usr_100", "nickname": "neo", "score": 9.5, "selector": {"phone": "123"}}`,
	}
	for _, tc := range validCases {
		if err := schema.ValidateRaw(json.RawMessage(tc)); err != nil {
			t.Fatalf("expected valid payload %s to pass, got %v", tc, err)
		}
	}

	invalidCases := []string{
		`{"id": "bad_id"}`,             // violates anyOf
		`{"id": 1, "nickname": 12345}`, // violates type: ["string","null"]
		`{"id": 1, "selector": {"email": "a@b.com", "phone": "123"}}`, // matches neither oneOf branch
		`{"id": 1, "selector": {}}`,                                   // matches 0 oneOf branches
	}
	for _, tc := range invalidCases {
		if err := schema.ValidateRaw(json.RawMessage(tc)); !errors.Is(err, mcpguard.ErrSchemaValidation) {
			t.Fatalf("expected ErrSchemaValidation for %s, got %v", tc, err)
		}
	}
}

func TestBoundedMemoryEvictionStores(t *testing.T) {
	// 1. BudgetTracker bounds active sessions to MaxSessions and expires after SessionTTL.
	bt := mcpguard.NewBudgetTracker(mcpguard.BudgetConfig{
		MaxSteps:    10,
		MaxSessions: 5,
		SessionTTL:  25 * time.Millisecond,
	})
	for i := 0; i < 20; i++ {
		if err := bt.Reserve(fmt.Sprintf("sess-%d", i), 10); err != nil {
			t.Fatalf("reserve %d failed: %v", i, err)
		}
	}
	if active := bt.ActiveSessions(); active > 5 {
		t.Fatalf("expected BudgetTracker bounded to <=5 sessions, got %d", active)
	}
	time.Sleep(35 * time.Millisecond)
	if u := bt.Usage("sess-19"); u.Steps != 0 {
		t.Fatalf("expected expired session usage reset to 0, got %+v", u)
	}

	// 2. RateLimiter bounds buckets under high tenant churn without erroring healthy tenants.
	rl := mcpguard.NewRateLimiter(mcpguard.RateLimitConfig{
		DefaultRPS:   100,
		DefaultBurst: 5,
		MaxBuckets:   5,
		IdleTTL:      time.Millisecond,
	})
	for i := 0; i < 25; i++ {
		if err := rl.Allow(context.Background(), fmt.Sprintf("tenant-%d", i), "tool"); err != nil {
			t.Fatalf("rate limiter failed for tenant-%d: %v", i, err)
		}
	}

	// 3. CircuitBreaker evicts idle Closed buckets while preserving Open circuits.
	cb := mcpguard.NewCircuitBreaker(mcpguard.BreakerConfig{
		FailureThreshold: 1,
		OpenTimeout:      time.Minute,
		MaxBuckets:       4,
		IdleTTL:          time.Millisecond,
	})
	rec, err := cb.Allow("broken-tool")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	rec(false) // trips broken-tool to Open
	for i := 0; i < 15; i++ {
		r, aErr := cb.Allow(fmt.Sprintf("healthy-%d", i))
		if aErr != nil {
			t.Fatalf("unexpected error for healthy-%d: %v", i, aErr)
		}
		r(true)
	}
	if cb.State("broken-tool") != mcpguard.BreakerOpen {
		t.Fatalf("open circuit breaker must never be evicted under bucket pressure")
	}
}
