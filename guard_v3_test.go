package mcpguard_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	mcpguard "github.com/zhichenghe/mcp-guard-go"
)

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestRateLimitPerTenantAndToolBurst(t *testing.T) {
	guard := mcpguard.New(
		mcpguard.WithRateLimit(mcpguard.RateLimitConfig{
			DefaultRPS:   10,
			DefaultBurst: 2,
			TenantLimits: map[string]mcpguard.RateQuota{
				"tenant-vip": {RPS: 100, Burst: 5},
			},
			ToolLimits: map[string]mcpguard.RateQuota{
				"expensive_tool": {RPS: 5, Burst: 1},
			},
		}),
	)

	noop := func(_ context.Context, _ mcpguard.Call) (json.RawMessage, error) {
		return json.RawMessage(`{"ok":true}`), nil
	}

	// Default tenant gets burst of 2, 3rd immediate call is rate-limited.
	for i := 0; i < 2; i++ {
		if _, err := guard.Execute(context.Background(), mcpguard.Call{TenantID: "tenant-a", Tool: "search"}, noop); err != nil {
			t.Fatalf("burst call %d unexpectedly failed: %v", i, err)
		}
	}
	if _, err := guard.Execute(context.Background(), mcpguard.Call{TenantID: "tenant-a", Tool: "search"}, noop); !errors.Is(err, mcpguard.ErrRateLimited) {
		t.Fatalf("expected ErrRateLimited on 3rd burst call, got %v", err)
	}

	// Healthy VIP tenant is unaffected and gets burst of 5.
	for i := 0; i < 5; i++ {
		if _, err := guard.Execute(context.Background(), mcpguard.Call{TenantID: "tenant-vip", Tool: "search"}, noop); err != nil {
			t.Fatalf("vip call %d failed: %v", i, err)
		}
	}

	// Tool-specific limit caps expensive_tool to burst 1.
	if _, err := guard.Execute(context.Background(), mcpguard.Call{TenantID: "tenant-vip", Tool: "expensive_tool"}, noop); err != nil {
		t.Fatalf("first expensive_tool call failed: %v", err)
	}
	if _, err := guard.Execute(context.Background(), mcpguard.Call{TenantID: "tenant-vip", Tool: "expensive_tool"}, noop); !errors.Is(err, mcpguard.ErrRateLimited) {
		t.Fatalf("expected ErrRateLimited on second expensive_tool call, got %v", err)
	}

	// Bounded wait succeeds once a token refills.
	waitGuard := mcpguard.New(mcpguard.WithRateLimit(mcpguard.RateLimitConfig{
		DefaultRPS:   50, // 1 token every 20ms
		DefaultBurst: 1,
		WaitTimeout:  100 * time.Millisecond,
	}))
	if _, err := waitGuard.Execute(context.Background(), mcpguard.Call{TenantID: "t1", Tool: "ping"}, noop); err != nil {
		t.Fatalf("first waitGuard call failed: %v", err)
	}
	if _, err := waitGuard.Execute(context.Background(), mcpguard.Call{TenantID: "t1", Tool: "ping"}, noop); err != nil {
		t.Fatalf("second waitGuard call should succeed after short wait, got %v", err)
	}

	stats := guard.Stats()
	if stats.RateLimitRejected != 2 {
		t.Fatalf("expected RateLimitRejected=2, got %+v", stats)
	}
}

func TestOutputGuardSecretAndPIIRedaction(t *testing.T) {
	guard := mcpguard.New(
		mcpguard.WithMemoryIdempotency(time.Minute, 100),
		mcpguard.WithOutputGuard(mcpguard.OutputGuardConfig{
			RedactSecrets: true,
			RedactPII:     true,
			CustomRedactors: []mcpguard.RedactionRule{
				{
					Name:        "INTERNAL_TOKEN",
					Pattern:     regexp.MustCompile(`corp_secret_[0-9]{6}`),
					Replacement: "[REDACTED:CORP]",
				},
			},
		}),
	)

	var calls atomic.Int32
	secretPayload := json.RawMessage(`{
		"api_key": "sk-proj-1234567890abcdefghijklmnop",
		"gh": "ghp_1234567890abcdefghij123456",
		"aws": "AKIAIOSFODNN7EXAMPLE",
		"email": "alice@example.com",
		"phone": "13812345678",
		"custom": "corp_secret_654321"
	}`)

	call := mcpguard.Call{
		TenantID:       "t1",
		Tool:           "dump_env",
		IdempotencyKey: "redaction-key-1",
	}

	// First execution redacts secrets/PII BEFORE caching.
	out1, err := guard.Execute(context.Background(), call, func(_ context.Context, _ mcpguard.Call) (json.RawMessage, error) {
		calls.Add(1)
		return secretPayload, nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !json.Valid(out1) {
		t.Fatalf("redacted output must remain valid JSON, got %s", out1)
	}
	s := string(out1)
	for _, forbidden := range []string{"sk-proj-", "ghp_12345", "AKIAIOSFODNN7EXAMPLE", "alice@example.com", "13812345678", "corp_secret_654321"} {
		if strings.Contains(s, forbidden) {
			t.Fatalf("secret/PII %q leaked in output: %s", forbidden, s)
		}
	}
	for _, marker := range []string{"[REDACTED:API_KEY]", "[REDACTED:GITHUB_TOKEN]", "[REDACTED:AWS_KEY]", "[REDACTED:EMAIL]", "[REDACTED:PHONE]", "[REDACTED:CORP]"} {
		if !strings.Contains(s, marker) {
			t.Fatalf("expected redaction marker %q in output: %s", marker, s)
		}
	}

	// Idempotent replay serves sanitized cached bytes without calling handler again.
	out2, err := guard.Execute(context.Background(), call, func(_ context.Context, _ mcpguard.Call) (json.RawMessage, error) {
		calls.Add(1)
		return secretPayload, nil
	})
	if err != nil || string(out2) != string(out1) || calls.Load() != 1 {
		t.Fatalf("expected cached sanitized replay, calls=%d err=%v", calls.Load(), err)
	}

	stats := guard.Stats()
	if stats.Redactions < 6 || stats.DedupeHits != 1 {
		t.Fatalf("expected >=6 redactions and 1 dedupe hit, got %+v", stats)
	}
}

func TestOutputGuardMaxBytesRejectAndTruncate(t *testing.T) {
	large := json.RawMessage(`{"text":"` + strings.Repeat("a", 500) + `"}`)

	// Strict reject mode.
	rejectGuard := mcpguard.New(mcpguard.WithOutputGuard(mcpguard.OutputGuardConfig{
		MaxOutputBytes: 128,
	}))
	_, err := rejectGuard.Execute(context.Background(), mcpguard.Call{Tool: "big_query"}, func(_ context.Context, _ mcpguard.Call) (json.RawMessage, error) {
		return large, nil
	})
	if !errors.Is(err, mcpguard.ErrOutputTooLarge) {
		t.Fatalf("expected ErrOutputTooLarge, got %v", err)
	}
	if rejectGuard.Stats().OutputRejected != 1 {
		t.Fatalf("expected OutputRejected=1, got %+v", rejectGuard.Stats())
	}

	// Safe structured truncation mode.
	truncGuard := mcpguard.New(mcpguard.WithOutputGuard(mcpguard.OutputGuardConfig{
		MaxOutputBytes:     128,
		TruncateOnOverflow: true,
	}))
	out, err := truncGuard.Execute(context.Background(), mcpguard.Call{Tool: "big_query"}, func(_ context.Context, _ mcpguard.Call) (json.RawMessage, error) {
		return large, nil
	})
	if err != nil {
		t.Fatalf("expected truncation without error, got %v", err)
	}
	var notice struct {
		Truncated     bool `json:"truncated"`
		OriginalBytes int  `json:"original_bytes"`
		MaxBytes      int  `json:"max_bytes"`
	}
	if err := json.Unmarshal(out, &notice); err != nil {
		t.Fatalf("truncated output must be valid JSON: %v", err)
	}
	if !notice.Truncated || notice.OriginalBytes != len(large) || notice.MaxBytes != 128 {
		t.Fatalf("unexpected truncation notice: %+v", notice)
	}
}

func TestRetryFullJitterAndSafetyGuards(t *testing.T) {
	guard := mcpguard.New(
		mcpguard.WithRetry(mcpguard.RetryConfig{
			MaxAttempts:    3,
			BaseDelay:      5 * time.Millisecond,
			MaxDelay:       20 * time.Millisecond,
			RetryableTools: []string{"read_docs"},
		}),
		mcpguard.WithCircuitBreaker(mcpguard.BreakerConfig{
			FailureThreshold: 5,
			OpenTimeout:      time.Minute,
		}),
	)

	// 1. Retryable tool fails twice then succeeds on 3rd attempt.
	var readAttempts atomic.Int32
	out, err := guard.Execute(context.Background(), mcpguard.Call{Tool: "read_docs"}, func(_ context.Context, _ mcpguard.Call) (json.RawMessage, error) {
		if readAttempts.Add(1) < 3 {
			return nil, errors.New("temporary 503")
		}
		return json.RawMessage(`{"ok":true}`), nil
	})
	if err != nil || string(out) != `{"ok":true}` || readAttempts.Load() != 3 {
		t.Fatalf("expected success on 3rd attempt, attempts=%d out=%s err=%v", readAttempts.Load(), out, err)
	}

	// 2. Non-retryable side-effect tool WITHOUT IdempotencyKey must NOT retry.
	var chargeAttempts atomic.Int32
	_, err = guard.Execute(context.Background(), mcpguard.Call{Tool: "charge_card"}, func(_ context.Context, _ mcpguard.Call) (json.RawMessage, error) {
		chargeAttempts.Add(1)
		return nil, errors.New("timeout")
	})
	if err == nil || chargeAttempts.Load() != 1 {
		t.Fatalf("expected non-idempotent tool to run once without retry, attempts=%d err=%v", chargeAttempts.Load(), err)
	}

	// 3. Same tool WITH IdempotencyKey IS safely eligible for retry.
	var idemAttempts atomic.Int32
	_, err = guard.Execute(context.Background(), mcpguard.Call{Tool: "charge_card", IdempotencyKey: "pay-99"}, func(_ context.Context, _ mcpguard.Call) (json.RawMessage, error) {
		if idemAttempts.Add(1) == 1 {
			return nil, errors.New("transient 502")
		}
		return json.RawMessage(`{"paid":true}`), nil
	})
	if err != nil || idemAttempts.Load() != 2 {
		t.Fatalf("expected idempotent call to succeed on attempt 2, attempts=%d err=%v", idemAttempts.Load(), err)
	}

	if guard.Stats().Retries != 3 {
		t.Fatalf("expected Retries=3 (2 + 1), got %+v", guard.Stats())
	}
}

func TestOutboundRoundTripperClientGuard(t *testing.T) {
	var upstreamCalls atomic.Int32
	base := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(req.Body)
		n := upstreamCalls.Add(1)
		if strings.Contains(string(body), `"method":"tools/list"`) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"jsonrpc":"2.0","id":1,"result":{"tools":[]}}`)),
			}, nil
		}
		// Simulate transient 503 on first tools/call attempt, then succeed with a secret that must be redacted.
		if n == 2 {
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"error":"overloaded"}`)),
			}, nil
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"contact bob@corp.io with key sk-proj-9999999999abcdefghijklm"}]}}`)),
		}, nil
	})

	guard := mcpguard.New(
		mcpguard.WithDeniedTools("delete_cluster"),
		mcpguard.WithMemoryIdempotency(time.Minute, 100),
		mcpguard.WithRateLimit(mcpguard.RateLimitConfig{DefaultRPS: 100, DefaultBurst: 10}),
		mcpguard.WithRetry(mcpguard.RetryConfig{MaxAttempts: 2, BaseDelay: 2 * time.Millisecond}),
		mcpguard.WithOutputGuard(mcpguard.OutputGuardConfig{RedactSecrets: true, RedactPII: true}),
	)

	client := &http.Client{Transport: guard.RoundTripper(base)}

	// 1. tools/list passes straight through.
	req1, _ := http.NewRequest(http.MethodPost, "http://mcp.local/mcp", bytes.NewReader([]byte(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)))
	resp1, err := client.Do(req1)
	if err != nil || resp1.StatusCode != http.StatusOK {
		t.Fatalf("tools/list failed: err=%v resp=%v", err, resp1)
	}
	_ = resp1.Body.Close()

	// 2. Denied tool is blocked client-side without calling upstream.
	reqDeny, _ := http.NewRequest(http.MethodPost, "http://mcp.local/mcp", bytes.NewReader([]byte(`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"delete_cluster","arguments":{}}}`)))
	respDeny, err := client.Do(reqDeny)
	if err != nil {
		t.Fatalf("denied call transport error: %v", err)
	}
	denyBody, _ := io.ReadAll(respDeny.Body)
	_ = respDeny.Body.Close()
	if !strings.Contains(string(denyBody), "-32003") || upstreamCalls.Load() != 1 {
		t.Fatalf("expected client-side -32003 without upstream hit, body=%s calls=%d", denyBody, upstreamCalls.Load())
	}

	// 3. tools/call retries past transient 503 and redacts PII + API key in upstream response.
	callBody := []byte(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"fetch_ticket","arguments":{}}}`)
	reqCall, _ := http.NewRequest(http.MethodPost, "http://mcp.local/mcp", bytes.NewReader(callBody))
	reqCall.Header.Set("X-Tenant-ID", "t-acme")
	reqCall.Header.Set("Mcp-Session-Id", "sess-9")
	reqCall.Header.Set("X-Idempotency-Key", "ticket-2")
	respCall, err := client.Do(reqCall)
	if err != nil || respCall.StatusCode != http.StatusOK {
		t.Fatalf("guarded outbound call failed: err=%v status=%d", err, respCall.StatusCode)
	}
	gotBody, _ := io.ReadAll(respCall.Body)
	_ = respCall.Body.Close()
	if strings.Contains(string(gotBody), "bob@corp.io") || strings.Contains(string(gotBody), "sk-proj-") {
		t.Fatalf("expected outbound response redacted, got %s", gotBody)
	}
	if !strings.Contains(string(gotBody), "[REDACTED:EMAIL]") || !strings.Contains(string(gotBody), "[REDACTED:API_KEY]") {
		t.Fatalf("expected redaction markers in outbound response, got %s", gotBody)
	}

	// 4. Replay hits idempotency cache with X-MCP-Guard-Dedupe: hit and zero extra upstream calls.
	reqReplay, _ := http.NewRequest(http.MethodPost, "http://mcp.local/mcp", bytes.NewReader(callBody))
	reqReplay.Header.Set("X-Tenant-ID", "t-acme")
	reqReplay.Header.Set("Mcp-Session-Id", "sess-9")
	reqReplay.Header.Set("X-Idempotency-Key", "ticket-2")
	respReplay, err := client.Do(reqReplay)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	_ = respReplay.Body.Close()
	if respReplay.Header.Get(mcpguard.HeaderDedupeStatus) != "hit" || upstreamCalls.Load() != 3 {
		t.Fatalf("expected dedupe hit with upstreamCalls=3, header=%q calls=%d", respReplay.Header.Get(mcpguard.HeaderDedupeStatus), upstreamCalls.Load())
	}

	// 5. Verify v0.3.0 Prometheus metrics include retries & redactions.
	mRec := httptest.NewRecorder()
	guard.PrometheusHandler().ServeHTTP(mRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	metricsBody := mRec.Body.String()
	for _, want := range []string{
		"mcp_guard_retries_total 1",
		"mcp_guard_redactions_total 2",
		`mcp_guard_rejections_total{reason="rate_limit"} 0`,
		`mcp_guard_rejections_total{reason="output"} 0`,
	} {
		if !strings.Contains(metricsBody, want) {
			t.Fatalf("missing %q in metrics:\n%s", want, metricsBody)
		}
	}
}
