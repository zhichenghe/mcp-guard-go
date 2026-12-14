package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	mcpguard "github.com/zhichenghe/mcp-guard-go"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestProxyEndToEndWithExampleConfig(t *testing.T) {
	cfg, err := LoadConfig("guard.example.json")
	if err != nil {
		t.Fatalf("LoadConfig failed: %v", err)
	}
	guard, err := cfg.BuildGuard(nil)
	if err != nil {
		t.Fatalf("BuildGuard failed: %v", err)
	}

	var upstreamHits atomic.Int32
	fakeUpstream := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		upstreamHits.Add(1)
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"done for alice@corp.io key sk-proj-1234567890abcdefghijklmnop"}]}}`)),
		}, nil
	})

	u, _ := url.Parse("http://upstream.mcp.local")
	handler := newProxyHandler(u, fakeUpstream, guard, mcpguard.HTTPMiddlewareConfig{}, "/metrics", "/healthz")

	// 1. Health check.
	hRec := httptest.NewRecorder()
	handler.ServeHTTP(hRec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if hRec.Code != http.StatusOK || !strings.Contains(hRec.Body.String(), `"ok"`) {
		t.Fatalf("unexpected /healthz: %d %s", hRec.Code, hRec.Body.String())
	}

	// 2. Denied tool blocked before reaching upstream.
	denyReq := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"shell_exec","arguments":{}}}`))
	denyRec := httptest.NewRecorder()
	handler.ServeHTTP(denyRec, denyReq)
	if !strings.Contains(denyRec.Body.String(), "-32003") || upstreamHits.Load() != 0 {
		t.Fatalf("expected -32003 block with 0 upstream hits, body=%s hits=%d", denyRec.Body.String(), upstreamHits.Load())
	}

	// 3. Valid nullable FastMCP/Pydantic payload passes, redacts secret+email, and caches idempotently.
	okPayload := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"transfer_credits","arguments":{"account_id":"acct_9001","amount":250,"memo":null}}}`
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(okPayload))
		req.Header.Set("X-Tenant-ID", "acme")
		req.Header.Set("Mcp-Session-Id", "sess-proxy-1")
		req.Header.Set("X-Idempotency-Key", "tx-9001")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("attempt %d: expected 200, got %d", i, rec.Code)
		}
		if strings.Contains(rec.Body.String(), "sk-proj-") || strings.Contains(rec.Body.String(), "alice@corp.io") {
			t.Fatalf("attempt %d: secret/PII leaked: %s", i, rec.Body.String())
		}
		if i == 1 && rec.Header().Get(mcpguard.HeaderDedupeStatus) != "hit" {
			t.Fatalf("expected X-MCP-Guard-Dedupe: hit on replay")
		}
	}
	if upstreamHits.Load() != 1 {
		t.Fatalf("expected 1 upstream hit across 2 idempotent requests, got %d", upstreamHits.Load())
	}

	// 4. Prometheus /metrics endpoint reflects policy rejection, dedupe hit, and redactions.
	mRec := httptest.NewRecorder()
	handler.ServeHTTP(mRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(mRec.Body.String(), `mcp_guard_rejections_total{reason="policy"} 1`) ||
		!strings.Contains(mRec.Body.String(), `mcp_guard_dedupe_hits_total 1`) ||
		!strings.Contains(mRec.Body.String(), `mcp_guard_redactions_total 2`) {
		t.Fatalf("unexpected /metrics output:\n%s", mRec.Body.String())
	}
}
