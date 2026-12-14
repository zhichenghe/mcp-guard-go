package mcpguard

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

type guardedTransport struct {
	guard *Guard
	base  http.RoundTripper
	cfg   HTTPMiddlewareConfig
}

// RoundTripper wraps an outbound http.RoundTripper so any Go MCP HTTP client
// (including mark3labs/mcp-go, modelcontextprotocol/go-sdk, or net/http clients)
// automatically enforces full-duplex Guard policies on outbound "tools/call"
// requests and sanitizes tool responses before they enter the LLM context.
// Live SSE (text/event-stream) responses are streamed without buffering.
//
// If base is nil, http.DefaultTransport is used.
func (g *Guard) RoundTripper(base http.RoundTripper, cfg ...HTTPMiddlewareConfig) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	c := normalizeHTTPConfig(cfg)
	return &guardedTransport{
		guard: g,
		base:  base,
		cfg:   c,
	}
}

func (t *guardedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method != http.MethodPost || req.Body == nil {
		return t.base.RoundTrip(req)
	}

	body, err := io.ReadAll(io.LimitReader(req.Body, t.cfg.MaxBodyBytes+1))
	_ = req.Body.Close()
	if err != nil {
		return nil, fmt.Errorf("mcpguard: failed to read outbound request body: %w", err)
	}
	if int64(len(body)) > t.cfg.MaxBodyBytes {
		return syntheticJSONRPCResponse(req, encodeJSONRPCError(nil, JSONRPCInvalidRequest, "request body exceeds maximum size")), nil
	}

	trimmed := bytes.TrimSpace(body)
	if len(trimmed) > 0 && trimmed[0] == '[' {
		if errResp := t.guard.precheckBatch(req.Context(), t.cfg.ExtractTenant(req), t.cfg.ExtractSession(req), trimmed); len(errResp) > 0 {
			return syntheticJSONRPCResponse(req, errResp), nil
		}
		clone := req.Clone(req.Context())
		clone.Body = io.NopCloser(bytes.NewReader(body))
		clone.ContentLength = int64(len(body))
		return t.base.RoundTrip(clone)
	}

	var rpcReq jsonRPCRequest
	if err := json.Unmarshal(trimmed, &rpcReq); err != nil || rpcReq.Method != "tools/call" {
		clone := req.Clone(req.Context())
		clone.Body = io.NopCloser(bytes.NewReader(body))
		clone.ContentLength = int64(len(body))
		return t.base.RoundTrip(clone)
	}

	var params mcpToolCallParams
	if err := json.Unmarshal(rpcReq.Params, &params); err != nil {
		return syntheticJSONRPCResponse(req, encodeJSONRPCError(rpcReq.ID, JSONRPCInvalidParams, fmt.Sprintf("invalid tools/call params: %v", err))), nil
	}

	call := Call{
		TenantID:       t.cfg.ExtractTenant(req),
		SessionID:      t.cfg.ExtractSession(req),
		Tool:           params.Name,
		IdempotencyKey: t.cfg.ExtractIdempotencyKey(req),
		Arguments:      params.Arguments,
	}

	var (
		upstreamStatus int
		upstreamHeader http.Header
		streamResp     *http.Response
	)

	out, hit, execErr := t.guard.execute(req.Context(), call, func(execCtx context.Context, _ Call) (json.RawMessage, error) {
		clone := req.Clone(execCtx)
		clone.Body = io.NopCloser(bytes.NewReader(body))
		clone.ContentLength = int64(len(body))

		resp, rtErr := t.base.RoundTrip(clone)
		if rtErr != nil {
			return nil, rtErr
		}
		// Never buffer live SSE streams in memory; hand the live response body back to the caller.
		if isEventStreamHeader(resp.Header) {
			streamResp = resp
			return nil, nil
		}
		defer resp.Body.Close()

		respBytes, readErr := io.ReadAll(resp.Body)
		if readErr != nil {
			return nil, readErr
		}

		upstreamStatus = resp.StatusCode
		upstreamHeader = resp.Header.Clone()

		if resp.StatusCode >= 500 {
			return respBytes, fmt.Errorf("upstream MCP server returned HTTP %d", resp.StatusCode)
		}
		if rpcErr := probeMCPResponseError(respBytes, t.cfg.IgnoreToolIsError); rpcErr != nil {
			return respBytes, rpcErr
		}
		return respBytes, nil
	})

	if streamResp != nil {
		return streamResp, nil
	}

	if execErr != nil {
		if len(out) > 0 && upstreamStatus != 0 {
			return buildHTTPResponse(req, upstreamStatus, upstreamHeader, out, false), nil
		}
		return syntheticJSONRPCResponse(req, encodeJSONRPCError(rpcReq.ID, JSONRPCErrorCode(execErr), execErr.Error())), nil
	}

	if upstreamStatus == 0 {
		upstreamStatus = http.StatusOK
	}
	return buildHTTPResponse(req, upstreamStatus, upstreamHeader, out, hit), nil
}

func syntheticJSONRPCResponse(req *http.Request, body []byte) *http.Response {
	hdr := make(http.Header)
	hdr.Set("Content-Type", "application/json")
	return buildHTTPResponse(req, http.StatusOK, hdr, body, false)
}

func buildHTTPResponse(req *http.Request, status int, hdr http.Header, body []byte, dedupeHit bool) *http.Response {
	outHeader := make(http.Header)
	if hdr != nil {
		copyHeaders(outHeader, hdr)
	}
	if outHeader.Get("Content-Type") == "" {
		outHeader.Set("Content-Type", "application/json")
	}
	if dedupeHit {
		outHeader.Set(HeaderDedupeStatus, "hit")
	}
	outHeader.Del("Content-Length")
	return &http.Response{
		StatusCode:    status,
		Status:        fmt.Sprintf("%d %s", status, http.StatusText(status)),
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        outHeader,
		Body:          io.NopCloser(bytes.NewReader(body)),
		ContentLength: int64(len(body)),
		Request:       req,
	}
}

func normalizeHTTPConfig(cfg []HTTPMiddlewareConfig) HTTPMiddlewareConfig {
	var c HTTPMiddlewareConfig
	if len(cfg) > 0 {
		c = cfg[0]
	}
	if c.MaxBodyBytes <= 0 {
		c.MaxBodyBytes = 4 << 20 // 4 MiB
	}
	if c.ExtractTenant == nil {
		c.ExtractTenant = func(r *http.Request) string { return r.Header.Get("X-Tenant-ID") }
	}
	if c.ExtractSession == nil {
		c.ExtractSession = func(r *http.Request) string {
			if id := r.Header.Get("Mcp-Session-Id"); id != "" {
				return id
			}
			return r.Header.Get("X-Session-ID")
		}
	}
	if c.ExtractIdempotencyKey == nil {
		c.ExtractIdempotencyKey = func(r *http.Request) string { return r.Header.Get("X-Idempotency-Key") }
	}
	return c
}
