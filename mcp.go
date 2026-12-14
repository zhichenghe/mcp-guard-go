package mcpguard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
)

// HeaderDedupeStatus is set to "hit" on HTTP responses served from idempotency cache/singleflight.
const HeaderDedupeStatus = "X-MCP-Guard-Dedupe"

// CallMeta supplies transport-level metadata when invoking Guard.HandleJSONRPC
// over non-HTTP transports such as stdio, WebSocket, or gRPC.
type CallMeta struct {
	TenantID        string
	SessionID       string
	IdempotencyKey  string
	EstimatedTokens int
}

// HTTPMiddlewareConfig customizes how MCP JSON-RPC 2.0 HTTP requests are mapped to Call metadata.
type HTTPMiddlewareConfig struct {
	// MaxBodyBytes bounds the request payload read by the middleware. Defaults to 4 MiB.
	MaxBodyBytes int64

	// ExtractTenant extracts the tenant ID from the request. Defaults to header "X-Tenant-ID".
	ExtractTenant func(*http.Request) string

	// ExtractSession extracts the session ID from the request.
	// Defaults to MCP standard "Mcp-Session-Id" header, falling back to "X-Session-ID".
	ExtractSession func(*http.Request) string

	// ExtractIdempotencyKey extracts the idempotency key. Defaults to header "X-Idempotency-Key".
	ExtractIdempotencyKey func(*http.Request) string
}

type jsonRPCRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type mcpToolCallParams struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
}

type jsonRPCErrorResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Error   *jsonRPCError   `json:"error"`
}

type jsonRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// responseCapture is a lightweight internal http.ResponseWriter that avoids
// importing net/http/httptest (which pollutes production flag.CommandLine).
type responseCapture struct {
	header      http.Header
	body        bytes.Buffer
	code        int
	wroteHeader bool
}

func newResponseCapture() *responseCapture {
	return &responseCapture{
		header: make(http.Header),
		code:   http.StatusOK,
	}
}

func (rc *responseCapture) Header() http.Header {
	return rc.header
}

func (rc *responseCapture) WriteHeader(statusCode int) {
	if rc.wroteHeader {
		return
	}
	rc.code = statusCode
	rc.wroteHeader = true
}

func (rc *responseCapture) Write(b []byte) (int, error) {
	if !rc.wroteHeader {
		rc.WriteHeader(http.StatusOK)
	}
	return rc.body.Write(b)
}

// HandleJSONRPC enforces Guard policies on a raw MCP JSON-RPC 2.0 frame for any
// transport (stdio, WebSocket, gRPC, or custom MCP servers). Non-"tools/call"
// methods are forwarded untouched to next.
func (g *Guard) HandleJSONRPC(
	ctx context.Context,
	meta CallMeta,
	payload []byte,
	next func(context.Context, []byte) ([]byte, error),
) ([]byte, error) {
	var rpcReq jsonRPCRequest
	if err := json.Unmarshal(payload, &rpcReq); err != nil {
		return encodeJSONRPCError(nil, JSONRPCParseError, fmt.Sprintf("invalid JSON-RPC payload: %v", err)), nil
	}

	if rpcReq.Method != "tools/call" {
		return next(ctx, payload)
	}

	var params mcpToolCallParams
	if err := json.Unmarshal(rpcReq.Params, &params); err != nil {
		return encodeJSONRPCError(rpcReq.ID, JSONRPCInvalidParams, fmt.Sprintf("invalid tools/call params: %v", err)), nil
	}

	call := Call{
		TenantID:        meta.TenantID,
		SessionID:       meta.SessionID,
		Tool:            params.Name,
		IdempotencyKey:  meta.IdempotencyKey,
		Arguments:       params.Arguments,
		EstimatedTokens: meta.EstimatedTokens,
	}

	out, _, err := g.execute(ctx, call, func(execCtx context.Context, _ Call) (json.RawMessage, error) {
		respBytes, callErr := next(execCtx, payload)
		if callErr != nil {
			return respBytes, callErr
		}
		if rpcErr := probeServerJSONRPCError(respBytes); rpcErr != nil {
			return respBytes, rpcErr
		}
		return respBytes, nil
	})
	if err != nil {
		if len(out) > 0 {
			return out, nil
		}
		return encodeJSONRPCError(rpcReq.ID, JSONRPCErrorCode(err), err.Error()), nil
	}
	return out, nil
}

// HTTPMiddleware wraps an MCP JSON-RPC 2.0 HTTP handler and enforces Guard
// policies on every "tools/call" request while passing all other methods through.
func (g *Guard) HTTPMiddleware(next http.Handler, cfg ...HTTPMiddlewareConfig) http.Handler {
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

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			next.ServeHTTP(w, r)
			return
		}

		body, err := io.ReadAll(io.LimitReader(r.Body, c.MaxBodyBytes+1))
		if err != nil {
			writeJSONRPCError(w, nil, JSONRPCParseError, "failed to read request body")
			return
		}
		if int64(len(body)) > c.MaxBodyBytes {
			writeJSONRPCError(w, nil, JSONRPCInvalidRequest, "request body exceeds maximum size")
			return
		}

		var rpcReq jsonRPCRequest
		if err := json.Unmarshal(body, &rpcReq); err != nil {
			writeJSONRPCError(w, nil, JSONRPCParseError, fmt.Sprintf("invalid JSON-RPC payload: %v", err))
			return
		}

		// Pass through non-tools/call MCP methods (initialize, tools/list, notifications, etc.).
		if rpcReq.Method != "tools/call" {
			r.Body = io.NopCloser(bytes.NewReader(body))
			next.ServeHTTP(w, r)
			return
		}

		var params mcpToolCallParams
		if err := json.Unmarshal(rpcReq.Params, &params); err != nil {
			writeJSONRPCError(w, rpcReq.ID, JSONRPCInvalidParams, fmt.Sprintf("invalid tools/call params: %v", err))
			return
		}

		call := Call{
			TenantID:       c.ExtractTenant(r),
			SessionID:      c.ExtractSession(r),
			Tool:           params.Name,
			IdempotencyKey: c.ExtractIdempotencyKey(r),
			Arguments:      params.Arguments,
		}

		var (
			downstreamStatus int
			downstreamHeader http.Header
		)

		out, hit, err := g.execute(r.Context(), call, func(execCtx context.Context, _ Call) (json.RawMessage, error) {
			clone := r.Clone(execCtx)
			clone.Body = io.NopCloser(bytes.NewReader(body))
			clone.ContentLength = int64(len(body))

			rec := newResponseCapture()
			next.ServeHTTP(rec, clone)

			downstreamStatus = rec.code
			downstreamHeader = rec.header.Clone()
			respBytes := rec.body.Bytes()

			if rec.code >= 500 {
				return respBytes, fmt.Errorf("downstream MCP server returned HTTP %d", rec.code)
			}
			if rpcErr := probeServerJSONRPCError(respBytes); rpcErr != nil {
				return respBytes, rpcErr
			}
			return respBytes, nil
		})

		if err != nil {
			// If downstream already generated an HTTP/JSON-RPC error payload, forward it.
			if len(out) > 0 && downstreamStatus != 0 {
				copyHeaders(w.Header(), downstreamHeader)
				w.WriteHeader(downstreamStatus)
				_, _ = w.Write(out)
				return
			}
			writeJSONRPCError(w, rpcReq.ID, JSONRPCErrorCode(err), err.Error())
			return
		}

		if downstreamHeader != nil {
			copyHeaders(w.Header(), downstreamHeader)
		} else {
			w.Header().Set("Content-Type", "application/json")
		}
		if hit {
			w.Header().Set(HeaderDedupeStatus, "hit")
		}
		if downstreamStatus == 0 {
			downstreamStatus = http.StatusOK
		}
		w.WriteHeader(downstreamStatus)
		_, _ = w.Write(out)
	})
}

// probeServerJSONRPCError detects JSON-RPC internal (-32603) and server
// (-32099..-32000) errors so the circuit breaker tracks downstream failures
// without tripping on client-side parse/param errors.
func probeServerJSONRPCError(respBytes []byte) error {
	var probe struct {
		Error *jsonRPCError `json:"error"`
	}
	if json.Unmarshal(respBytes, &probe) != nil || probe.Error == nil {
		return nil
	}
	code := probe.Error.Code
	if code == JSONRPCInternalError || (code >= -32099 && code <= -32000) {
		return errors.New(probe.Error.Message)
	}
	return nil
}

func encodeJSONRPCError(rawID json.RawMessage, code int, msg string) []byte {
	id := bytes.TrimSpace(rawID)
	if len(id) == 0 {
		id = json.RawMessage("null")
	}
	b, _ := json.Marshal(jsonRPCErrorResponse{
		JSONRPC: "2.0",
		ID:      id,
		Error: &jsonRPCError{
			Code:    code,
			Message: msg,
		},
	})
	return b
}

func writeJSONRPCError(w http.ResponseWriter, rawID json.RawMessage, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(encodeJSONRPCError(rawID, code, msg))
}

func copyHeaders(dst, src http.Header) {
	for k, vals := range src {
		dst.Del(k)
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
}
