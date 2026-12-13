package mcpguard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
)

// HTTPMiddlewareConfig customizes how MCP JSON-RPC 2.0 HTTP requests are mapped to Call metadata.
type HTTPMiddlewareConfig struct {
	// MaxBodyBytes bounds the request payload read by the middleware. Defaults to 4 MiB.
	MaxBodyBytes int64

	// ExtractTenant extracts the tenant ID from the request. Defaults to header "X-Tenant-ID".
	ExtractTenant func(*http.Request) string

	// ExtractSession extracts the session ID from the request. Defaults to header "X-Session-ID".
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
	JSONRPC string        `json:"jsonrpc"`
	ID      any           `json:"id"`
	Error   *jsonRPCError `json:"error"`
}

type jsonRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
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
		c.ExtractSession = func(r *http.Request) string { return r.Header.Get("X-Session-ID") }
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
			// Restore body and let downstream handle non-JSON or malformed requests if needed,
			// or return a JSON-RPC parse error directly.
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

		out, err := g.Execute(r.Context(), call, func(execCtx context.Context, _ Call) (json.RawMessage, error) {
			clone := r.Clone(execCtx)
			clone.Body = io.NopCloser(bytes.NewReader(body))
			clone.ContentLength = int64(len(body))

			rec := httptest.NewRecorder()
			next.ServeHTTP(rec, clone)

			downstreamStatus = rec.Code
			downstreamHeader = rec.Header().Clone()
			respBytes := rec.Body.Bytes()

			if rec.Code >= 500 {
				return respBytes, fmt.Errorf("downstream MCP server returned HTTP %d", rec.Code)
			}
			// Also detect JSON-RPC server errors (-32000..-32099 / -32603) for circuit breaker tracking.
			var probe struct {
				Error *jsonRPCError `json:"error"`
			}
			if json.Unmarshal(respBytes, &probe) == nil && probe.Error != nil && probe.Error.Code <= -32603 {
				return respBytes, errors.New(probe.Error.Message)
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
		if downstreamStatus == 0 {
			downstreamStatus = http.StatusOK
		}
		w.WriteHeader(downstreamStatus)
		_, _ = w.Write(out)
	})
}

func writeJSONRPCError(w http.ResponseWriter, rawID json.RawMessage, code int, msg string) {
	var id any
	if len(rawID) > 0 {
		_ = json.Unmarshal(rawID, &id)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(jsonRPCErrorResponse{
		JSONRPC: "2.0",
		ID:      id,
		Error: &jsonRPCError{
			Code:    code,
			Message: msg,
		},
	})
}

func copyHeaders(dst, src http.Header) {
	for k, vals := range src {
		dst.Del(k)
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
}
