package mcpguard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// HeaderDedupeStatus is set to "hit" on HTTP responses served from idempotency cache/singleflight.
const HeaderDedupeStatus = "X-MCP-Guard-Dedupe"

// ErrMCPToolError indicates a downstream MCP tools/call returned result.isError=true.
// Guard does not cache such responses in IdempotencyStore and tracks them as failures
// unless HTTPMiddlewareConfig.IgnoreToolIsError is set.
var ErrMCPToolError = errors.New("mcpguard: downstream MCP tool returned isError=true")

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

	// IgnoreToolIsError disables treating MCP tools/call result.isError=true responses
	// as failures for idempotency non-caching and circuit breaker tracking.
	IgnoreToolIsError bool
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
// When the downstream MCP server upgrades a response to text/event-stream (SSE),
// responseCapture automatically switches to live pass-through streaming and
// forwards http.Flusher calls to the underlying ResponseWriter.
type responseCapture struct {
	passthrough http.ResponseWriter
	header      http.Header
	body        bytes.Buffer
	code        int
	wroteHeader bool
	streaming   bool
}

func newResponseCapture(passthrough http.ResponseWriter) *responseCapture {
	return &responseCapture{
		passthrough: passthrough,
		header:      make(http.Header),
		code:        http.StatusOK,
	}
}

func (rc *responseCapture) Header() http.Header {
	if rc.streaming && rc.passthrough != nil {
		return rc.passthrough.Header()
	}
	return rc.header
}

func (rc *responseCapture) WriteHeader(statusCode int) {
	if rc.wroteHeader {
		return
	}
	rc.code = statusCode
	rc.wroteHeader = true
	if rc.passthrough != nil && isEventStreamHeader(rc.header) {
		rc.streaming = true
		copyHeaders(rc.passthrough.Header(), rc.header)
		rc.passthrough.WriteHeader(statusCode)
	}
}

func (rc *responseCapture) Write(b []byte) (int, error) {
	if !rc.wroteHeader {
		rc.WriteHeader(http.StatusOK)
	}
	if rc.streaming && rc.passthrough != nil {
		return rc.passthrough.Write(b)
	}
	return rc.body.Write(b)
}

// Flush implements http.Flusher so Streamable HTTP MCP servers recognize that
// the connection supports SSE streaming.
func (rc *responseCapture) Flush() {
	if !rc.wroteHeader && rc.passthrough != nil && isEventStreamHeader(rc.header) {
		rc.WriteHeader(http.StatusOK)
	}
	if rc.streaming && rc.passthrough != nil {
		if f, ok := rc.passthrough.(http.Flusher); ok {
			f.Flush()
		}
	}
}

func isEventStreamHeader(h http.Header) bool {
	if h == nil {
		return false
	}
	return strings.Contains(strings.ToLower(h.Get("Content-Type")), "text/event-stream")
}

// HandleJSONRPC enforces Guard policies on a raw MCP JSON-RPC 2.0 frame (single
// object or JSON-RPC batch array) for any transport (stdio, WebSocket, gRPC, or
// custom MCP servers). Non-"tools/call" methods are forwarded untouched to next.
func (g *Guard) HandleJSONRPC(
	ctx context.Context,
	meta CallMeta,
	payload []byte,
	next func(context.Context, []byte) ([]byte, error),
) ([]byte, error) {
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) > 0 && trimmed[0] == '[' {
		return g.handleJSONRPCBatch(ctx, meta, trimmed, next)
	}

	var rpcReq jsonRPCRequest
	if err := json.Unmarshal(trimmed, &rpcReq); err != nil {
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
		if rpcErr := probeMCPResponseError(respBytes, false); rpcErr != nil {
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

func (g *Guard) handleJSONRPCBatch(
	ctx context.Context,
	meta CallMeta,
	trimmed []byte,
	next func(context.Context, []byte) ([]byte, error),
) ([]byte, error) {
	var items []json.RawMessage
	if err := json.Unmarshal(trimmed, &items); err != nil {
		return encodeJSONRPCError(nil, JSONRPCParseError, fmt.Sprintf("invalid JSON-RPC batch: %v", err)), nil
	}
	if len(items) == 0 {
		return encodeJSONRPCError(nil, JSONRPCInvalidRequest, "empty JSON-RPC batch"), nil
	}

	responses := make([]json.RawMessage, 0, len(items))
	for i, item := range items {
		itemMeta := meta
		if itemMeta.IdempotencyKey != "" {
			itemMeta.IdempotencyKey = fmt.Sprintf("%s#%d", meta.IdempotencyKey, i)
		}
		resp, err := g.HandleJSONRPC(ctx, itemMeta, item, next)
		if err != nil {
			return nil, err
		}
		if len(bytes.TrimSpace(resp)) > 0 {
			responses = append(responses, json.RawMessage(resp))
		}
	}
	if len(responses) == 0 {
		return nil, nil
	}
	return json.Marshal(responses)
}

// HTTPMiddleware wraps an MCP JSON-RPC 2.0 HTTP handler and enforces Guard
// policies on every "tools/call" request while passing all other methods through.
// Live SSE (text/event-stream) upgrades and JSON-RPC 2.0 batch requests are preserved.
func (g *Guard) HTTPMiddleware(next http.Handler, cfg ...HTTPMiddlewareConfig) http.Handler {
	c := normalizeHTTPConfig(cfg)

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

		trimmed := bytes.TrimSpace(body)
		if len(trimmed) > 0 && trimmed[0] == '[' {
			if errResp := g.precheckBatch(r.Context(), c.ExtractTenant(r), c.ExtractSession(r), trimmed); len(errResp) > 0 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(errResp)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			r.ContentLength = int64(len(body))
			next.ServeHTTP(w, r)
			return
		}

		var rpcReq jsonRPCRequest
		if err := json.Unmarshal(trimmed, &rpcReq); err != nil {
			writeJSONRPCError(w, nil, JSONRPCParseError, fmt.Sprintf("invalid JSON-RPC payload: %v", err))
			return
		}

		// Pass through non-tools/call MCP methods (initialize, tools/list, notifications, etc.).
		if rpcReq.Method != "tools/call" {
			r.Body = io.NopCloser(bytes.NewReader(body))
			r.ContentLength = int64(len(body))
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
			streamedLive     bool
		)

		out, hit, err := g.execute(r.Context(), call, func(execCtx context.Context, _ Call) (json.RawMessage, error) {
			clone := r.Clone(execCtx)
			clone.Body = io.NopCloser(bytes.NewReader(body))
			clone.ContentLength = int64(len(body))

			rec := newResponseCapture(w)
			next.ServeHTTP(rec, clone)

			if rec.streaming {
				streamedLive = true
				return nil, nil
			}

			downstreamStatus = rec.code
			downstreamHeader = rec.header.Clone()
			respBytes := rec.body.Bytes()

			if rec.code >= 500 {
				return respBytes, fmt.Errorf("downstream MCP server returned HTTP %d", rec.code)
			}
			if rpcErr := probeMCPResponseError(respBytes, c.IgnoreToolIsError); rpcErr != nil {
				return respBytes, rpcErr
			}
			return respBytes, nil
		})

		if streamedLive {
			return
		}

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

// precheckBatch validates Policy + Schema on every tools/call inside a JSON-RPC
// batch array so disallowed or malformed batch tool calls are blocked fail-fast.
func (g *Guard) precheckBatch(ctx context.Context, tenantID, sessionID string, trimmed []byte) []byte {
	var items []json.RawMessage
	if err := json.Unmarshal(trimmed, &items); err != nil {
		return encodeJSONRPCError(nil, JSONRPCParseError, fmt.Sprintf("invalid JSON-RPC batch: %v", err))
	}
	for _, raw := range items {
		var rpcReq jsonRPCRequest
		if json.Unmarshal(raw, &rpcReq) != nil || rpcReq.Method != "tools/call" {
			continue
		}
		var params mcpToolCallParams
		if err := json.Unmarshal(rpcReq.Params, &params); err != nil {
			return encodeJSONRPCError(rpcReq.ID, JSONRPCInvalidParams, fmt.Sprintf("invalid tools/call params: %v", err))
		}
		call := Call{
			TenantID:  tenantID,
			SessionID: sessionID,
			Tool:      params.Name,
			Arguments: params.Arguments,
		}
		if g.policy != nil {
			if err := g.policy.Check(ctx, call); err != nil {
				_ = g.reject(call, err)
				return encodeJSONRPCError(rpcReq.ID, JSONRPCErrorCode(err), err.Error())
			}
		}
		if schema := g.getSchema(call.Tool); schema != nil {
			if err := schema.ValidateRaw(call.Arguments); err != nil {
				_ = g.reject(call, err)
				return encodeJSONRPCError(rpcReq.ID, JSONRPCErrorCode(err), err.Error())
			}
		}
	}
	return nil
}

// probeMCPResponseError detects both JSON-RPC server/internal errors (-32603,
// -32099..-32000) and MCP tools/call result.isError=true responses so failed
// tool calls are never cached in IdempotencyStore and can trip circuit breakers.
func probeMCPResponseError(respBytes []byte, ignoreToolIsError bool) error {
	var probe struct {
		Error  *jsonRPCError `json:"error"`
		Result *struct {
			IsError bool `json:"isError"`
		} `json:"result"`
	}
	if json.Unmarshal(respBytes, &probe) != nil {
		return nil
	}
	if probe.Error != nil {
		code := probe.Error.Code
		if code == JSONRPCInternalError || (code >= -32099 && code <= -32000) {
			return errors.New(probe.Error.Message)
		}
		return nil
	}
	if !ignoreToolIsError && probe.Result != nil && probe.Result.IsError {
		return ErrMCPToolError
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
