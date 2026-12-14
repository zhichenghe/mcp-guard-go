package mcpguard

import (
	"errors"
	"fmt"
)

// Sentinel errors returned by Guard stages.
var (
	ErrToolDenied          = errors.New("mcpguard: tool call denied by policy")
	ErrSchemaValidation    = errors.New("mcpguard: argument schema validation failed")
	ErrRateLimited         = errors.New("mcpguard: rate limit exceeded")
	ErrBulkheadFull        = errors.New("mcpguard: tenant concurrency bulkhead full")
	ErrCircuitOpen         = errors.New("mcpguard: tool circuit breaker open")
	ErrStepBudgetExceeded  = errors.New("mcpguard: session step budget exceeded")
	ErrTokenBudgetExceeded = errors.New("mcpguard: session token budget exceeded")
	ErrExecutionTimeout    = errors.New("mcpguard: tool execution timed out")
	ErrOutputTooLarge      = errors.New("mcpguard: tool output exceeds maximum byte size")
	ErrInvalidCall         = errors.New("mcpguard: invalid tool call")
)

// JSON-RPC 2.0 error codes used by HTTPMiddleware, HandleJSONRPC, and RoundTripper.
const (
	JSONRPCParseError     = -32700
	JSONRPCInvalidRequest = -32600
	JSONRPCInvalidParams  = -32602
	JSONRPCInternalError  = -32603
	JSONRPCBudgetExceeded = -32002
	JSONRPCToolDenied     = -32003
	JSONRPCTimeout        = -32004
	JSONRPCOutputTooLarge = -32005
	JSONRPCRateLimited    = -32028
	JSONRPCBulkheadFull   = -32029
	JSONRPCCircuitOpen    = -32053
)

// ValidationError describes a deterministic schema validation failure at a JSON path.
type ValidationError struct {
	Path    string
	Message string
}

func (e *ValidationError) Error() string {
	if e.Path == "" {
		return fmt.Sprintf("%s: %s", ErrSchemaValidation.Error(), e.Message)
	}
	return fmt.Sprintf("%s at %q: %s", ErrSchemaValidation.Error(), e.Path, e.Message)
}

func (e *ValidationError) Unwrap() error {
	return ErrSchemaValidation
}

// JSONRPCErrorCode maps a mcpguard error to its JSON-RPC 2.0 error code.
func JSONRPCErrorCode(err error) int {
	switch {
	case errors.Is(err, ErrSchemaValidation):
		return JSONRPCInvalidParams
	case errors.Is(err, ErrToolDenied):
		return JSONRPCToolDenied
	case errors.Is(err, ErrExecutionTimeout):
		return JSONRPCTimeout
	case errors.Is(err, ErrOutputTooLarge):
		return JSONRPCOutputTooLarge
	case errors.Is(err, ErrRateLimited):
		return JSONRPCRateLimited
	case errors.Is(err, ErrBulkheadFull):
		return JSONRPCBulkheadFull
	case errors.Is(err, ErrCircuitOpen):
		return JSONRPCCircuitOpen
	case errors.Is(err, ErrStepBudgetExceeded), errors.Is(err, ErrTokenBudgetExceeded):
		return JSONRPCBudgetExceeded
	default:
		return JSONRPCInvalidRequest
	}
}
