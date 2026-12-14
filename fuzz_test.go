package mcpguard_test

import (
	"context"
	"encoding/json"
	"testing"

	mcpguard "github.com/zhichenghe/mcp-guard-go"
)

func FuzzSchemaValidateRaw(f *testing.F) {
	schema := mcpguard.MustParseSchema(json.RawMessage(`{
		"type": "object",
		"required": ["query"],
		"additionalProperties": false,
		"properties": {
			"query": {"type": "string", "minLength": 1, "maxLength": 128, "pattern": "^[a-zA-Z0-9 _-]+$"},
			"limit": {"type": "integer", "minimum": 1, "maximum": 100},
			"tags":  {"type": "array", "maxItems": 10, "uniqueItems": true, "items": {"type": "string"}}
		}
	}`))

	f.Add([]byte(`{"query":"hello","limit":10,"tags":["a","b"]}`))
	f.Add([]byte(`{"query":""}`))
	f.Add([]byte(`{}`))
	f.Add([]byte(`null`))
	f.Add([]byte(`[]`))
	f.Add([]byte(`{"query":"ok"} trailing`))
	f.Add([]byte(`{"query":123,"limit":1.5}`))

	f.Fuzz(func(_ *testing.T, data []byte) {
		_ = schema.ValidateRaw(json.RawMessage(data))
	})
}

func FuzzHandleJSONRPC(f *testing.F) {
	guard := mcpguard.New(
		mcpguard.WithAllowedTools("search", "ping"),
		mcpguard.WithSchema("search", mcpguard.MustParseSchema(json.RawMessage(`{
			"type": "object",
			"required": ["q"],
			"properties": {"q": {"type": "string", "minLength": 1}}
		}`))),
	)
	next := func(_ context.Context, _ []byte) ([]byte, error) {
		return []byte(`{"jsonrpc":"2.0","id":1,"result":{}}`), nil
	}

	f.Add([]byte(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search","arguments":{"q":"go"}}}`))
	f.Add([]byte(`{"jsonrpc":"2.0","id":"abc","method":"tools/list"}`))
	f.Add([]byte(`{"jsonrpc":"2.0","id":9007199254740993,"method":"tools/call","params":{"name":"blocked"}}`))
	f.Add([]byte(`{invalid`))

	f.Fuzz(func(_ *testing.T, payload []byte) {
		_, _ = guard.HandleJSONRPC(context.Background(), mcpguard.CallMeta{
			TenantID:  "fuzz-tenant",
			SessionID: "fuzz-session",
		}, payload, next)
	})
}

func FuzzOutputGuardApply(f *testing.F) {
	og := mcpguard.NewOutputGuard(mcpguard.OutputGuardConfig{
		MaxOutputBytes:     512,
		TruncateOnOverflow: true,
		RedactSecrets:      true,
		RedactPII:          true,
	})

	f.Add([]byte(`{"msg":"hello world"}`))
	f.Add([]byte(`{"token":"sk-proj-1234567890abcdefghijklmnop","email":"a@b.com"}`))
	f.Add([]byte(`{"jwt":"Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFUP0THsR8U"}`))

	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _, _ = og.Apply(json.RawMessage(data))
	})
}
