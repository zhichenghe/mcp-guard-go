# Contributing to `mcp-guard-go`

Thank you for your interest in contributing! `mcp-guard-go` aims to stay **zero-dependency (Go stdlib only)**, deterministic, concurrency-safe, and low-overhead.

## Guidelines

1. **Zero external dependencies**: Core packages must only import the Go standard library (`go.mod` must remain dependency-free).
2. **Go 1.22+ compatibility**: Avoid language or stdlib features newer than Go 1.22 in core packages.
3. **Verify before opening a PR**:
   ```bash
   gofmt -l .
   go vet ./...
   go test -race -cover ./...
   go test -run=^$ -bench=. -benchmem ./...
   go build ./examples/...
   ```
4. **Concurrency & edge cases**: Every bug fix or new primitive should include a deterministic `-race` test covering the failure mode.
