# Contributing to Omniflow-ACP

Contributions are welcome — especially new agent adapters, recorded JSON fixtures, and Open-Standard ACP protocol improvements.

## Local Development

```bash
# Run linter & full test suite
go vet ./...
go test -race -count=1 ./...

# Build static single-binary CLI
CGO_ENABLED=0 go build -o ./acp-cli ./cmd/acp-cli
```

## Adding a New Adapter

1. **Open-Standard ACP agent (JSON-RPC 2.0 over stdio):**
   Add a constructor in `pkg/adapters/acp_native.go` wrapping `newConfiguredACPAdapter(ACPStdioConfig{...})` and register it in `pkg/adapters/registry.go`.
2. **Non-interactive CLI agent:**
   Add a file in `pkg/adapters/<name>.go` wrapping `NewCLIAdapter(CLIAdapterConfig{...})` and register it in `pkg/adapters/registry.go`.
3. **Tests:**
   - Every adapter must pass `acptest.RunAdapterConformance` using a deterministic stub binary (no network or live API key required during `go test`).
   - Add a sample output line to `pkg/adapters/golden_test.go` if the CLI emits a new JSON event shape.
4. **Keep `pkg/acp` and `cmd/acp-cli` decoupled:**
   - Zero third-party Go dependencies in `go.mod`.
   - Never import `os/exec` inside `cmd/acp-cli`.

See [docs/creating-an-adapter.md](docs/creating-an-adapter.md) for a complete walkthrough.
