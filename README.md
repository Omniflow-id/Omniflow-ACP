# Omniflow-ACP

Reference implementation, shared Go package (`pkg/acp`, `pkg/adapters`), and thin CLI testing harness (`cmd/acp-cli`) for unifying communication between Omniflow Go applications and AI coding agents behind one Agent Communication Protocol (ACP) contract.

Supports **dual transports** behind the same `pkg/acp.Adapter` interface (21 built-in adapters):
- **`cli` transport:** non-interactive CLI wrappers for `agy`, `claude`, `codex`, `commandcode`, `dsh`, `grok`, `omp`, `opencode`, and `pi`.
- **`acp-stdio` transport (Open-Standard ACP JSON-RPC 2.0 over stdio):** built-in adapters for `agy-acp`, `cline`, `codex-acp`, `commandcode-acp`, `cursor`, `dsh-acp`, `gemini`, `goose`, `kimi`, `opencode-acp`, and `qwen`, plus `adapters.NewGenericACPAdapter` / `--acp-cmd` for any other ACP server.
- **`mock` transport:** deterministic in-memory adapter for CI and smoke tests.

## Quick Start

```bash
# Build single static binary (no CGO required)
CGO_ENABLED=0 go build -o acp-cli ./cmd/acp-cli

# List registered adapters, transports, and capability matrix
./acp-cli adapters

# Check local binary readiness (including live ACP JSON-RPC initialize handshake)
./acp-cli doctor --available-only

# List dynamic models exposed by an Open-Standard ACP adapter
./acp-cli models --adapter opencode-acp

# Compare multiple adapters side-by-side on the same prompt
./acp-cli compare --adapters mock,claude,opencode-acp "explain go.mod in 1 line"

# Smoke-test streaming with the built-in mock adapter
./acp-cli run --adapter mock "halo omniflow"

# Run via native Open-Standard ACP JSON-RPC 2.0 stdio
./acp-cli run --adapter opencode-acp "explain go.mod in 2 lines"
./acp-cli run --adapter agy-acp --yolo "list files in pkg/"

# Run ANY future Open-Standard ACP stdio server directly
./acp-cli run --acp-cmd "codex-acp" "summarize git status"
```

## Permission Mode (Hybrid)

- **Default (safe):** Without `--yolo`, adapters run with their native default permission posture (no permission bypass flags).
- **Auto-approve (`--yolo`):** Passing `--yolo` sets `acp.PermissionModeAuto` on `acp.Request`, which each supporting adapter maps to its non-interactive auto-approve flag (`--dangerously-skip-permissions`, `--dangerously-bypass-approvals-and-sandbox`, `--auto`, `--plan-yolo`, `--approval-policy never`). Adapters that do not support auto-approve (e.g. `pi`) reject `PermissionModeAuto` upfront with `acp.ErrUnsupportedCapability`.
- **Plan mode (`--plan`):** Sets `acp.PermissionModePlan` (read-only / plan posture where supported).

## Go Package Usage

See [examples/basic/main.go](examples/basic/main.go) for a complete runnable example:

```go
reg := adapters.DefaultRegistry()
adapter, err := reg.Get("claude") // swap to "codex", "opencode", "agy", "pi", "omp", "dsh", or "mock"
if err != nil {
    return err
}

sess, err := adapter.InitSession(ctx, acp.SessionOptions{WorkDir: "."})
if err != nil {
    return err
}
defer adapter.CloseSession(context.Background(), sess.ID)

stream, err := adapter.SendPrompt(ctx, sess, acp.Request{
    Prompt:         "List TODOs in this repo",
    PermissionMode: acp.PermissionModeDefault,
})
```

## Extending with Custom Adapters

See [docs/creating-an-adapter.md](docs/creating-an-adapter.md).

## Testing

```bash
go test ./...
```
