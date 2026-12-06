# Omniflow-ACP

Reference implementation, shared Go package (`pkg/acp`, `pkg/adapters`), and thin CLI testing harness (`cmd/acp-cli`) for unifying communication between Omniflow Go applications and AI coding agent CLIs (`agy`, `claude`, `codex`, `dsh`, `omp`, `opencode`, `pi`) behind one Agent Communication Protocol (ACP) contract.

## Quick Start

```bash
# Build single static binary (no CGO required)
CGO_ENABLED=0 go build -o acp-cli ./cmd/acp-cli

# List registered adapters and capability matrix
./acp-cli adapters

# Check local binary readiness
./acp-cli doctor

# Smoke-test streaming with the built-in mock adapter
./acp-cli run --adapter mock "halo omniflow"

# Inspect raw request/event JSON envelopes
./acp-cli inspect --adapter mock "tool"

# Run a real adapter with non-interactive auto-approve (--yolo)
./acp-cli run --adapter claude --yolo --timeout 60s "explain go.mod in 2 lines"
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
