# Omniflow-ACP

[![CI](https://github.com/Omniflow-id/Omniflow-ACP/actions/workflows/ci.yml/badge.svg)](https://github.com/Omniflow-id/Omniflow-ACP/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/Omniflow-id/Omniflow-ACP.svg)](https://pkg.go.dev/github.com/Omniflow-id/Omniflow-ACP)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Zero-dependency Go library (`pkg/acp`, `pkg/adapters`) and single-binary CLI (`acp-cli`) that unifies communication with AI coding agents behind one Agent Communication Protocol (ACP) contract.

Supports **three transports** behind the same `pkg/acp.Adapter` interface:
- **Open-Standard ACP (`acp-stdio`):** Bidirectional JSON-RPC 2.0 over stdio ([agentclientprotocol.com](https://agentclientprotocol.com)) — supporting `initialize`, `authenticate`, `session/new`, `session/load`, `session/resume`, `session/set_model`, `session/set_config_option`, `session/prompt` (text + images), `mcpServers`, `session/update`, `usage_update`, `session/request_permission`, and `session/cancel`.
- **CLI Wrapper (`cli`):** Non-interactive NDJSON/text streaming wrappers with Unix process-group cancellation and Windows `.cmd`/Cursor shim resolution.
- **BYOK HTTP (`http`):** OpenAI-compatible (`/chat/completions`) and Anthropic-compatible (`/v1/messages`) SSE streaming adapters for API-key providers (OpenAI, Anthropic, Orvix, OpenRouter, Ollama, LiteLLM).

Plus **`acp-cli serve`** — a localhost HTTP + SSE gateway so Web, Tauri, Electron, Python, Rust, or mobile chat apps can orchestrate all 24 adapters as a sidecar without writing Go.

## Installation

```bash
# Install the CLI binary
go install github.com/Omniflow-id/Omniflow-ACP/cmd/acp-cli@latest

# Or add the Go library to your project
go get github.com/Omniflow-id/Omniflow-ACP
```

## Quick Start (`acp-cli`)

```bash
# List all 24 built-in adapters, transports, and capability matrix
acp-cli adapters

# Start local HTTP + SSE sidecar gateway (for Web / Tauri / Electron / TS / Python / Rust apps)
acp-cli serve --addr 127.0.0.1:8787

# Check local readiness (runs live ACP v1 initialize handshake for ACP servers)
acp-cli doctor --available-only

# List dynamic models exposed by an Open-Standard ACP server
acp-cli models --adapter opencode-acp

# Smoke-test streaming without API keys
acp-cli run --adapter mock "hello omniflow"
acp-cli inspect --adapter mock "tool"

# Run any registered CLI or Open-Standard ACP adapter
acp-cli run --adapter claude --timeout 60s "explain go.mod in 1 sentence"
acp-cli run --adapter agy-acp --yolo --timeout 60s "list files in pkg/"
acp-cli run --adapter commandcode-acp --timeout 60s "summarize README.md"

# Compare multiple agents side-by-side on the same prompt
acp-cli compare --adapters claude,codex,opencode-acp "explain go.mod in 1 line"

# Run ANY Open-Standard ACP stdio server directly (even unregistered ones)
acp-cli run --acp-cmd "codex-acp" "summarize git status"
```

## Built-in Adapters (24)

| Adapter | Transport | Binary / Command | Resume | Approval | Structured | `--yolo` |
|---|---|---|---|---|---|---|
| `agy` | `cli` | `agy -p --output-format stream-json` | Yes | No | Yes | Yes |
| `agy-acp` | `acp-stdio` | `agy acp --stdio` | Yes | Yes | No | Yes |
| `anthropic-compat` | `http` | `ANTHROPIC_BASE_URL` + `ANTHROPIC_API_KEY` | Yes | No | No | No |
| `claude` | `cli` | `claude -p --output-format stream-json` | Yes | No | Yes | Yes |
| `cline` | `acp-stdio` | `cline --acp` | Yes | Yes | No | Yes |
| `codex` | `cli` | `codex exec --json` | Yes | No | Yes | Yes |
| `codex-acp` | `acp-stdio` | `codex-acp` | Yes | Yes | No | Yes |
| `commandcode` | `cli` | `cmd -p --output-format json` | Yes | No | No | Yes |
| `commandcode-acp` | `acp-stdio` | `cmd acp` | Yes | Yes | No | Yes |
| `cursor` | `acp-stdio` | `cursor-agent acp` (`agent`) | Yes | Yes | No | Yes |
| `dsh` | `cli` | `dsh --profile headless --json` | Yes | No | No | Yes |
| `dsh-acp` | `acp-stdio` | `dsh --profile acp` | Yes | Yes | No | Yes |
| `gemini` | `acp-stdio` | `gemini --acp` | Yes | Yes | No | Yes |
| `goose` | `acp-stdio` | `goose acp` | Yes | Yes | No | Yes |
| `grok` | `cli` | `grok -p` (`--always-approve`) | No | No | No | Yes |
| `grok-acp` | `acp-stdio` | `grok agent stdio` | Yes | Yes | No | Yes |
| `kimi` | `acp-stdio` | `kimi acp` | Yes | Yes | No | Yes |
| `mock` | `mock` | built-in in-memory | Yes | Yes | Yes | Yes |
| `omp` | `cli` | `omp -p --mode=json` | Yes | No | No | Yes |
| `openai-compat` | `http` | `OPENAI_BASE_URL` + `OPENAI_API_KEY` | Yes | No | Yes | No |
| `opencode` | `cli` | `opencode run --format json` | Yes | No | No | Yes |
| `opencode-acp` | `acp-stdio` | `opencode acp` | Yes | Yes | No | Yes |
| `pi` | `cli` | `pi -p --mode json` | Yes | No | No | No |
| `qwen` | `acp-stdio` | `qwen --acp` | Yes | Yes | No | Yes |

## Local HTTP + SSE Sidecar (`acp-cli serve`)

```bash
acp-cli serve --addr 127.0.0.1:8787
```

Endpoints:
- `GET /health`
- `GET /v1/adapters`
- `GET /v1/doctor?available_only=true`
- `POST /v1/sessions` — `{"adapter":"opencode-acp","work_dir":"."}`
- `POST /v1/sessions/{id}/prompt` — streams `text/event-stream` (`?stream=false` for JSON)
- `POST /v1/sessions/{id}/cancel`
- `DELETE /v1/sessions/{id}`

## Go Library Usage

### Single Adapter (Streaming + Permission Policy)

```go
reg := adapters.DefaultRegistry()
ad, err := reg.Get("opencode-acp") // swap to "agy-acp", "claude", "codex", "commandcode-acp", etc.
if err != nil {
    return err
}

sess, err := ad.InitSession(ctx, acp.SessionOptions{
    WorkDir: ".",
    MCPServers: []acp.MCPServer{
        {Name: "docs", Command: "npx", Args: []string{"-y", "@modelcontextprotocol/server-everything"}},
    },
})
if err != nil {
    return err
}
defer ad.CloseSession(context.Background(), sess.ID)

stream, err := ad.SendPrompt(ctx, sess, acp.Request{
    Prompt:         "List TODOs in this repo",
    PermissionMode: acp.PermissionModeDefault,
    ApprovalHandler: func(ctx context.Context, tool acp.ToolCallPayload) acp.ApprovalDecision {
        return acp.ApprovalAllowOnce
    },
})
for ev := range stream {
    if ev.Type == acp.EventMessageDelta {
        fmt.Print(ev.Text)
    }
}
```

### Automatic Multi-Agent Fallback (`FallbackRouter`)

```go
router := acp.NewFallbackRouter(adapters.DefaultRegistry(), "agy-acp", "opencode-acp", "claude", "codex")
res, err := router.Execute(ctx, acp.SessionOptions{WorkDir: "."}, acp.Request{
    Prompt:         "Summarize recent commits",
    PermissionMode: acp.PermissionModeAuto,
})
```

See [examples/basic/main.go](examples/basic/main.go) and [docs/creating-an-adapter.md](docs/creating-an-adapter.md).

## Contributing & License

See [CONTRIBUTING.md](CONTRIBUTING.md). Licensed under the [MIT License](LICENSE).
