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

# Expose all 24 adapters as an MCP server (JSON-RPC 2.0 over stdio)
acp-cli mcp-serve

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

# Run Claude Code under a named account, unattended, with its own permission rules
acp-cli run --adapter claude --profile work --guarded --settings rules.json - < brief.md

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

### Accounts and unattended runs

| Flag | Works with | What it does |
|---|---|---|
| `--profile <name>` | `claude` | Calls `claude-profile <name> <claude args>` from your `PATH`: a script of yours that sets `CLAUDE_CONFIG_DIR` for that account and starts `claude` |
| `--guarded` | `claude`, `codex`, `agy` | Runs without prompts but keeps the agent's own permission checks |
| `--settings <path>` | `claude`, `agy` | Applies a settings file, such as allow and deny rules, to this run only |
| `--add-dir <dir>` | `claude`, `codex`, `agy` | Lets the agent use one more directory. Repeatable |

Codex has no per-run rules file, so `--settings` is rejected there; `--guarded` relies on its sandbox and automatic review.

`--yolo` turns the permission checks off, so `--settings` rules may not apply to it. An adapter
that does not support one of these options returns an error instead of ignoring it.

## Local HTTP + SSE Sidecar (`acp-cli serve`)

```bash
acp-cli serve --addr 127.0.0.1:8787
```

CORS is disabled by default (`--allow-origin ""`), and cross-origin write requests are rejected unless explicitly allowed. Pass `--allow-origin <origin>` explicitly when a browser frontend needs cross-origin access.

To require `Authorization: Bearer <token>` on all `/v1/*` routes (`GET /health` remains unauthenticated), set `ACP_SERVE_TOKEN` (preferred over `--auth-token <token>` so the secret is not exposed in process listings such as `ps`).

Endpoints:
- `GET /health`
- `GET /v1/adapters`
- `GET /v1/doctor?available_only=true`
- `POST /v1/sessions` — `{"adapter":"opencode-acp","work_dir":"."}`
- `POST /v1/sessions/{id}/prompt` — streams `text/event-stream` (`?stream=false` for JSON)
- `POST /v1/sessions/{id}/approvals/{callId}` — resolve an interactive tool approval
- `POST /v1/sessions/{id}/cancel`
- `DELETE /v1/sessions/{id}`

### OpenAI SDK

Start `acp-cli serve` from your agent's workspace. Set the SDK base URL to
`http://127.0.0.1:8787/v1` and use an adapter name as the model.

```python
from openai import OpenAI

client = OpenAI(base_url="http://127.0.0.1:8787/v1", api_key="local")
for chunk in client.chat.completions.create(
    model="codex",
    messages=[{"role": "user", "content": "Summarize this repository."}],
    stream=True,
):
    if chunk.choices:
        print(chunk.choices[0].delta.content or "", end="", flush=True)
```

`GET /v1/models` lists the registered adapters that are ready on this server,
as `acp-cli doctor` reports them; the check is cached for 30 seconds, so a
newly installed or logged-in agent appears shortly after. Add `?details=true` to include an
`omniflow` object on each model with its `transport`, configured `mode`,
`supported_modes`, and whether the adapter supports `streaming`.
Use `acp-cli doctor --available-only`
to check which are ready. `POST /v1/chat/completions` supports text strings
with `system`, `developer`, `user`, and `assistant` roles and returns one
choice as JSON or SSE. Send the full chat history with each request. The
gateway uses the adapter's default permissions and denies interactive
permission requests. `local` satisfies the SDK's API key requirement when authentication is not enabled; if `--auth-token` or `ACP_SERVE_TOKEN` is configured, pass that token as `api_key`.

The gateway accepts extra Chat Completions options and ignores unsupported
ones, including sampling parameters and client-supplied tool definitions. The
HTTP provider adapters forward output token limits and stop sequences.
CLI and ACP stdio adapters use the agent's defaults for these settings.

### Chat Completions modes

```bash
acp-cli serve --openai-mode temporary --openai-adapter-mode commandcode-acp=chat
```

- `agent` is the default and runs the agent in the server's workspace.
- `temporary` starts each request in a fresh empty directory. The agent can
  still use its tools and user configuration. The directory sets the working
  directory without providing an OS sandbox.
- `chat` uses a fresh workspace, sends the supplied conversation and system
  instructions (or a short default), and disables agent tools. It is supported by
  `commandcode-acp`, `openai-compat`, and `anthropic-compat`.
  Command Code uses `COMMAND_CODE_API_KEY` or its existing login and starts
  with a separate temporary settings directory.

Repeat `--openai-adapter-mode adapter=mode` to configure more adapters. These
modes apply to `/v1/chat/completions`. See `supports_chat_only` in
`GET /v1/adapters` to discover adapters supporting `chat`.

### Access logs

```bash
acp-cli serve --openai-adapter-mode commandcode-acp=chat --access-log 2>>acp-serve.log
```

`--access-log` writes one JSON line to stderr per HTTP request. Entries include
the method, matched route, HTTP status, and duration in milliseconds. Chat
Completions also log the selected adapter, mode, outcome, and token usage when
reported by the backend. An SSE request can log HTTP 200 with an `error` or
`canceled` outcome after the stream has started. Logs omit conversation content,
raw URLs, headers, and credentials.

### Interactive Tool Approval

When an ACP agent requests permission to run a tool, the gateway emits a
`tool.approval_required` SSE event and (with `interactive_approval` enabled)
waits for a decision from your frontend before resuming the stream.

```bash
# Enable interactive approval for this prompt (ignored in "auto"/yolo mode)
curl -N -X POST http://127.0.0.1:8787/v1/sessions/$SID/prompt \
  -H 'Content-Type: application/json' \
  -d '{"prompt":"run the tests","interactive_approval":true}'

# ... the SSE stream emits: event: tool.approval_required (data contains tool_call.id) ...

# Allow once / allow always / deny for that tool call
curl -X POST http://127.0.0.1:8787/v1/sessions/$SID/approvals/$CALL_ID \
  -H 'Content-Type: application/json' \
  -d '{"decision":"allow_once"}'
```

Decisions are `allow_once`, `allow_always`, or `deny`. `interactive_approval`
defaults to `false`, preserving the previous auto-deny behaviour. A pending
approval is released (as `deny`) if the session is deleted or the client
disconnects, so the stream never deadlocks.

## MCP Server (`acp-cli mcp-serve`)

```bash
acp-cli mcp-serve
```

Runs an MCP (Model Context Protocol, protocol version `2024-11-05`) server over
newline-delimited JSON-RPC 2.0 on stdio, letting MCP clients (Claude,
Antigravity, Cursor, OpenCode, etc.) call any of the 24 adapters as tools. All
diagnostics go to `stderr`; `stdout` carries only JSON-RPC.

Supported methods: `initialize`, `notifications/initialized`, `ping`,
`tools/list`, `tools/call`.

Tools exposed:

| Tool | Arguments | Returns |
|---|---|---|
| `acp_adapters` | — | Registered adapters + capabilities |
| `acp_doctor` | `available_only?: bool` | `DoctorAll` health statuses |
| `acp_run` | `adapter`, `prompt`, `work_dir?`, `model?`, `yolo?`, `timeout_sec?` | Text, `usage`, `session_id` (or structured error) |
| `acp_compare` | `adapters: string[]`, `prompt`, `work_dir?`, `yolo?`, `timeout_sec?` | Parallel results array + per-adapter duration |

Example MCP client config (stdio transport):

```json
{
  "mcpServers": {
    "omniflow-acp": { "command": "acp-cli", "args": ["mcp-serve"] }
  }
}
```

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

## Live Adapter Smoke Test (opt-in)

The default `go test ./...` run is 100% offline. To exercise the real agent
parsers against binaries installed on your machine, opt in explicitly:

```bash
# Probe every local adapter that Doctor reports as available
ACP_LIVE=1 go test -v ./pkg/adapters -run TestLiveAdaptersSmoke

# Or target specific adapters
ACP_LIVE=1 ACP_LIVE_ADAPTERS=agy-acp,opencode-acp,claude \
  go test -v ./pkg/adapters -run TestLiveAdaptersSmoke
```

Each adapter is sent a short read-only prompt (`"Reply with exactly one word: PONG"`)
with a 45s timeout; the test asserts at least one non-empty `message.delta` and
exactly one `session.completed`. The `mock`, `openai-compat`, and
`anthropic-compat` adapters are excluded by default (no meaningful binary / paid
API keys).

## Contributing & License

See [CONTRIBUTING.md](CONTRIBUTING.md). Licensed under the [MIT License](LICENSE).
