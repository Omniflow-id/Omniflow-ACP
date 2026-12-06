# Creating a New ACP Adapter

Adding a new AI CLI tool to `Omniflow-ACP` requires implementing `acp.Adapter` (or wrapping `adapters.NewCLIAdapter`) and registering it in an `acp.Registry`. No changes to `pkg/acp` or `cmd/acp-cli` are needed.

## 1. Wrap a CLI Binary with `adapters.NewCLIAdapter`

```go
package myadapter

import (
	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/adapters"
)

func NewMyToolAdapter(opts ...adapters.Option) *adapters.CLIAdapter {
	cfg := adapters.CLIAdapterConfig{
		Name:        "mytool",
		Binary:      "mytool",
		VersionArgs: []string{"--version"},
		Capabilities: acp.Capabilities{
			SupportsStreaming:        true,
			SupportsSessionResume:    false,
			SupportsToolApproval:     false,
			SupportsStructuredOutput: false,
			SupportsAutoApprove:      true,
		},
		BuildCommand: func(session *acp.Session, req acp.Request) (adapters.CommandSpec, error) {
			args := []string{"run", "--json"}
			if req.PermissionMode == acp.PermissionModeAuto {
				args = append(args, "--yes")
			}
			args = append(args, req.Prompt)
			return adapters.CommandSpec{Args: args}, nil
		},
		// Omit ParseLine to use adapters.ParseGenericStreamLine, or provide a custom parser.
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return adapters.NewCLIAdapter(cfg)
}
```

## 2. Register in Your Application (or `DefaultRegistry`)

```go
reg := adapters.DefaultRegistry()
reg.MustRegister(myadapter.NewMyToolAdapter())
```

## 3. Connect Any Open-Standard ACP JSON-RPC 2.0 Stdio Agent

When a CLI agent (or bridge such as `claude-code-acp` / `codex-acp`) implements the open **Agent Client Protocol (ACP)** JSON-RPC 2.0 over stdio, you do not need custom flag builders or stdout parsers — register it directly with `adapters.NewGenericACPAdapter`:

```go
reg := adapters.DefaultRegistry()
reg.MustRegister(adapters.NewGenericACPAdapter("codex-acp", "codex-acp"))
```

Bidirectional `session/request_permission` callbacks are handled automatically:
- Default safe mode cancels permission requests without hanging.
- `PermissionModeAuto` (`--yolo`) auto-selects an allow option.
- Set `req.ApprovalHandler` in Go to plug in custom interactive or policy-based approvals.

## 4. Run the Shared Conformance Suite

Every adapter should pass `acptest.RunAdapterConformance` using a stub binary (no network or live API key required):

```go
func TestMyToolConformance(t *testing.T) {
	acptest.RunAdapterConformance(t, func(t *testing.T) acp.Adapter {
		return NewMyToolAdapter(adapters.WithBinary("/path/to/stub"))
	})
}
```
