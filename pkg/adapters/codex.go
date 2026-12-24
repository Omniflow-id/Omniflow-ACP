package adapters

import (
	"os"
	"strings"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

// NewCodexAdapter creates an ACP adapter backed by the Codex CLI (`codex exec`).
func NewCodexAdapter(opts ...Option) *CLIAdapter {
	cfg := CLIAdapterConfig{
		Name:        "codex",
		Binary:      "codex",
		VersionArgs: []string{"--version"},
		Capabilities: acp.Capabilities{
			SupportsStreaming:        true,
			SupportsSessionResume:    true,
			SupportsToolApproval:     false,
			SupportsStructuredOutput: true,
			SupportsAutoApprove:      true,
			SupportsGuarded:          true,
			SupportsAddDirs:          true,
		},
		BuildCommand: func(session *acp.Session, req acp.Request) (CommandSpec, error) {
			// `exec resume` rejects the flags set here, so they go before the subcommand.
			args := []string{"exec"}
			for _, dir := range session.AddDirs {
				args = append(args, "--add-dir", dir)
			}
			switch req.PermissionMode {
			case acp.PermissionModePlan:
				args = append(args, "--sandbox", "read-only")
			case acp.PermissionModeGuarded:
				args = append(args, "--approve-for-me")
			}
			if session.Resumed {
				args = append(args, "resume", session.ID)
			}
			args = append(args, "--json")
			if model := resolveModel(session, req); model != "" {
				args = append(args, "--model", model)
			}
			if req.PermissionMode == acp.PermissionModeAuto {
				args = append(args, "--dangerously-bypass-approvals-and-sandbox")
			}

			var cleanup func()
			if schema := strings.TrimSpace(req.JSONSchema); schema != "" {
				if strings.HasPrefix(schema, "{") {
					tmp, err := os.CreateTemp("", "acp-codex-schema-*.json")
					if err != nil {
						return CommandSpec{}, acp.NewError(acp.CodeInternal, "failed to create temp schema file", err)
					}
					if _, err := tmp.WriteString(schema); err != nil {
						_ = tmp.Close()
						_ = os.Remove(tmp.Name())
						return CommandSpec{}, acp.NewError(acp.CodeInternal, "failed to write temp schema file", err)
					}
					_ = tmp.Close()
					schemaPath := tmp.Name()
					cleanup = func() { _ = os.Remove(schemaPath) }
					args = append(args, "--output-schema", schemaPath)
				} else {
					args = append(args, "--output-schema", schema)
				}
			}

			args = append(args, req.Prompt)
			return CommandSpec{Args: args, Cleanup: cleanup}, nil
		},
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return NewCLIAdapter(cfg)
}
