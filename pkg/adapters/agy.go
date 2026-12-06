package adapters

import (
	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

// NewAgyAdapter creates an ACP adapter backed by the Antigravity CLI (`agy`).
func NewAgyAdapter(opts ...Option) *CLIAdapter {
	cfg := CLIAdapterConfig{
		Name:        "agy",
		Binary:      "agy",
		VersionArgs: []string{"--version"},
		Capabilities: acp.Capabilities{
			SupportsStreaming:        true,
			SupportsSessionResume:    true,
			SupportsToolApproval:     false,
			SupportsStructuredOutput: true,
			SupportsAutoApprove:      true,
		},
		BuildCommand: func(session *acp.Session, req acp.Request) (CommandSpec, error) {
			args := []string{"-p", "--output-format", "stream-json"}
			if session.Resumed {
				args = append(args, "--resume", session.ID)
			}
			if model := resolveModel(session, req); model != "" {
				args = append(args, "--model", model)
			}
			switch req.PermissionMode {
			case acp.PermissionModeAuto:
				args = append(args, "--dangerously-skip-permissions")
			case acp.PermissionModePlan:
				args = append(args, "--mode", "plan")
			}
			if req.JSONSchema != "" {
				args = append(args, "--json-schema", req.JSONSchema)
			}
			args = append(args, req.Prompt)
			return CommandSpec{Args: args}, nil
		},
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return NewCLIAdapter(cfg)
}
