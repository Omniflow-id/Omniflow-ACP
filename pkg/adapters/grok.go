package adapters

import (
	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

// NewGrokAdapter creates a CLI-backed ACP adapter for xAI Grok Build (`grok -p`).
func NewGrokAdapter(opts ...Option) *CLIAdapter {
	cfg := CLIAdapterConfig{
		Name:        "grok",
		Binary:      "grok",
		VersionArgs: []string{"--version"},
		Capabilities: acp.Capabilities{
			Transport:                acp.TransportCLI,
			SupportsStreaming:        true,
			SupportsSessionResume:    false,
			SupportsToolApproval:     false,
			SupportsStructuredOutput: false,
			SupportsAutoApprove:      true,
		},
		BuildCommand: func(session *acp.Session, req acp.Request) (CommandSpec, error) {
			var args []string
			if model := resolveModel(session, req); model != "" {
				args = append(args, "--model", model)
			}
			switch req.PermissionMode {
			case acp.PermissionModeAuto:
				args = append(args, "--always-approve")
			case acp.PermissionModePlan:
				args = append(args, "--permission-mode", "default")
			}
			args = append(args, "-p", req.Prompt)
			return CommandSpec{Args: args}, nil
		},
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return NewCLIAdapter(cfg)
}
