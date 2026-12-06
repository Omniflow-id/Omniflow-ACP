package adapters

import (
	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

// NewCommandCodeCLIAdapter creates a CLI-backed ACP adapter for Command Code (`cmd -p`).
func NewCommandCodeCLIAdapter(opts ...Option) *CLIAdapter {
	cfg := CLIAdapterConfig{
		Name:        "commandcode",
		Binary:      "cmd",
		VersionArgs: []string{"--version"},
		Capabilities: acp.Capabilities{
			Transport:                acp.TransportCLI,
			SupportsStreaming:        true,
			SupportsSessionResume:    true,
			SupportsToolApproval:     false,
			SupportsStructuredOutput: false,
			SupportsAutoApprove:      true,
		},
		BuildCommand: func(session *acp.Session, req acp.Request) (CommandSpec, error) {
			args := []string{"-p", "--output-format", "json", "--skip-onboarding"}
			if session.Resumed {
				args = append(args, "--resume", session.ID)
			}
			switch req.PermissionMode {
			case acp.PermissionModeAuto:
				args = append(args, "--yolo")
			case acp.PermissionModePlan:
				args = append(args, "--plan")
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
