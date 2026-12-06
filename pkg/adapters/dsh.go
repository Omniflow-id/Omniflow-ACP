package adapters

import (
	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

// NewDshAdapter creates an ACP adapter backed by the DeepSeek Harness CLI (`dsh --profile headless`).
func NewDshAdapter(opts ...Option) *CLIAdapter {
	cfg := CLIAdapterConfig{
		Name:        "dsh",
		Binary:      "dsh",
		VersionArgs: []string{"--version"},
		Capabilities: acp.Capabilities{
			SupportsStreaming:        true,
			SupportsSessionResume:    true,
			SupportsToolApproval:     false,
			SupportsStructuredOutput: false,
			SupportsAutoApprove:      true,
		},
		BuildCommand: func(session *acp.Session, req acp.Request) (CommandSpec, error) {
			args := []string{"--profile", "headless", "--json"}
			if session.Resumed {
				args = append(args, "--session-id", session.ID)
			}
			switch req.PermissionMode {
			case acp.PermissionModeAuto:
				args = append(args, "--approval-policy", "never")
			case acp.PermissionModePlan:
				args = append(args, "--approval-policy", "ask")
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
