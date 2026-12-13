package adapters

import (
	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

// NewOmpAdapter creates an ACP adapter backed by the omp CLI (`omp`).
func NewOmpAdapter(opts ...Option) *CLIAdapter {
	cfg := CLIAdapterConfig{
		Name:        "omp",
		Binary:      "omp",
		VersionArgs: []string{"--version"},
		ReadyProbe: &ReadyProbe{
			Args:     []string{"models"},
			NotReady: []string{"No models available", "No default model selected"},
			Hint:     "run `omp login` or set a provider API key",
		},
		Capabilities: acp.Capabilities{
			SupportsStreaming:        true,
			SupportsSessionResume:    true,
			SupportsToolApproval:     false,
			SupportsStructuredOutput: false,
			SupportsAutoApprove:      true,
		},
		BuildCommand: func(session *acp.Session, req acp.Request) (CommandSpec, error) {
			args := []string{"-p", "--mode=json"}
			if session.Resumed {
				args = append(args, "--resume="+session.ID)
			}
			if model := resolveModel(session, req); model != "" {
				args = append(args, "--model="+model)
			}
			if req.PermissionMode == acp.PermissionModeAuto {
				args = append(args, "--plan-yolo")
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
