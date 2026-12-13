package adapters

import (
	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

// NewPiAdapter creates an ACP adapter backed by the pi coding agent CLI (`pi`).
func NewPiAdapter(opts ...Option) *CLIAdapter {
	cfg := CLIAdapterConfig{
		Name:        "pi",
		Binary:      "pi",
		VersionArgs: []string{"--version"},
		ReadyProbe: &ReadyProbe{
			Args:     []string{"--list-models"},
			NotReady: []string{"No models available"},
			Hint:     "run `pi auth login <provider>` or set a provider API key",
		},
		Capabilities: acp.Capabilities{
			SupportsStreaming:        true,
			SupportsSessionResume:    true,
			SupportsToolApproval:     false,
			SupportsStructuredOutput: false,
			SupportsAutoApprove:      false,
		},
		BuildCommand: func(session *acp.Session, req acp.Request) (CommandSpec, error) {
			args := []string{"-p", "--mode", "json"}
			if session.Resumed {
				args = append(args, "--session", session.ID)
			}
			if model := resolveModel(session, req); model != "" {
				args = append(args, "--model", model)
			}
			args = append(args, "--", req.Prompt)
			return CommandSpec{Args: args}, nil
		},
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return NewCLIAdapter(cfg)
}
