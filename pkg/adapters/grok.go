package adapters

import (
	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

// NewGrokAdapter creates an ACP adapter backed by Grok CLI / Grok Bot (`grok -p`).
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
			SupportsAutoApprove:      false,
		},
		BuildCommand: func(session *acp.Session, req acp.Request) (CommandSpec, error) {
			args := []string{"-p", req.Prompt}
			if model := resolveModel(session, req); model != "" {
				args = append([]string{"--model", model}, args...)
			}
			return CommandSpec{Args: args}, nil
		},
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return NewCLIAdapter(cfg)
}
