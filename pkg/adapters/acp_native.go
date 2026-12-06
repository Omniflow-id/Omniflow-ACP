package adapters

import (
	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

// NewAgyACPAdapter creates an Open-Standard ACP JSON-RPC 2.0 stdio adapter
// backed by `agy acp --stdio`.
func NewAgyACPAdapter(opts ...ACPStdioOption) *ACPStdioAdapter {
	cfg := ACPStdioConfig{
		Name:   "agy-acp",
		Binary: "agy",
		Args:   []string{"acp", "--stdio"},
		Capabilities: acp.Capabilities{
			Transport:                acp.TransportACPStdio,
			SupportsStreaming:        true,
			SupportsSessionResume:    true,
			SupportsToolApproval:     true,
			SupportsStructuredOutput: false,
			SupportsAutoApprove:      true,
		},
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return NewACPStdioAdapter(cfg)
}

// NewOpenCodeACPAdapter creates an Open-Standard ACP JSON-RPC 2.0 stdio adapter
// backed by `opencode acp`.
func NewOpenCodeACPAdapter(opts ...ACPStdioOption) *ACPStdioAdapter {
	cfg := ACPStdioConfig{
		Name:   "opencode-acp",
		Binary: "opencode",
		Args:   []string{"acp"},
		Capabilities: acp.Capabilities{
			Transport:                acp.TransportACPStdio,
			SupportsStreaming:        true,
			SupportsSessionResume:    true,
			SupportsToolApproval:     true,
			SupportsStructuredOutput: false,
			SupportsAutoApprove:      true,
		},
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return NewACPStdioAdapter(cfg)
}

// NewGenericACPAdapter wraps any Open-Standard ACP JSON-RPC 2.0 stdio server
// (for example future `claude acp`, `codex acp`, `claude-code-acp`, or `codex-acp`).
func NewGenericACPAdapter(name, binary string, args ...string) *ACPStdioAdapter {
	return NewACPStdioAdapter(ACPStdioConfig{
		Name:   name,
		Binary: binary,
		Args:   args,
		Capabilities: acp.Capabilities{
			Transport:                acp.TransportACPStdio,
			SupportsStreaming:        true,
			SupportsSessionResume:    true,
			SupportsToolApproval:     true,
			SupportsStructuredOutput: false,
			SupportsAutoApprove:      true,
		},
	})
}
