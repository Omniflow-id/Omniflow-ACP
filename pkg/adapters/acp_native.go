package adapters

import (
	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

func defaultACPCapabilities() acp.Capabilities {
	return acp.Capabilities{
		Transport:                acp.TransportACPStdio,
		SupportsStreaming:        true,
		SupportsSessionResume:    true,
		SupportsToolApproval:     true,
		SupportsStructuredOutput: false,
		SupportsAutoApprove:      true,
	}
}

func newConfiguredACPAdapter(cfg ACPStdioConfig, opts ...ACPStdioOption) *ACPStdioAdapter {
	if cfg.Capabilities.Transport == "" {
		cfg.Capabilities = defaultACPCapabilities()
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return NewACPStdioAdapter(cfg)
}

// NewAgyACPAdapter creates an Open-Standard ACP adapter backed by `agy acp --stdio`.
func NewAgyACPAdapter(opts ...ACPStdioOption) *ACPStdioAdapter {
	return newConfiguredACPAdapter(ACPStdioConfig{
		Name:   "agy-acp",
		Binary: "agy",
		Args:   []string{"acp", "--stdio"},
	}, opts...)
}

// NewOpenCodeACPAdapter creates an Open-Standard ACP adapter backed by `opencode acp`.
func NewOpenCodeACPAdapter(opts ...ACPStdioOption) *ACPStdioAdapter {
	return newConfiguredACPAdapter(ACPStdioConfig{
		Name:   "opencode-acp",
		Binary: "opencode",
		Args:   []string{"acp"},
	}, opts...)
}

// NewDshACPAdapter creates an Open-Standard ACP adapter backed by `dsh --profile acp`.
func NewDshACPAdapter(opts ...ACPStdioOption) *ACPStdioAdapter {
	return newConfiguredACPAdapter(ACPStdioConfig{
		Name:   "dsh-acp",
		Binary: "dsh",
		Args:   []string{"--profile", "acp"},
	}, opts...)
}

// NewCodexACPAdapter creates an Open-Standard ACP adapter backed by `codex-acp`
// (@agentclientprotocol/codex-acp).
func NewCodexACPAdapter(opts ...ACPStdioOption) *ACPStdioAdapter {
	return newConfiguredACPAdapter(ACPStdioConfig{
		Name:   "codex-acp",
		Binary: "codex-acp",
	}, opts...)
}

// NewCursorAdapter creates an Open-Standard ACP adapter backed by Cursor CLI
// (`cursor-agent acp` or `agent acp`, authenticating with `cursor_login`).
func NewCursorAdapter(opts ...ACPStdioOption) *ACPStdioAdapter {
	return newConfiguredACPAdapter(ACPStdioConfig{
		Name:       "cursor",
		Binary:     "cursor-agent",
		AltBins:    []string{"agent"},
		Args:       []string{"acp"},
		AuthMethod: "cursor_login",
	}, opts...)
}

// NewClineAdapter creates an Open-Standard ACP adapter backed by Cline CLI (`cline --acp`).
func NewClineAdapter(opts ...ACPStdioOption) *ACPStdioAdapter {
	return newConfiguredACPAdapter(ACPStdioConfig{
		Name:   "cline",
		Binary: "cline",
		Args:   []string{"--acp"},
	}, opts...)
}

// NewCommandCodeACPAdapter creates an Open-Standard ACP adapter backed by
// Command Code's native stdio server (`cmd acp`).
func NewCommandCodeACPAdapter(opts ...ACPStdioOption) *ACPStdioAdapter {
	return newConfiguredACPAdapter(ACPStdioConfig{
		Name:        "commandcode-acp",
		Binary:      "cmd",
		Args:        []string{"acp"},
		prepareChat: prepareCommandCodeChat,
	}, opts...)
}

// NewGooseAdapter creates an Open-Standard ACP adapter backed by Goose (`goose acp`).
func NewGooseAdapter(opts ...ACPStdioOption) *ACPStdioAdapter {
	return newConfiguredACPAdapter(ACPStdioConfig{
		Name:   "goose",
		Binary: "goose",
		Args:   []string{"acp"},
	}, opts...)
}

// NewGrokACPAdapter creates an Open-Standard ACP adapter backed by xAI Grok Build
// (`grok agent stdio`).
func NewGrokACPAdapter(opts ...ACPStdioOption) *ACPStdioAdapter {
	return newConfiguredACPAdapter(ACPStdioConfig{
		Name:   "grok-acp",
		Binary: "grok",
		Args:   []string{"agent", "stdio"},
	}, opts...)
}

// NewGeminiAdapter creates an Open-Standard ACP adapter backed by Gemini CLI (`gemini --acp`).
func NewGeminiAdapter(opts ...ACPStdioOption) *ACPStdioAdapter {
	return newConfiguredACPAdapter(ACPStdioConfig{
		Name:      "gemini",
		Binary:    "gemini",
		Args:      []string{"--acp"},
		ModelFlag: "-m",
	}, opts...)
}

// NewKimiAdapter creates an Open-Standard ACP adapter backed by Kimi CLI (`kimi acp`).
func NewKimiAdapter(opts ...ACPStdioOption) *ACPStdioAdapter {
	return newConfiguredACPAdapter(ACPStdioConfig{
		Name:   "kimi",
		Binary: "kimi",
		Args:   []string{"acp"},
	}, opts...)
}

// NewQwenAdapter creates an Open-Standard ACP adapter backed by Qwen Code (`qwen --acp`).
func NewQwenAdapter(opts ...ACPStdioOption) *ACPStdioAdapter {
	return newConfiguredACPAdapter(ACPStdioConfig{
		Name:      "qwen",
		Binary:    "qwen",
		Args:      []string{"--acp"},
		ModelFlag: "-m",
	}, opts...)
}

// NewGenericACPAdapter wraps any Open-Standard ACP JSON-RPC 2.0 stdio server.
func NewGenericACPAdapter(name, binary string, args ...string) *ACPStdioAdapter {
	return NewACPStdioAdapter(ACPStdioConfig{
		Name:         name,
		Binary:       binary,
		Args:         args,
		Capabilities: defaultACPCapabilities(),
	})
}
