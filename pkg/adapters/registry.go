package adapters

import (
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

// DefaultRegistry returns a Registry populated with all built-in Omniflow-ACP
// adapters: mock, CLI wrappers, and Open-Standard ACP JSON-RPC 2.0 stdio adapters.
func DefaultRegistry() *acp.Registry {
	reg := acp.NewRegistry()

	// Built-in testing adapter
	reg.MustRegister(NewMockAdapter(10 * time.Millisecond))

	// CLI non-interactive wrappers
	reg.MustRegister(NewAgyAdapter())
	reg.MustRegister(NewClaudeAdapter())
	reg.MustRegister(NewCodexAdapter())
	reg.MustRegister(NewCommandCodeCLIAdapter())
	reg.MustRegister(NewDshAdapter())
	reg.MustRegister(NewGrokAdapter())
	reg.MustRegister(NewOmpAdapter())
	reg.MustRegister(NewOpenCodeAdapter())
	reg.MustRegister(NewPiAdapter())

	// Open-Standard ACP JSON-RPC 2.0 stdio adapters
	reg.MustRegister(NewAgyACPAdapter())
	reg.MustRegister(NewClineAdapter())
	reg.MustRegister(NewCodexACPAdapter())
	reg.MustRegister(NewCommandCodeACPAdapter())
	reg.MustRegister(NewCursorAdapter())
	reg.MustRegister(NewDshACPAdapter())
	reg.MustRegister(NewGeminiAdapter())
	reg.MustRegister(NewGooseAdapter())
	reg.MustRegister(NewGrokACPAdapter())
	reg.MustRegister(NewKimiAdapter())
	reg.MustRegister(NewOpenCodeACPAdapter())
	reg.MustRegister(NewQwenAdapter())

	// BYOK HTTP streaming adapters (OpenAI / Anthropic compatible)
	reg.MustRegister(NewAnthropicCompatAdapter())
	reg.MustRegister(NewOpenAICompatAdapter())

	return reg
}
