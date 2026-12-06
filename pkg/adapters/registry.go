package adapters

import (
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

// DefaultRegistry returns a Registry populated with all built-in Omniflow-ACP
// adapters: mock, CLI wrappers (agy, claude, codex, dsh, omp, opencode, pi),
// and native Open-Standard ACP stdio adapters (agy-acp, opencode-acp).
func DefaultRegistry() *acp.Registry {
	reg := acp.NewRegistry()
	reg.MustRegister(NewMockAdapter(10 * time.Millisecond))
	reg.MustRegister(NewAgyAdapter())
	reg.MustRegister(NewAgyACPAdapter())
	reg.MustRegister(NewClaudeAdapter())
	reg.MustRegister(NewCodexAdapter())
	reg.MustRegister(NewDshAdapter())
	reg.MustRegister(NewOmpAdapter())
	reg.MustRegister(NewOpenCodeAdapter())
	reg.MustRegister(NewOpenCodeACPAdapter())
	reg.MustRegister(NewPiAdapter())
	return reg
}
