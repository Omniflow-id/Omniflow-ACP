package adapters

import (
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

// DefaultRegistry returns a Registry populated with all built-in Omniflow-ACP
// adapters: mock, agy, claude, codex, dsh, omp, opencode, and pi.
func DefaultRegistry() *acp.Registry {
	reg := acp.NewRegistry()
	reg.MustRegister(NewMockAdapter(10 * time.Millisecond))
	reg.MustRegister(NewAgyAdapter())
	reg.MustRegister(NewClaudeAdapter())
	reg.MustRegister(NewCodexAdapter())
	reg.MustRegister(NewDshAdapter())
	reg.MustRegister(NewOmpAdapter())
	reg.MustRegister(NewOpenCodeAdapter())
	reg.MustRegister(NewPiAdapter())
	return reg
}
