package server

import (
	"context"
	"sync"
	"time"
)

// Probing every adapter spawns one process per CLI agent (about a second in
// total), so /v1/models reuses the result for a short while.
const modelAvailabilityTTL = 30 * time.Second

type modelAvailability struct {
	mu        sync.Mutex
	checkedAt time.Time
	available map[string]bool
}

// availableModels reports which registered adapters are ready to serve. The
// lock is held while probing so concurrent requests share one refresh.
func (s *Server) availableModels(ctx context.Context) map[string]bool {
	m := &s.models
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.available != nil && time.Since(m.checkedAt) < modelAvailabilityTTL {
		return m.available
	}
	// A client that disconnects must not leave a half-probed list cached.
	probeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	available := make(map[string]bool)
	for _, status := range s.registry.DoctorAll(probeCtx) {
		available[status.Adapter] = status.Available
	}
	m.available, m.checkedAt = available, time.Now()
	return available
}
