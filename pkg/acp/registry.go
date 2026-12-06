package acp

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
)

// Registry is a concurrency-safe store of named ACP adapters.
type Registry struct {
	mu       sync.RWMutex
	adapters map[string]Adapter
}

// NewRegistry returns an empty adapter registry.
func NewRegistry() *Registry {
	return &Registry{
		adapters: make(map[string]Adapter),
	}
}

// Register adds an adapter under its Name(). Names are normalized to lowercase.
func (r *Registry) Register(a Adapter) error {
	if a == nil {
		return NewError(CodeInvalidRequest, "adapter must not be nil", ErrInvalidRequest)
	}
	name := strings.ToLower(strings.TrimSpace(a.Name()))
	if name == "" {
		return NewError(CodeInvalidRequest, "adapter name must not be empty", ErrInvalidRequest)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.adapters[name]; exists {
		return NewError(CodeInvalidRequest, fmt.Sprintf("adapter %q already registered", name), ErrInvalidRequest)
	}
	r.adapters[name] = a
	return nil
}

// MustRegister registers an adapter and panics on error.
func (r *Registry) MustRegister(a Adapter) {
	if err := r.Register(a); err != nil {
		panic(err)
	}
}

// Get retrieves an adapter by name, returning ErrAdapterUnavailable if absent.
func (r *Registry) Get(name string) (Adapter, error) {
	key := strings.ToLower(strings.TrimSpace(name))
	r.mu.RLock()
	a, ok := r.adapters[key]
	r.mu.RUnlock()
	if !ok {
		return nil, NewError(
			CodeAdapterUnavailable,
			fmt.Sprintf("adapter %q is not registered", name),
			ErrAdapterUnavailable,
		)
	}
	return a, nil
}

// List returns all registered adapters sorted deterministically by name.
func (r *Registry) List() []AdapterInfo {
	r.mu.RLock()
	infos := make([]AdapterInfo, 0, len(r.adapters))
	for name, a := range r.adapters {
		infos = append(infos, AdapterInfo{
			Name:         name,
			Capabilities: a.Capabilities(),
		})
	}
	r.mu.RUnlock()

	sort.Slice(infos, func(i, j int) bool {
		return infos[i].Name < infos[j].Name
	})
	return infos
}

// DoctorAll runs Doctor on every registered adapter in deterministic name order.
func (r *Registry) DoctorAll(ctx context.Context) []HealthStatus {
	r.mu.RLock()
	names := make([]string, 0, len(r.adapters))
	for name := range r.adapters {
		names = append(names, name)
	}
	sort.Strings(names)
	ordered := make([]Adapter, 0, len(names))
	for _, name := range names {
		ordered = append(ordered, r.adapters[name])
	}
	r.mu.RUnlock()

	results := make([]HealthStatus, len(ordered))
	var wg sync.WaitGroup
	for i, a := range ordered {
		wg.Add(1)
		go func(idx int, ad Adapter) {
			defer wg.Done()
			results[idx] = ad.Doctor(ctx)
		}(i, a)
	}
	wg.Wait()
	return results
}
