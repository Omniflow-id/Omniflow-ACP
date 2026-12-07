package server

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

const (
	openAIModeAgent     = "agent"
	openAIModeTemporary = "temporary"
	openAIModeChat      = "chat"
)

type openAIChatModes struct {
	fallback  string
	overrides map[string]string
}

// WithOpenAIChatModes configures the gateway's Chat Completions routes.
func WithOpenAIChatModes(reg *acp.Registry, defaultMode string, overrides []string) (Option, error) {
	if !validOpenAIMode(defaultMode) {
		return nil, fmt.Errorf("invalid --openai-mode %q", defaultMode)
	}
	modes := openAIChatModes{fallback: defaultMode, overrides: make(map[string]string, len(overrides))}
	for _, override := range overrides {
		adapter, mode, ok := strings.Cut(override, "=")
		adapter = strings.ToLower(strings.TrimSpace(adapter))
		if !ok || !validOpenAIMode(mode) {
			return nil, fmt.Errorf("invalid --openai-adapter-mode %q: expected adapter=agent|temporary|chat", override)
		}
		if _, err := reg.Get(adapter); err != nil {
			return nil, fmt.Errorf("invalid --openai-adapter-mode %q: unknown adapter", override)
		}
		modes.overrides[adapter] = mode
	}
	return func(s *Server) { s.openAIModes = modes }, nil
}

func validOpenAIMode(mode string) bool {
	return mode == openAIModeAgent || mode == openAIModeTemporary || mode == openAIModeChat
}

func (m openAIChatModes) forAdapter(adapter string) string {
	if mode, ok := m.overrides[adapter]; ok {
		return mode
	}
	if m.fallback == "" {
		return openAIModeAgent
	}
	return m.fallback
}

func openAIWorkspace(mode string) (string, func(), error) {
	if mode == openAIModeAgent {
		dir, err := os.Getwd()
		return dir, func() {}, err
	}
	base, err := filepath.EvalSymlinks(os.TempDir())
	if err != nil {
		return "", nil, err
	}
	for dir := base; ; dir = filepath.Dir(dir) {
		if _, err := os.Lstat(filepath.Join(dir, ".git")); !os.IsNotExist(err) {
			return "", nil, fmt.Errorf("cannot use temporary directory %q inside a Git workspace", base)
		}
		if filepath.Dir(dir) == dir {
			break
		}
	}
	dir, err := os.MkdirTemp(base, "acp-chat-")
	if err != nil {
		return "", nil, err
	}
	return dir, func() { _ = os.RemoveAll(dir) }, nil
}
