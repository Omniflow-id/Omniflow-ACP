package server_test

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/server"
)

func TestOpenAIChatWorkspaceModes(t *testing.T) {
	serverDir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	registry := acp.NewRegistry()
	workspaces := make(map[string]string)
	for _, name := range []string{"default-agent", "temporary-agent", "unsupported-agent"} {
		registry.MustRegister(&chatTestAdapter{
			name: name,
			init: func(opts acp.SessionOptions) (*acp.Session, error) {
				workspaces[name] = opts.WorkDir
				if name == "temporary-agent" {
					entries, err := os.ReadDir(opts.WorkDir)
					if err != nil || len(entries) != 0 {
						t.Fatalf("expected an empty workspace, got %v (%v)", entries, err)
					}
					if err := os.WriteFile(filepath.Join(opts.WorkDir, "agent-file"), nil, 0o600); err != nil {
						t.Fatal(err)
					}
				}
				return &acp.Session{ID: name}, nil
			},
			send: func(context.Context, *acp.Session, acp.Request) (<-chan acp.Event, error) {
				if name == "temporary-agent" {
					return chatEvents(acp.Event{Type: acp.EventError}), nil
				}
				return chatEvents(acp.Event{Type: acp.EventSessionCompleted}), nil
			},
			close: func(_ context.Context, id string) error {
				if _, err := os.Stat(workspaces[id]); err != nil {
					t.Errorf("workspace was removed before adapter closed: %v", err)
				}
				return nil
			},
		})
	}
	modes, err := server.WithOpenAIChatModes(registry, "temporary", []string{"default-agent=agent", "unsupported-agent=chat"})
	if err != nil {
		t.Fatal(err)
	}
	handler := server.New(registry, modes)
	body := func(name string) string {
		return `{"model":"` + name + `","messages":[{"role":"user","content":"hello"}]}`
	}

	w := postChat(handler, body("default-agent"))
	if w.Code != http.StatusOK || workspaces["default-agent"] != serverDir {
		t.Fatalf("agent override: %d, workspace=%q", w.Code, workspaces["default-agent"])
	}
	first := ""
	for range 2 {
		w = postChat(handler, body("temporary-agent"))
		workspace := workspaces["temporary-agent"]
		if w.Code != http.StatusBadGateway || workspace == "" || workspace == serverDir || workspace == first {
			t.Fatalf("temporary mode: %d, workspace=%q, preceding workspace=%q", w.Code, workspace, first)
		}
		if _, err := os.Stat(workspace); !os.IsNotExist(err) {
			t.Fatalf("temporary workspace survived adapter failure: %v", err)
		}
		first = workspace
	}
	w = postChat(handler, body("unsupported-agent"))
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "unsupported_chat_mode") || workspaces["unsupported-agent"] != "" {
		t.Fatalf("unsupported adapter started or returned the wrong response: %d %s", w.Code, w.Body)
	}
}
