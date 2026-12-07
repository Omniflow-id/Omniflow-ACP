package adapters

import (
	_ "embed"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

//go:embed commandcode_chat.ts
var commandCodeChatMod []byte

type acpChatProcess struct {
	args    []string
	env     map[string]string
	verify  func() error
	cleanup func()
}

func prepareCommandCodeChat(opts acp.SessionOptions) (*acpChatProcess, error) {
	key, err := commandCodeChatKey(opts.Env)
	if err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp(filepath.Dir(opts.WorkDir), "acp-commandcode-")
	if err != nil {
		return nil, err
	}
	cleanup := func() { _ = os.RemoveAll(dir) }
	system, messages := acp.SplitChatMessages(opts.ChatMessages)
	data, err := json.Marshal(struct {
		System   string            `json:"system"`
		Messages []acp.ChatMessage `json:"messages"`
	}{System: system, Messages: messages})
	if err != nil {
		cleanup()
		return nil, err
	}
	modPath := filepath.Join(dir, "omniflow-chat.ts")
	requestPath := filepath.Join(dir, "request.json")
	readyPath := filepath.Join(dir, "ready")
	if err := os.WriteFile(modPath, commandCodeChatMod, 0o600); err != nil {
		cleanup()
		return nil, err
	}
	if err := os.WriteFile(requestPath, data, 0o600); err != nil {
		cleanup()
		return nil, err
	}

	env := cloneMap(opts.Env)
	if env == nil {
		env = make(map[string]string)
	}
	env["HOME"] = dir
	env["USERPROFILE"] = dir
	env["COMMAND_CODE_API_KEY"] = key
	env["OMNIFLOW_CHAT_REQUEST_PATH"] = requestPath
	env["OMNIFLOW_CHAT_READY_PATH"] = readyPath

	return &acpChatProcess{
		args: []string{"--no-skills", "--no-plugins", "--mod", modPath},
		env:  env,
		verify: func() error {
			if _, err := os.Stat(readyPath); err != nil {
				return acp.NewError(acp.CodeUnsupportedCapability, "Command Code did not load the chat-only mod", err)
			}
			return nil
		},
		cleanup: cleanup,
	}, nil
}

func commandCodeChatKey(env map[string]string) (string, error) {
	if key := strings.TrimSpace(env["COMMAND_CODE_API_KEY"]); key != "" {
		return key, nil
	}
	if key := strings.TrimSpace(os.Getenv("COMMAND_CODE_API_KEY")); key != "" {
		return key, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	var auth struct {
		APIKey string `json:"apiKey"`
	}
	data, err := os.ReadFile(filepath.Join(home, ".commandcode", "auth.json"))
	if err == nil && json.Unmarshal(data, &auth) == nil && strings.TrimSpace(auth.APIKey) != "" {
		return strings.TrimSpace(auth.APIKey), nil
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", acp.NewError(acp.CodeAuthFailed, "cannot read Command Code login", acp.ErrAuthFailed)
	}
	return "", acp.NewError(acp.CodeAuthFailed, "Command Code login or COMMAND_CODE_API_KEY is required", acp.ErrAuthFailed)
}
