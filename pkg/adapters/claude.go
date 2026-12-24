package adapters

import (
	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

// claudeProfileBinary launches Claude Code under a named account. It owns the
// name-to-account mapping, so this package never reads credentials.
const claudeProfileBinary = "claude-profile"

// NewClaudeAdapter creates an ACP adapter backed by the Claude Code CLI (`claude`).
func NewClaudeAdapter(opts ...Option) *CLIAdapter {
	cfg := CLIAdapterConfig{
		Name:        "claude",
		Binary:      "claude",
		VersionArgs: []string{"--version"},
		Capabilities: acp.Capabilities{
			SupportsStreaming:        true,
			SupportsSessionResume:    true,
			SupportsToolApproval:     false,
			SupportsStructuredOutput: true,
			SupportsAutoApprove:      true,
			SupportsGuarded:          true,
			SupportsProfiles:         true,
			SupportsSettingsFile:     true,
			SupportsAddDirs:          true,
		},
		BuildCommand: func(session *acp.Session, req acp.Request) (CommandSpec, error) {
			var spec CommandSpec
			var args []string
			if session.Profile != "" {
				spec.Binary = claudeProfileBinary
				args = append(args, session.Profile)
			}
			args = append(args, "-p")
			// --add-dir takes every value up to the next flag, so it cannot sit next to the prompt.
			for _, dir := range session.AddDirs {
				args = append(args, "--add-dir", dir)
			}
			args = append(args, "--verbose", "--output-format", "stream-json")
			if session.SettingsFile != "" {
				args = append(args, "--settings", session.SettingsFile)
			}
			if session.Resumed {
				args = append(args, "--resume", session.ID)
			}
			if model := resolveModel(session, req); model != "" {
				args = append(args, "--model", model)
			}
			switch req.PermissionMode {
			case acp.PermissionModeAuto:
				args = append(args, "--dangerously-skip-permissions")
			case acp.PermissionModePlan:
				args = append(args, "--permission-mode", "plan")
			case acp.PermissionModeGuarded:
				args = append(args, "--permission-mode", "auto")
			}
			if req.JSONSchema != "" {
				args = append(args, "--json-schema", req.JSONSchema)
			}
			spec.Args = append(args, req.Prompt)
			return spec, nil
		},
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return NewCLIAdapter(cfg)
}
