package adapters

import (
	"bytes"
	"encoding/json"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

// NewAgyAdapter creates an ACP adapter backed by the Antigravity CLI (`agy`).
func NewAgyAdapter(opts ...Option) *CLIAdapter {
	cfg := CLIAdapterConfig{
		Name:        "agy",
		Binary:      "agy",
		VersionArgs: []string{"--version"},
		Capabilities: acp.Capabilities{
			SupportsStreaming:        true,
			SupportsSessionResume:    true,
			SupportsToolApproval:     false,
			SupportsStructuredOutput: true,
			SupportsAutoApprove:      true,
			SupportsGuarded:          true,
			SupportsSettingsFile:     true,
			SupportsAddDirs:          true,
		},
		ParseLine: parseAgyStreamLine,
		BuildCommand: func(session *acp.Session, req acp.Request) (CommandSpec, error) {
			args := []string{"--output-format", "stream-json"}
			if session.SettingsFile != "" {
				args = append(args, "--settings", session.SettingsFile)
			}
			for _, dir := range session.AddDirs {
				args = append(args, "--add-dir", dir)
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
				args = append(args, "--mode", "plan")
			case acp.PermissionModeGuarded:
				args = append(args, "--mode", "accept-edits")
			}
			if req.JSONSchema != "" {
				args = append(args, "--json-schema", req.JSONSchema)
			}
			// agy's -p takes the prompt as its value; a bare -p swallows the
			// next flag. "=" keeps prompts that start with "-" intact.
			args = append(args, "--print="+req.Prompt)
			return CommandSpec{Args: args}, nil
		},
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return NewCLIAdapter(cfg)
}

// agyStreamLine is the subset of agy's stream-json schema (agy 1.5+) that the
// gateway uses: {"event":"step_update"|"result", ...}.
type agyStreamLine struct {
	Event      string `json:"event"`
	StepUpdate *struct {
		StepType  string `json:"step_type"`
		TextDelta string `json:"text_delta"`
	} `json:"step_update"`
	Result *struct {
		Status   string `json:"status"`
		Response string `json:"response"`
	} `json:"result"`
}

// parseAgyStreamLine maps agy's event schema onto ACP events. Lines without an
// "event" key come from older agy releases and use the generic parser.
func parseAgyStreamLine(sessionID string, line []byte) []acp.Event {
	var ev agyStreamLine
	trimmed := bytes.TrimSpace(line)
	if err := json.Unmarshal(trimmed, &ev); err != nil || ev.Event == "" {
		return ParseGenericStreamLine(sessionID, line)
	}
	raw := json.RawMessage(append([]byte(nil), trimmed...))
	switch ev.Event {
	case "step_update":
		if ev.StepUpdate == nil || ev.StepUpdate.StepType != "agent_response" || ev.StepUpdate.TextDelta == "" {
			return nil
		}
		return []acp.Event{{Type: acp.EventMessageDelta, SessionID: sessionID, Timestamp: time.Now().UTC(), Text: ev.StepUpdate.TextDelta, Raw: raw}}
	case "result":
		// The response repeats the streamed deltas; only a failed status matters.
		if ev.Result == nil || ev.Result.Status == "" || ev.Result.Status == "SUCCESS" {
			return nil
		}
		msg := "agy reported status " + ev.Result.Status
		if ev.Result.Response != "" {
			msg += ": " + ev.Result.Response
		}
		return []acp.Event{{Type: acp.EventError, SessionID: sessionID, Timestamp: time.Now().UTC(), Error: acp.NewError(acp.CodeInternal, msg, nil), Raw: raw}}
	}
	return nil
}
