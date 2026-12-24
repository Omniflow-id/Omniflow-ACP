package acp

import (
	"context"
	"encoding/json"
	"strings"
	"time"
)

// EventType enumerates all valid ACP stream event types.
type EventType string

const (
	EventMessageDelta         EventType = "message.delta"
	EventToolCall             EventType = "tool.call"
	EventToolApprovalRequired EventType = "tool.approval_required"
	EventSessionCompleted     EventType = "session.completed"
	EventError                EventType = "error"
)

// Valid reports whether t is a recognized ACP event type.
func (t EventType) Valid() bool {
	switch t {
	case EventMessageDelta, EventToolCall, EventToolApprovalRequired, EventSessionCompleted, EventError:
		return true
	default:
		return false
	}
}

// Terminal reports whether t ends an event stream.
func (t EventType) Terminal() bool {
	return t == EventSessionCompleted || t == EventError
}

// PermissionMode controls how an adapter configures tool approval behavior.
type PermissionMode string

const (
	PermissionModeDefault PermissionMode = ""
	PermissionModePlan    PermissionMode = "plan"
	PermissionModeAuto    PermissionMode = "auto"
	// PermissionModeGuarded runs unattended with the agent's own permission
	// checks still active, unlike PermissionModeAuto, which bypasses them.
	PermissionModeGuarded PermissionMode = "guarded"
)

// Transport identifies how an adapter communicates with its backend agent.
type Transport string

const (
	TransportCLI      Transport = "cli"
	TransportACPStdio Transport = "acp-stdio"
	TransportHTTP     Transport = "http"
	TransportMock     Transport = "mock"
)

// ApprovalDecision is returned by an ApprovalHandler when an agent requests
// permission to execute a tool over a bidirectional transport (e.g. acp-stdio).
type ApprovalDecision string

const (
	ApprovalDeny        ApprovalDecision = "deny"
	ApprovalAllowOnce   ApprovalDecision = "allow_once"
	ApprovalAllowAlways ApprovalDecision = "allow_always"
)

// ApprovalHandler decides whether to approve a tool call requested by an agent.
type ApprovalHandler func(ctx context.Context, tool ToolCallPayload) ApprovalDecision

// Capabilities declares which optional features an adapter supports.
type Capabilities struct {
	Transport                Transport `json:"transport,omitempty"`
	SupportsStreaming        bool      `json:"supports_streaming"`
	SupportsSessionResume    bool      `json:"supports_session_resume"`
	SupportsToolApproval     bool      `json:"supports_tool_approval"`
	SupportsStructuredOutput bool      `json:"supports_structured_output"`
	SupportsAutoApprove      bool      `json:"supports_auto_approve"`
	SupportsChatOnly         bool      `json:"supports_chat_only,omitempty"`
	SupportsGuarded          bool      `json:"supports_guarded,omitempty"`
	SupportsProfiles         bool      `json:"supports_profiles,omitempty"`
	SupportsSettingsFile     bool      `json:"supports_settings_file,omitempty"`
	SupportsAddDirs          bool      `json:"supports_add_dirs,omitempty"`
}

// MCPServer describes an MCP server attached to an ACP session (passed in
// `session/new` / `session/load` for Open-Standard ACP servers).
type MCPServer struct {
	Name    string            `json:"name"`
	Command string            `json:"command,omitempty"`
	Args    []string          `json:"args,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
	URL     string            `json:"url,omitempty"`
}

// ModelInfo describes a model advertised by an adapter.
type ModelInfo struct {
	ID          string `json:"id"`
	Name        string `json:"name,omitempty"`
	Description string `json:"description,omitempty"`
	Current     bool   `json:"current,omitempty"`
}

// ModelLister is an optional interface implemented by adapters that can
// enumerate available models dynamically (e.g. Open-Standard ACP servers).
type ModelLister interface {
	ListModels(ctx context.Context) ([]ModelInfo, error)
}

// SessionOptions configures a new or resumed ACP session.
type SessionOptions struct {
	// SessionID optionally resumes an existing backend session when non-empty.
	SessionID    string            `json:"session_id,omitempty"`
	WorkDir      string            `json:"work_dir,omitempty"`
	Model        string            `json:"model,omitempty"`
	Env          map[string]string `json:"env,omitempty"`
	Metadata     map[string]string `json:"metadata,omitempty"`
	MCPServers   []MCPServer       `json:"mcp_servers,omitempty"`
	Profile      string            `json:"profile,omitempty"`       // Named account of the agent.
	SettingsFile string            `json:"settings_file,omitempty"` // Agent settings for this session only.
	AddDirs      []string          `json:"add_dirs,omitempty"`      // Extra directories the agent may use.
	Ephemeral    bool              `json:"-"`                       // Discard adapter state on close.
	ChatMessages []ChatMessage     `json:"-"`
}

type ChatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

const DefaultChatSystemPrompt = "You are a helpful assistant."

func SplitChatMessages(messages []ChatMessage) (string, []ChatMessage) {
	var system []string
	history := make([]ChatMessage, 0, len(messages))
	for _, message := range messages {
		switch message.Role {
		case "system", "developer":
			system = append(system, message.Content)
		default:
			history = append(history, message)
		}
	}
	if len(system) == 0 {
		return DefaultChatSystemPrompt, history
	}
	return strings.Join(system, "\n\n"), history
}

// Session represents an initialized ACP session bound to an adapter.
type Session struct {
	ID        string            `json:"id"`
	Adapter   string            `json:"adapter"`
	Resumed   bool              `json:"resumed,omitempty"`
	WorkDir   string            `json:"work_dir,omitempty"`
	Model     string            `json:"model,omitempty"`
	CreatedAt time.Time         `json:"created_at"`
	Metadata  map[string]string `json:"metadata,omitempty"`

	Profile      string   `json:"profile,omitempty"`
	SettingsFile string   `json:"settings_file,omitempty"`
	AddDirs      []string `json:"add_dirs,omitempty"`
}

// Request represents a single prompt turn sent to an adapter session.
type Request struct {
	Prompt          string            `json:"prompt"`
	SystemPrompt    string            `json:"system_prompt,omitempty"`
	Images          []string          `json:"images,omitempty"`
	WorkDir         string            `json:"work_dir,omitempty"`
	Model           string            `json:"model,omitempty"`
	PermissionMode  PermissionMode    `json:"permission_mode,omitempty"`
	JSONSchema      string            `json:"json_schema,omitempty"`
	Env             map[string]string `json:"env,omitempty"`
	Metadata        map[string]string `json:"metadata,omitempty"`
	ApprovalHandler ApprovalHandler   `json:"-"`

	MaxTokens           int      `json:"max_tokens,omitempty"`
	MaxCompletionTokens int      `json:"max_completion_tokens,omitempty"`
	StopSequences       []string `json:"stop_sequences,omitempty"`
}

// ToolCallPayload describes a tool invocation or approval prompt emitted by an agent.
type ToolCallPayload struct {
	ID        string          `json:"id,omitempty"`
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
	Reason    string          `json:"reason,omitempty"`
}

// Usage captures optional token/cost metadata emitted on completion.
type Usage struct {
	InputTokens      int     `json:"input_tokens,omitempty"`
	OutputTokens     int     `json:"output_tokens,omitempty"`
	CacheReadTokens  int     `json:"cache_read_tokens,omitempty"`
	CacheWriteTokens int     `json:"cache_write_tokens,omitempty"`
	CostUSD          float64 `json:"cost_usd,omitempty"`
}

// Event is a single item on the unified ACP event stream.
type Event struct {
	Type      EventType        `json:"type"`
	SessionID string           `json:"session_id"`
	Timestamp time.Time        `json:"timestamp"`
	Text      string           `json:"text,omitempty"`
	ToolCall  *ToolCallPayload `json:"tool_call,omitempty"`
	Error     *Error           `json:"error,omitempty"`
	Usage     *Usage           `json:"usage,omitempty"`
	Raw       json.RawMessage  `json:"raw,omitempty"`
}

// HealthStatus reports local readiness of an adapter for `acp-cli doctor`.
type HealthStatus struct {
	Adapter    string `json:"adapter"`
	Available  bool   `json:"available"`
	BinaryPath string `json:"binary_path,omitempty"`
	Version    string `json:"version,omitempty"`
	Message    string `json:"message,omitempty"`
	Error      *Error `json:"error,omitempty"`
}

// AdapterInfo summarizes a registered adapter and its declared capabilities.
type AdapterInfo struct {
	Name         string       `json:"name"`
	Capabilities Capabilities `json:"capabilities"`
}
