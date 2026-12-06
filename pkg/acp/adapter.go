package acp

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
)

// Adapter is the single contract implemented by every AI tool backend.
type Adapter interface {
	Name() string
	Capabilities() Capabilities
	Doctor(ctx context.Context) HealthStatus
	InitSession(ctx context.Context, opts SessionOptions) (*Session, error)
	SendPrompt(ctx context.Context, session *Session, req Request) (<-chan Event, error)
	Cancel(ctx context.Context, sessionID string) error
	CloseSession(ctx context.Context, sessionID string) error
}

// ValidateSessionOptions checks session initialization options against declared capabilities.
func ValidateSessionOptions(caps Capabilities, opts SessionOptions) error {
	if strings.TrimSpace(opts.SessionID) != "" && !caps.SupportsSessionResume {
		return NewError(CodeUnsupportedCapability, "adapter does not support session resume", ErrUnsupportedCapability)
	}
	return nil
}

// ValidateRequest checks a prompt request against the session and adapter capabilities.
func ValidateRequest(caps Capabilities, session *Session, req Request) error {
	if session == nil || strings.TrimSpace(session.ID) == "" {
		return NewError(CodeInvalidRequest, "session is required", ErrInvalidRequest)
	}
	if strings.TrimSpace(req.Prompt) == "" {
		return NewError(CodeInvalidRequest, "prompt must not be empty", ErrInvalidRequest)
	}
	if strings.TrimSpace(req.JSONSchema) != "" && !caps.SupportsStructuredOutput {
		return NewError(CodeUnsupportedCapability, "adapter does not support structured output", ErrUnsupportedCapability)
	}
	if req.PermissionMode == PermissionModeAuto && !caps.SupportsAutoApprove {
		return NewError(CodeUnsupportedCapability, "adapter does not support auto-approve permission mode", ErrUnsupportedCapability)
	}
	return nil
}

// NewSessionID generates a random opaque session identifier.
func NewSessionID(prefix string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	if prefix == "" {
		prefix = "acp"
	}
	return fmt.Sprintf("%s-%s", prefix, hex.EncodeToString(b[:]))
}
