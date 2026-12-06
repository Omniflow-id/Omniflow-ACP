package acp

import (
	"errors"
	"fmt"
)

// Standard sentinel errors mapped across all ACP adapters.
var (
	ErrAdapterUnavailable    = errors.New("acp: adapter unavailable")
	ErrTimeout               = errors.New("acp: timeout")
	ErrAuthFailed            = errors.New("acp: authentication failed")
	ErrUnsupportedCapability = errors.New("acp: unsupported capability")
	ErrSessionNotFound       = errors.New("acp: session not found")
	ErrSessionClosed         = errors.New("acp: session closed")
	ErrInvalidRequest        = errors.New("acp: invalid request")
)

// ErrorCode identifies a standard ACP error category for JSON serialization.
type ErrorCode string

const (
	CodeAdapterUnavailable    ErrorCode = "adapter_unavailable"
	CodeTimeout               ErrorCode = "timeout"
	CodeAuthFailed            ErrorCode = "auth_failed"
	CodeUnsupportedCapability ErrorCode = "unsupported_capability"
	CodeSessionNotFound       ErrorCode = "session_not_found"
	CodeSessionClosed         ErrorCode = "session_closed"
	CodeInvalidRequest        ErrorCode = "invalid_request"
	CodeInternal              ErrorCode = "internal"
)

// Error is a structured ACP error that wraps a standard sentinel error so
// callers can inspect it with errors.Is while still serializing cleanly to JSON.
type Error struct {
	Code    ErrorCode `json:"code"`
	Message string    `json:"message"`
	Cause   error     `json:"-"`
}

func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Message != "" {
		return fmt.Sprintf("%s: %s", e.Code, e.Message)
	}
	if e.Cause != nil {
		return fmt.Sprintf("%s: %v", e.Code, e.Cause)
	}
	return string(e.Code)
}

func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

func (e *Error) Is(target error) bool {
	if e == nil {
		return false
	}
	switch e.Code {
	case CodeAdapterUnavailable:
		if target == ErrAdapterUnavailable {
			return true
		}
	case CodeTimeout:
		if target == ErrTimeout {
			return true
		}
	case CodeAuthFailed:
		if target == ErrAuthFailed {
			return true
		}
	case CodeUnsupportedCapability:
		if target == ErrUnsupportedCapability {
			return true
		}
	case CodeSessionNotFound:
		if target == ErrSessionNotFound {
			return true
		}
	case CodeSessionClosed:
		if target == ErrSessionClosed {
			return true
		}
	case CodeInvalidRequest:
		if target == ErrInvalidRequest {
			return true
		}
	}
	return errors.Is(e.Cause, target)
}

// NewError creates a structured ACP error with the given code, message, and optional cause.
func NewError(code ErrorCode, message string, cause error) *Error {
	return &Error{
		Code:    code,
		Message: message,
		Cause:   cause,
	}
}

// ErrorFromErr converts an arbitrary error into a structured *Error.
func ErrorFromErr(err error) *Error {
	if err == nil {
		return nil
	}
	var acpErr *Error
	if errors.As(err, &acpErr) {
		return acpErr
	}
	switch {
	case errors.Is(err, ErrAdapterUnavailable):
		return NewError(CodeAdapterUnavailable, err.Error(), err)
	case errors.Is(err, ErrTimeout):
		return NewError(CodeTimeout, err.Error(), err)
	case errors.Is(err, ErrAuthFailed):
		return NewError(CodeAuthFailed, err.Error(), err)
	case errors.Is(err, ErrUnsupportedCapability):
		return NewError(CodeUnsupportedCapability, err.Error(), err)
	case errors.Is(err, ErrSessionNotFound):
		return NewError(CodeSessionNotFound, err.Error(), err)
	case errors.Is(err, ErrSessionClosed):
		return NewError(CodeSessionClosed, err.Error(), err)
	case errors.Is(err, ErrInvalidRequest):
		return NewError(CodeInvalidRequest, err.Error(), err)
	default:
		return NewError(CodeInternal, err.Error(), err)
	}
}
