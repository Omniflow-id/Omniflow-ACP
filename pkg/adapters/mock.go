package adapters

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

// MockAdapter is a deterministic in-memory adapter for testing streaming,
// cancellation, timeouts, tool approvals, and error handling without external CLIs.
type MockAdapter struct {
	chunkDelay time.Duration

	mu       sync.Mutex
	sessions map[string]*mockSession
	closed   closedSessionSet
}

type mockSession struct {
	session   *acp.Session
	cancel    context.CancelFunc
	inFlight  bool
	closed    bool
	ephemeral bool
}

// NewMockAdapter creates a mock adapter with an optional per-chunk delay.
func NewMockAdapter(chunkDelay time.Duration) *MockAdapter {
	if chunkDelay <= 0 {
		chunkDelay = 10 * time.Millisecond
	}
	return &MockAdapter{
		chunkDelay: chunkDelay,
		sessions:   make(map[string]*mockSession),
	}
}

func (m *MockAdapter) Name() string { return "mock" }

func (m *MockAdapter) Capabilities() acp.Capabilities {
	return acp.Capabilities{
		Transport:                acp.TransportMock,
		SupportsStreaming:        true,
		SupportsSessionResume:    true,
		SupportsToolApproval:     true,
		SupportsStructuredOutput: true,
		SupportsAutoApprove:      true,
	}
}

func (m *MockAdapter) Doctor(ctx context.Context) acp.HealthStatus {
	return acp.HealthStatus{
		Adapter:   m.Name(),
		Available: true,
		Version:   "mock-v1.0",
		Message:   "built-in mock adapter ready",
	}
}

// ListModels implements acp.ModelLister for the mock adapter.
func (m *MockAdapter) ListModels(ctx context.Context) ([]acp.ModelInfo, error) {
	return []acp.ModelInfo{
		{ID: "mock-fast", Name: "Mock Fast", Current: true},
		{ID: "mock-reasoning", Name: "Mock Reasoning"},
	}, nil
}

func (m *MockAdapter) InitSession(ctx context.Context, opts acp.SessionOptions) (*acp.Session, error) {
	id := strings.TrimSpace(opts.SessionID)
	resumed := id != ""
	if id == "" {
		id = acp.NewSessionID("mock")
	}
	sess := &acp.Session{
		ID:        id,
		Adapter:   m.Name(),
		Resumed:   resumed,
		WorkDir:   opts.WorkDir,
		Model:     opts.Model,
		CreatedAt: time.Now().UTC(),
		Metadata:  cloneMap(opts.Metadata),
	}
	m.mu.Lock()
	m.closed.remove(id)
	m.sessions[id] = &mockSession{session: sess, ephemeral: opts.Ephemeral}
	m.mu.Unlock()
	return sess, nil
}

func (m *MockAdapter) SendPrompt(ctx context.Context, session *acp.Session, req acp.Request) (<-chan acp.Event, error) {
	if err := acp.ValidateRequest(m.Capabilities(), session, req); err != nil {
		return nil, err
	}

	m.mu.Lock()
	if m.closed.has(session.ID) {
		m.mu.Unlock()
		return nil, acp.NewError(acp.CodeSessionClosed, "session is already closed", acp.ErrSessionClosed)
	}
	st, ok := m.sessions[session.ID]
	if ok && st.closed {
		m.mu.Unlock()
		return nil, acp.NewError(acp.CodeSessionClosed, "session is already closed", acp.ErrSessionClosed)
	}
	if ok && st.inFlight {
		m.mu.Unlock()
		return nil, acp.NewError(acp.CodeInvalidRequest, "session already has an active prompt in flight", acp.ErrInvalidRequest)
	}
	if !ok {
		st = &mockSession{session: session}
		m.sessions[session.ID] = st
	}
	runCtx, cancel := context.WithCancel(ctx)
	st.cancel = cancel
	st.inFlight = true
	m.mu.Unlock()

	ch := make(chan acp.Event, 16)
	go func() {
		defer close(ch)
		defer func() {
			m.mu.Lock()
			if cur, exists := m.sessions[session.ID]; exists && cur == st {
				cur.cancel = nil
				cur.inFlight = false
			}
			m.mu.Unlock()
		}()
		defer cancel()

		sendCanceled := func() {
			sendTerminalEvent(runCtx, ch, acp.Event{
				Type:      acp.EventError,
				SessionID: session.ID,
				Timestamp: time.Now().UTC(),
				Error:     acp.NewError(acp.CodeTimeout, "mock request canceled or timed out", acp.ErrTimeout),
			})
		}

		lower := strings.ToLower(strings.TrimSpace(req.Prompt))
		switch lower {
		case "auth-error":
			sendTerminalEvent(runCtx, ch, acp.Event{
				Type:      acp.EventError,
				SessionID: session.ID,
				Timestamp: time.Now().UTC(),
				Error:     acp.NewError(acp.CodeAuthFailed, "mock authentication failed", acp.ErrAuthFailed),
			})
			return
		case "error", "fail":
			sendTerminalEvent(runCtx, ch, acp.Event{
				Type:      acp.EventError,
				SessionID: session.ID,
				Timestamp: time.Now().UTC(),
				Error:     acp.NewError(acp.CodeInternal, "mock forced failure", nil),
			})
			return
		}

		delay := m.chunkDelay
		if lower == "slow" {
			delay = 500 * time.Millisecond
		}

		if lower == "tool" {
			args, _ := json.Marshal(map[string]string{"command": "echo hello"})
			if !sendEvent(runCtx, ch, acp.Event{
				Type:      acp.EventToolCall,
				SessionID: session.ID,
				Timestamp: time.Now().UTC(),
				ToolCall: &acp.ToolCallPayload{
					ID:        "call-1",
					Name:      "shell",
					Arguments: args,
				},
			}) {
				sendCanceled()
				return
			}
			if req.PermissionMode != acp.PermissionModeAuto {
				if !sendEvent(runCtx, ch, acp.Event{
					Type:      acp.EventToolApprovalRequired,
					SessionID: session.ID,
					Timestamp: time.Now().UTC(),
					ToolCall: &acp.ToolCallPayload{
						ID:        "call-1",
						Name:      "shell",
						Arguments: args,
						Reason:    "requires approval unless PermissionModeAuto (--yolo) is set",
					},
				}) {
					sendCanceled()
					return
				}
			}
		}

		var chunks []string
		if req.JSONSchema != "" {
			chunks = []string{fmt.Sprintf(`{"adapter":"mock","echo":%q}`, req.Prompt)}
		} else {
			chunks = []string{
				"[mock] ",
				"echo: ",
				req.Prompt,
			}
		}

		for _, chunk := range chunks {
			timer := time.NewTimer(delay)
			select {
			case <-runCtx.Done():
				timer.Stop()
				sendCanceled()
				return
			case <-timer.C:
				if !sendEvent(runCtx, ch, acp.Event{
					Type:      acp.EventMessageDelta,
					SessionID: session.ID,
					Timestamp: time.Now().UTC(),
					Text:      chunk,
				}) {
					sendCanceled()
					return
				}
			}
		}

		sendTerminalEvent(runCtx, ch, acp.Event{
			Type:      acp.EventSessionCompleted,
			SessionID: session.ID,
			Timestamp: time.Now().UTC(),
			Usage: &acp.Usage{
				InputTokens:  len(req.Prompt),
				OutputTokens: len(req.Prompt) + 12,
			},
		})
	}()

	return ch, nil
}

func (m *MockAdapter) Cancel(ctx context.Context, sessionID string) error {
	m.mu.Lock()
	st, ok := m.sessions[sessionID]
	closed := !ok && m.closed.has(sessionID)
	var cancel context.CancelFunc
	if ok {
		cancel = st.cancel
	}
	m.mu.Unlock()
	if !ok {
		if closed {
			return acp.NewError(acp.CodeSessionClosed, "session is already closed", acp.ErrSessionClosed)
		}
		return acp.NewError(acp.CodeSessionNotFound, fmt.Sprintf("session %q not found", sessionID), acp.ErrSessionNotFound)
	}
	if cancel != nil {
		cancel()
	}
	return nil
}

func (m *MockAdapter) CloseSession(ctx context.Context, sessionID string) error {
	m.mu.Lock()
	st, ok := m.sessions[sessionID]
	var cancel context.CancelFunc
	if ok {
		st.closed = true
		cancel = st.cancel
		st.cancel = nil
		delete(m.sessions, sessionID)
		if !st.ephemeral {
			m.closed.add(sessionID)
		}
	}
	m.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return nil
}
