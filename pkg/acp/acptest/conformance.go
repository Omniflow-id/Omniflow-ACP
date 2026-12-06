package acptest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

// RunAdapterConformance verifies that an adapter satisfies the core ACP invariants
// (ACP-CORE-001, ACP-CORE-002, ACP-CORE-003, ACP-PROC-002).
func RunAdapterConformance(t *testing.T, newAdapter func(t *testing.T) acp.Adapter) {
	t.Helper()

	t.Run("stream_and_event_envelope", func(t *testing.T) {
		a := newAdapter(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		sess, err := a.InitSession(ctx, acp.SessionOptions{})
		if err != nil {
			t.Fatalf("InitSession failed: %v", err)
		}
		if sess == nil || sess.ID == "" {
			t.Fatalf("InitSession returned empty session")
		}
		defer func() {
			_ = a.CloseSession(ctx, sess.ID)
		}()

		ch, err := a.SendPrompt(ctx, sess, acp.Request{Prompt: "hello"})
		if err != nil {
			t.Fatalf("SendPrompt failed: %v", err)
		}

		var terminalCount int
		var eventCount int
		for ev := range ch {
			eventCount++
			if !ev.Type.Valid() {
				t.Errorf("invalid event type: %q", ev.Type)
			}
			if ev.SessionID != sess.ID {
				t.Errorf("event session_id = %q, want %q", ev.SessionID, sess.ID)
			}
			if ev.Timestamp.IsZero() {
				t.Errorf("event %q has zero timestamp", ev.Type)
			}
			if ev.Type.Terminal() {
				terminalCount++
			}
		}

		if eventCount == 0 {
			t.Fatalf("expected at least one event, got 0")
		}
		if terminalCount != 1 {
			t.Errorf("terminal event count = %d, want 1", terminalCount)
		}
	})

	t.Run("unsupported_capabilities_rejected_before_exec", func(t *testing.T) {
		a := newAdapter(t)
		caps := a.Capabilities()
		ctx := context.Background()

		if !caps.SupportsSessionResume {
			_, err := a.InitSession(ctx, acp.SessionOptions{SessionID: "existing-session"})
			if !errors.Is(err, acp.ErrUnsupportedCapability) {
				t.Errorf("InitSession with resume = %v, want ErrUnsupportedCapability", err)
			}
		}

		sess, err := a.InitSession(ctx, acp.SessionOptions{})
		if err != nil {
			t.Fatalf("InitSession failed: %v", err)
		}
		defer func() {
			_ = a.CloseSession(ctx, sess.ID)
		}()

		if !caps.SupportsStructuredOutput {
			_, err := a.SendPrompt(ctx, sess, acp.Request{
				Prompt:     "hello",
				JSONSchema: `{"type":"object"}`,
			})
			if !errors.Is(err, acp.ErrUnsupportedCapability) {
				t.Errorf("SendPrompt with JSONSchema = %v, want ErrUnsupportedCapability", err)
			}
		}

		if !caps.SupportsAutoApprove {
			_, err := a.SendPrompt(ctx, sess, acp.Request{
				Prompt:         "hello",
				PermissionMode: acp.PermissionModeAuto,
			})
			if !errors.Is(err, acp.ErrUnsupportedCapability) {
				t.Errorf("SendPrompt with PermissionModeAuto = %v, want ErrUnsupportedCapability", err)
			}
		}
	})

	t.Run("close_session_is_idempotent", func(t *testing.T) {
		a := newAdapter(t)
		ctx := context.Background()

		sess, err := a.InitSession(ctx, acp.SessionOptions{})
		if err != nil {
			t.Fatalf("InitSession failed: %v", err)
		}
		if err := a.CloseSession(ctx, sess.ID); err != nil {
			t.Fatalf("first CloseSession failed: %v", err)
		}
		if err := a.CloseSession(ctx, sess.ID); err != nil {
			t.Fatalf("second CloseSession failed: %v", err)
		}
	})
}
