package adapters

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

func TestBoundedBufferRetainsExactTail(t *testing.T) {
	b := boundedBuffer{max: 16}

	// Below cap.
	_, _ = b.Write([]byte("0123456789"))
	if got := b.String(); got != "0123456789" {
		t.Fatalf("got %q, want 0123456789", got)
	}

	// Cross cap boundary.
	_, _ = b.Write([]byte("abcdefghij"))
	if got := b.String(); got != "456789abcdefghij" {
		t.Fatalf("got %q, want 456789abcdefghij", got)
	}

	// Wrap around ring buffer.
	_, _ = b.Write([]byte("XYZ"))
	if got := b.String(); got != "789abcdefghijXYZ" {
		t.Fatalf("got %q, want 789abcdefghijXYZ", got)
	}

	// Single write larger than cap.
	_, _ = b.Write([]byte(strings.Repeat("Q", 100) + "TAIL0123456789!!"))
	if got := b.String(); got != "TAIL0123456789!!" {
		t.Fatalf("got %q, want TAIL0123456789!!", got)
	}
	if len(b.buf) > 16 {
		t.Fatalf("backing buffer exceeded cap: %d", len(b.buf))
	}
}

func TestClosedSessionSetBoundedAndReusable(t *testing.T) {
	c := closedSessionSet{max: 4}
	for i := 0; i < 6; i++ {
		c.add(fmt.Sprintf("s-%d", i))
	}
	if len(c.slots) != 4 {
		t.Fatalf("slots len = %d, want 4", len(c.slots))
	}
	if c.has("s-0") || c.has("s-1") {
		t.Fatalf("expected oldest tombstones s-0, s-1 to be evicted")
	}
	for i := 2; i < 6; i++ {
		if !c.has(fmt.Sprintf("s-%d", i)) {
			t.Fatalf("expected recent tombstone s-%d to remain", i)
		}
	}

	// Removing and re-adding must not be evicted by an old slot.
	c.remove("s-2")
	if c.has("s-2") {
		t.Fatalf("s-2 should have been removed")
	}
	c.add("s-6")
	c.add("s-2")
	c.add("s-7")
	c.add("s-8")
	if !c.has("s-2") {
		t.Fatalf("re-added s-2 was prematurely evicted")
	}
}

func TestSessionCloseFreesMapAndPreservesClosedSemantics(t *testing.T) {
	t.Run("mock_adapter", func(t *testing.T) {
		m := NewMockAdapter(time.Millisecond)
		var lastSess *acp.Session
		for i := 0; i < maxClosedSessionIDs+40; i++ {
			sess, err := m.InitSession(context.Background(), acp.SessionOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.CloseSession(context.Background(), sess.ID); err != nil {
				t.Fatal(err)
			}
			lastSess = sess
		}
		m.mu.Lock()
		activeLen := len(m.sessions)
		tombstoneLen := len(m.closed.slots)
		m.mu.Unlock()
		if activeLen != 0 {
			t.Fatalf("mock sessions map leaked: len=%d, want 0", activeLen)
		}
		if tombstoneLen != maxClosedSessionIDs {
			t.Fatalf("mock tombstones len=%d, want %d", tombstoneLen, maxClosedSessionIDs)
		}
		if _, err := m.SendPrompt(context.Background(), lastSess, acp.Request{Prompt: "hi"}); !errors.Is(err, acp.ErrSessionClosed) {
			t.Fatalf("SendPrompt on closed session err=%v, want ErrSessionClosed", err)
		}
		if err := m.Cancel(context.Background(), lastSess.ID); !errors.Is(err, acp.ErrSessionClosed) {
			t.Fatalf("Cancel on closed session err=%v, want ErrSessionClosed", err)
		}

		// Ephemeral session must not add tombstone.
		m2 := NewMockAdapter(time.Millisecond)
		eph, err := m2.InitSession(context.Background(), acp.SessionOptions{Ephemeral: true})
		if err != nil {
			t.Fatal(err)
		}
		_ = m2.CloseSession(context.Background(), eph.ID)
		m2.mu.Lock()
		if len(m2.sessions) != 0 || len(m2.closed.slots) != 0 {
			t.Fatalf("ephemeral close left state: sessions=%d closed=%d", len(m2.sessions), len(m2.closed.slots))
		}
		m2.mu.Unlock()
	})

	t.Run("cli_adapter", func(t *testing.T) {
		a := NewCLIAdapter(CLIAdapterConfig{Name: "test-cli", Binary: "true"})
		var lastSess *acp.Session
		for i := 0; i < maxClosedSessionIDs+10; i++ {
			sess, err := a.InitSession(context.Background(), acp.SessionOptions{})
			if err != nil {
				t.Fatal(err)
			}
			_ = a.CloseSession(context.Background(), sess.ID)
			lastSess = sess
		}
		a.mu.Lock()
		if len(a.sessions) != 0 || len(a.closed.slots) != maxClosedSessionIDs {
			t.Fatalf("cli state: sessions=%d closed=%d", len(a.sessions), len(a.closed.slots))
		}
		a.mu.Unlock()
		if _, err := a.SendPrompt(context.Background(), lastSess, acp.Request{Prompt: "hi"}); !errors.Is(err, acp.ErrSessionClosed) {
			t.Fatalf("SendPrompt on closed CLI session err=%v, want ErrSessionClosed", err)
		}
	})

	t.Run("http_compat_adapter", func(t *testing.T) {
		a := NewOpenAICompatAdapter(WithHTTPAPIKey("k"))
		var lastSess *acp.Session
		for i := 0; i < maxClosedSessionIDs+10; i++ {
			sess, err := a.InitSession(context.Background(), acp.SessionOptions{})
			if err != nil {
				t.Fatal(err)
			}
			_ = a.CloseSession(context.Background(), sess.ID)
			lastSess = sess
		}
		a.mu.Lock()
		if len(a.sessions) != 0 || len(a.closed.slots) != maxClosedSessionIDs {
			t.Fatalf("http state: sessions=%d closed=%d", len(a.sessions), len(a.closed.slots))
		}
		a.mu.Unlock()
		if _, err := a.SendPrompt(context.Background(), lastSess, acp.Request{Prompt: "hi"}); !errors.Is(err, acp.ErrSessionClosed) {
			t.Fatalf("SendPrompt on closed HTTP session err=%v, want ErrSessionClosed", err)
		}
	})

	t.Run("acp_stdio_list_models_is_ephemeral_and_close_frees_map", func(t *testing.T) {
		t.Setenv("GO_WANT_ACP_SERVER", "1")
		a := NewGenericACPAdapter("fake-acp", os.Args[0], "-test.run=TestHelperACPServer")

		models, err := a.ListModels(context.Background())
		if err != nil || len(models) == 0 {
			t.Fatalf("ListModels: %v (%+v)", err, models)
		}
		a.mu.Lock()
		if len(a.sessions) != 0 || len(a.closed.slots) != 0 {
			t.Fatalf("ListModels leaked session state: sessions=%d closed=%d", len(a.sessions), len(a.closed.slots))
		}
		a.mu.Unlock()

		sess, err := a.InitSession(context.Background(), acp.SessionOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if err := a.CloseSession(context.Background(), sess.ID); err != nil {
			t.Fatal(err)
		}
		a.mu.Lock()
		if len(a.sessions) != 0 || len(a.closed.slots) != 1 {
			t.Fatalf("ACPStdio close state: sessions=%d closed=%d", len(a.sessions), len(a.closed.slots))
		}
		a.mu.Unlock()
		if _, err := a.SendPrompt(context.Background(), sess, acp.Request{Prompt: "hi"}); !errors.Is(err, acp.ErrSessionClosed) {
			t.Fatalf("SendPrompt on closed ACPStdio session err=%v, want ErrSessionClosed", err)
		}
	})
}

func TestSendPromptRejectsEvictedSession(t *testing.T) {
	adapters := []acp.Adapter{
		NewMockAdapter(time.Millisecond),
		NewCLIAdapter(CLIAdapterConfig{Name: "test-cli", Binary: "missing-acp-test-binary"}),
		NewOpenAICompatAdapter(WithHTTPBaseURL("http://127.0.0.1:0"), WithHTTPAPIKey("test-key")),
	}
	for _, adapter := range adapters {
		t.Run(adapter.Name(), func(t *testing.T) {
			ctx := t.Context()
			retire := func() *acp.Session {
				t.Helper()
				session, err := adapter.InitSession(ctx, acp.SessionOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if err := adapter.CloseSession(ctx, session.ID); err != nil {
					t.Fatal(err)
				}
				return session
			}
			stale := retire()
			for i := 0; i < maxClosedSessionIDs; i++ {
				retire()
			}
			if _, err := adapter.SendPrompt(ctx, stale, acp.Request{Prompt: "hello"}); !errors.Is(err, acp.ErrSessionNotFound) {
				t.Fatalf("SendPrompt on evicted session = %v, want ErrSessionNotFound", err)
			}
		})
	}
}

func TestACPStdioResumeReapsPreviousProcess(t *testing.T) {
	t.Setenv("GO_WANT_ACP_SERVER", "1")
	adapter := NewGenericACPAdapter("fake-acp", os.Args[0], "-test.run=TestHelperACPServer")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	session, err := adapter.InitSession(ctx, acp.SessionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = adapter.CloseSession(context.Background(), session.ID) })
	oldProcess := adapter.sessions[session.ID].proc
	t.Cleanup(oldProcess.close)

	resumed, err := adapter.InitSession(ctx, acp.SessionOptions{SessionID: session.ID})
	if err != nil {
		t.Fatal(err)
	}
	if oldProcess.cmd.ProcessState == nil {
		t.Fatal("previous ACP process was not reaped on resume")
	}
	events, err := adapter.SendPrompt(ctx, resumed, acp.Request{Prompt: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	for event := range events {
		switch event.Type {
		case acp.EventError:
			t.Fatalf("resumed session failed: %v", event.Error)
		case acp.EventSessionCompleted:
			return
		}
	}
	t.Fatal("resumed session did not complete")
}

func TestTerminalEventDeliveredWhenContextAlreadyCanceled(t *testing.T) {
	// Verify conforming callers draining ch ALWAYS receive the single terminal
	// event even when the context is already canceled before delivery.
	m := NewMockAdapter(time.Millisecond)
	sess, err := m.InitSession(context.Background(), acp.SessionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = m.CloseSession(context.Background(), sess.ID) }()

	for i := 0; i < 20; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		ch, err := m.SendPrompt(ctx, sess, acp.Request{Prompt: "slow"})
		if err != nil {
			t.Fatalf("iter %d SendPrompt: %v", i, err)
		}
		var terminals int
		for ev := range ch {
			if ev.Type.Terminal() {
				terminals++
			}
		}
		if terminals != 1 {
			t.Fatalf("iter %d: terminal count = %d, want 1", i, terminals)
		}
	}
}

func TestSendTerminalEventBoundedOnAbandonedChannel(t *testing.T) {
	orig := terminalSendTimeout
	terminalSendTimeout = 50 * time.Millisecond
	defer func() { terminalSendTimeout = orig }()

	t.Run("canceled_ctx_times_out_bounded", func(t *testing.T) {
		ch := make(chan acp.Event, 1)
		ch <- acp.Event{Type: acp.EventMessageDelta}

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		start := time.Now()
		delivered := sendTerminalEvent(ctx, ch, acp.Event{Type: acp.EventSessionCompleted})
		elapsed := time.Since(start)

		if delivered {
			t.Fatal("expected sendTerminalEvent to return false when canceled channel stays full")
		}
		if elapsed < 40*time.Millisecond || elapsed > time.Second {
			t.Fatalf("unexpected bounded timeout duration: %v", elapsed)
		}
	})

	t.Run("uncanceled_slow_consumer_receives_completed_and_error", func(t *testing.T) {
		cases := []struct {
			name string
			ev   acp.Event
		}{
			{
				name: "session_completed",
				ev:   acp.Event{Type: acp.EventSessionCompleted, SessionID: "s-1"},
			},
			{
				name: "error",
				ev: acp.Event{
					Type:      acp.EventError,
					SessionID: "s-1",
					Error:     acp.NewError(acp.CodeInternal, "boom", nil),
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				ch := make(chan acp.Event, 1)
				ch <- acp.Event{Type: acp.EventMessageDelta, Text: "buffered"}

				deliveredCh := make(chan bool, 1)
				go func() {
					deliveredCh <- sendTerminalEvent(context.Background(), ch, tc.ev)
				}()

				// Pause strictly longer than terminalSendTimeout while ctx stays uncanceled.
				time.Sleep(150 * time.Millisecond)

				first := <-ch
				if first.Type != acp.EventMessageDelta {
					t.Fatalf("first event = %q, want message.delta", first.Type)
				}
				second := <-ch
				if second.Type != tc.ev.Type {
					t.Fatalf("second event = %q, want %q", second.Type, tc.ev.Type)
				}
				if delivered := <-deliveredCh; !delivered {
					t.Fatalf("expected sendTerminalEvent to deliver %q to slow active consumer", tc.ev.Type)
				}
			})
		}
	})
}
