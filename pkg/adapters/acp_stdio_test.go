package adapters_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp/acptest"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/adapters"
)

// TestHelperACPServer acts as a fake Open-Standard ACP JSON-RPC 2.0 stdio server
// when spawned by tests with GO_WANT_ACP_SERVER=1.
func TestHelperACPServer(t *testing.T) {
	if os.Getenv("GO_WANT_ACP_SERVER") != "1" {
		return
	}
	scanner := bufio.NewScanner(os.Stdin)
	writeMsg := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = fmt.Fprintln(os.Stdout, string(b))
	}

	for scanner.Scan() {
		var msg struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if err := json.Unmarshal(scanner.Bytes(), &msg); err != nil {
			continue
		}

		switch msg.Method {
		case "initialize":
			if os.Getenv("ACP_HELPER_FAIL_INIT") == "1" {
				writeMsg(map[string]any{
					"jsonrpc": "2.0",
					"id":      json.RawMessage(msg.ID),
					"error": map[string]any{
						"code":    -32000,
						"message": "initialize refused",
					},
				})
				continue
			}
			if os.Getenv("ACP_HELPER_HANG_INIT") == "1" {
				time.Sleep(10 * time.Second)
				continue
			}
			writeMsg(map[string]any{
				"jsonrpc": "2.0",
				"id":      json.RawMessage(msg.ID),
				"result": map[string]any{
					"protocolVersion": 1,
					"agentInfo": map[string]any{
						"name":    "FakeACP",
						"version": "1.2.3",
					},
				},
			})

		case "authenticate":
			writeMsg(map[string]any{
				"jsonrpc": "2.0",
				"id":      json.RawMessage(msg.ID),
				"result":  map[string]any{},
			})

		case "session/new":
			writeMsg(map[string]any{
				"jsonrpc": "2.0",
				"id":      json.RawMessage(msg.ID),
				"result": map[string]any{
					"sessionId": "acp-sess-1",
					"models": map[string]any{
						"currentModelId": "fake-fast",
						"availableModels": []map[string]any{
							{"modelId": "fake-fast", "name": "Fake Fast"},
							{"modelId": "fake-pro", "name": "Fake Pro"},
						},
					},
				},
			})

		case "session/set_model":
			writeMsg(map[string]any{
				"jsonrpc": "2.0",
				"id":      json.RawMessage(msg.ID),
				"result":  map[string]any{},
			})

		case "session/load":
			writeMsg(map[string]any{
				"jsonrpc": "2.0",
				"id":      json.RawMessage(msg.ID),
				"result":  map[string]any{},
			})

		case "session/prompt":
			var p struct {
				SessionID string `json:"sessionId"`
				Prompt    []struct {
					Text string `json:"text"`
				} `json:"prompt"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			promptText := ""
			if len(p.Prompt) > 0 {
				promptText = p.Prompt[0].Text
			}

			if promptText == "slow" {
				time.Sleep(5 * time.Second)
				writeMsg(map[string]any{
					"jsonrpc": "2.0",
					"id":      json.RawMessage(msg.ID),
					"result":  map[string]any{"stopReason": "cancelled"},
				})
				continue
			}

			if promptText == "oversized-line" {
				// Exceed the 4 MiB bufio.Scanner limit on a single JSON line.
				big := strings.Repeat("x", 4*1024*1024+1024)
				_, _ = fmt.Fprintf(os.Stdout, "{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":{\"sessionId\":%q,\"update\":{\"sessionUpdate\":\"agent_message_chunk\",\"content\":{\"type\":\"text\",\"text\":%q}}}}\n", p.SessionID, big)
				os.Exit(0)
			}

			if promptText == "noisy-stderr-crash" {
				_, _ = os.Stderr.WriteString(strings.Repeat("E", 256*1024))
				_, _ = os.Stderr.WriteString("\nACP_STDERR_TAIL_MARKER\n")
				os.Exit(1)
			}

			if promptText == "flood" {
				for i := 0; i < 120; i++ {
					writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"method":  "session/update",
						"params": map[string]any{
							"sessionId": p.SessionID,
							"update": map[string]any{
								"sessionUpdate": "agent_message_chunk",
								"content":       map[string]string{"type": "text", "text": fmt.Sprintf("chunk-%d", i)},
							},
						},
					})
				}
				time.Sleep(5 * time.Second)
				continue
			}

			if promptText == "need-permission" ||
				promptText == "permission-stream-while-pending" ||
				promptText == "need-permission-reject-only" ||
				promptText == "need-permission-with-rejects" ||
				promptText == "need-permission-reject-always-only" {
				options := []map[string]string{
					{"optionId": "opt-once", "name": "Allow once", "kind": "allow_once"},
					{"optionId": "opt-always", "name": "Allow always", "kind": "allow_always"},
				}
				switch promptText {
				case "need-permission-reject-only":
					options = []map[string]string{
						{"optionId": "opt-reject", "name": "Reject once", "kind": "reject_once"},
					}
				case "need-permission-with-rejects":
					options = []map[string]string{
						{"optionId": "opt-once", "name": "Allow once", "kind": "allow_once"},
						{"optionId": "opt-reject-always", "name": "Reject always", "kind": "reject_always"},
						{"optionId": "opt-reject-once", "name": "Reject once", "kind": "reject_once"},
					}
				case "need-permission-reject-always-only":
					options = []map[string]string{
						{"optionId": "opt-once", "name": "Allow once", "kind": "allow_once"},
						{"optionId": "opt-reject-always", "name": "Reject always", "kind": "reject_always"},
					}
				}

				// Send bidirectional server->client permission request.
				writeMsg(map[string]any{
					"jsonrpc": "2.0",
					"id":      99,
					"method":  "session/request_permission",
					"params": map[string]any{
						"sessionId": p.SessionID,
						"toolCall": map[string]any{
							"toolCallId": "tc-1",
							"title":      "run_shell",
							"rawInput":   map[string]string{"cmd": "ls"},
						},
						"options": options,
					},
				})
				if promptText == "permission-stream-while-pending" {
					// Emit an update BEFORE reading the client's permission response.
					// If the client's readLoop were blocked inside ApprovalHandler,
					// this chunk could never be delivered until after approval finishes.
					writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"method":  "session/update",
						"params": map[string]any{
							"sessionId": p.SessionID,
							"update": map[string]any{
								"sessionUpdate": "agent_message_chunk",
								"content":       map[string]string{"type": "text", "text": "still-reading|"},
							},
						},
					})
				}
				// Wait for client's JSON-RPC response to id 99.
				if scanner.Scan() {
					var permResp struct {
						Result struct {
							Outcome struct {
								Outcome  string `json:"outcome"`
								OptionID string `json:"optionId"`
							} `json:"outcome"`
						} `json:"result"`
					}
					_ = json.Unmarshal(scanner.Bytes(), &permResp)
					decision := permResp.Result.Outcome.Outcome
					if permResp.Result.Outcome.OptionID != "" {
						decision += ":" + permResp.Result.Outcome.OptionID
					}
					writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"method":  "session/update",
						"params": map[string]any{
							"sessionId": p.SessionID,
							"update": map[string]any{
								"sessionUpdate": "agent_message_chunk",
								"content":       map[string]string{"type": "text", "text": "perm=" + decision},
							},
						},
					})
				}
			} else {
				writeMsg(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": p.SessionID,
						"update": map[string]any{
							"sessionUpdate": "tool_call",
							"toolCallId":    "tc-0",
							"title":         "read_file",
						},
					},
				})
				writeMsg(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": p.SessionID,
						"update": map[string]any{
							"sessionUpdate": "agent_message_chunk",
							"content":       map[string]string{"type": "text", "text": "hello " + promptText},
						},
					},
				})
			}

			writeMsg(map[string]any{
				"jsonrpc": "2.0",
				"id":      json.RawMessage(msg.ID),
				"result": map[string]any{
					"stopReason": "end_turn",
					"usage": map[string]any{
						"inputTokens":  12,
						"outputTokens": 34,
					},
				},
			})
		}
	}
	os.Exit(0)
}

func newHelperACPAdapter(t *testing.T) *adapters.ACPStdioAdapter {
	t.Helper()
	t.Setenv("GO_WANT_ACP_SERVER", "1")
	return adapters.NewGenericACPAdapter("fake-acp", os.Args[0], "-test.run=TestHelperACPServer")
}

func TestACPStdioAdapterConformanceAndDoctor(t *testing.T) {
	acptest.RunAdapterConformance(t, func(t *testing.T) acp.Adapter {
		return newHelperACPAdapter(t)
	})

	a := newHelperACPAdapter(t)
	st := a.Doctor(context.Background())
	if !st.Available {
		t.Fatalf("Doctor expected available, got %+v", st)
	}
	if !strings.Contains(st.Version, "FakeACP 1.2.3 (ACP v1)") {
		t.Fatalf("Doctor version = %q, want FakeACP 1.2.3 (ACP v1)", st.Version)
	}
}

func TestACPStdioBidirectionalPermissions(t *testing.T) {
	runPermCase := func(t *testing.T, mode acp.PermissionMode, handler acp.ApprovalHandler) (string, bool) {
		t.Helper()
		a := newHelperACPAdapter(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		sess, err := a.InitSession(ctx, acp.SessionOptions{})
		if err != nil {
			t.Fatalf("InitSession: %v", err)
		}
		defer func() { _ = a.CloseSession(context.Background(), sess.ID) }()

		ch, err := a.SendPrompt(ctx, sess, acp.Request{
			Prompt:          "need-permission",
			PermissionMode:  mode,
			ApprovalHandler: handler,
		})
		if err != nil {
			t.Fatalf("SendPrompt: %v", err)
		}
		var out strings.Builder
		var sawApprovalEvent bool
		for ev := range ch {
			if ev.Type == acp.EventToolApprovalRequired {
				sawApprovalEvent = true
			}
			if ev.Type == acp.EventMessageDelta {
				out.WriteString(ev.Text)
			}
		}
		return out.String(), sawApprovalEvent
	}

	t.Run("default_safe_cancels_permission", func(t *testing.T) {
		got, saw := runPermCase(t, acp.PermissionModeDefault, nil)
		if !saw {
			t.Fatalf("expected tool.approval_required event")
		}
		if got != "perm=cancelled" {
			t.Fatalf("got %q, want perm=cancelled", got)
		}
	})

	t.Run("yolo_selects_allow_once", func(t *testing.T) {
		got, saw := runPermCase(t, acp.PermissionModeAuto, nil)
		if !saw {
			t.Fatalf("expected tool.approval_required event")
		}
		if got != "perm=selected:opt-once" {
			t.Fatalf("got %q, want perm=selected:opt-once", got)
		}
	})

	t.Run("custom_approval_handler_allow_always", func(t *testing.T) {
		got, saw := runPermCase(t, acp.PermissionModeDefault, func(ctx context.Context, tool acp.ToolCallPayload) acp.ApprovalDecision {
			if tool.Name == "run_shell" {
				return acp.ApprovalAllowAlways
			}
			return acp.ApprovalDeny
		})
		if !saw {
			t.Fatalf("expected tool.approval_required event")
		}
		if got != "perm=selected:opt-always" {
			t.Fatalf("got %q, want perm=selected:opt-always", got)
		}
	})
}

func TestACPStdioCancellation(t *testing.T) {
	a := newHelperACPAdapter(t)
	sess, err := a.InitSession(context.Background(), acp.SessionOptions{})
	if err != nil {
		t.Fatalf("InitSession: %v", err)
	}
	defer func() { _ = a.CloseSession(context.Background(), sess.ID) }()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()

	start := time.Now()
	ch, err := a.SendPrompt(ctx, sess, acp.Request{Prompt: "slow"})
	if err != nil {
		t.Fatalf("SendPrompt: %v", err)
	}

	var gotErr *acp.Error
	for ev := range ch {
		if ev.Type == acp.EventError {
			gotErr = ev.Error
		}
	}
	if !errors.Is(gotErr, acp.ErrTimeout) {
		t.Fatalf("expected ErrTimeout, got %v", gotErr)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("ACP cancel took too long: %v", time.Since(start))
	}
}

func TestACPStdioAuthMethodAndAltBins(t *testing.T) {
	t.Setenv("GO_WANT_ACP_SERVER", "1")
	a := adapters.NewCursorAdapter(
		adapters.WithACPBinary("/nonexistent/cursor-agent"),
		adapters.WithACPArgs("-test.run=TestHelperACPServer"),
	)
	// Missing binary should report unavailable cleanly.
	if st := a.Doctor(context.Background()); st.Available {
		t.Fatalf("expected unavailable when binary missing")
	}

	// Override with working test binary and verify authenticate(cursor_login) succeeds.
	a2 := adapters.NewCursorAdapter(
		adapters.WithACPBinary(os.Args[0]),
		adapters.WithACPArgs("-test.run=TestHelperACPServer"),
	)
	sess, err := a2.InitSession(context.Background(), acp.SessionOptions{})
	if err != nil {
		t.Fatalf("InitSession with AuthMethod failed: %v", err)
	}
	_ = a2.CloseSession(context.Background(), sess.ID)
}

func TestACPStdioModelsAndUsage(t *testing.T) {
	a := newHelperACPAdapter(t)
	models, err := a.ListModels(context.Background())
	if err != nil {
		t.Fatalf("ListModels: %v", err)
	}
	if len(models) != 2 || models[0].ID != "fake-fast" || !models[0].Current {
		t.Fatalf("unexpected models: %+v", models)
	}

	sess, err := a.InitSession(context.Background(), acp.SessionOptions{Model: "fake-pro"})
	if err != nil {
		t.Fatalf("InitSession: %v", err)
	}
	defer func() { _ = a.CloseSession(context.Background(), sess.ID) }()

	ch, err := a.SendPrompt(context.Background(), sess, acp.Request{
		Prompt:       "world",
		SystemPrompt: "be brief",
		Model:        "fake-pro",
	})
	if err != nil {
		t.Fatalf("SendPrompt: %v", err)
	}
	var gotUsage *acp.Usage
	for ev := range ch {
		if ev.Type == acp.EventSessionCompleted {
			gotUsage = ev.Usage
		}
	}
	if gotUsage == nil || gotUsage.InputTokens != 12 || gotUsage.OutputTokens != 34 {
		t.Fatalf("unexpected usage: %+v", gotUsage)
	}
}

func TestACPStdioAsyncApprovalAndTurnContext(t *testing.T) {
	type ctxKey struct{}
	a := newHelperACPAdapter(t)
	sess, err := a.InitSession(context.Background(), acp.SessionOptions{})
	if err != nil {
		t.Fatalf("InitSession: %v", err)
	}
	defer func() { _ = a.CloseSession(context.Background(), sess.ID) }()

	sawStreamWhilePending := make(chan struct{})
	var gotTurnCtxVal any

	ctx, cancel := context.WithTimeout(context.WithValue(context.Background(), ctxKey{}, "turn-val"), 5*time.Second)
	defer cancel()

	ch, err := a.SendPrompt(ctx, sess, acp.Request{
		Prompt: "permission-stream-while-pending",
		ApprovalHandler: func(hCtx context.Context, tool acp.ToolCallPayload) acp.ApprovalDecision {
			gotTurnCtxVal = hCtx.Value(ctxKey{})
			// Wait until the consumer observes the update sent AFTER request_permission.
			// This proves readLoop is not blocked synchronously inside ApprovalHandler.
			select {
			case <-sawStreamWhilePending:
				return acp.ApprovalAllowOnce
			case <-hCtx.Done():
				return acp.ApprovalDeny
			}
		},
	})
	if err != nil {
		t.Fatalf("SendPrompt: %v", err)
	}

	var out strings.Builder
	var closedOnce bool
	for ev := range ch {
		if ev.Type == acp.EventMessageDelta {
			out.WriteString(ev.Text)
			if !closedOnce && strings.Contains(ev.Text, "still-reading|") {
				closedOnce = true
				close(sawStreamWhilePending)
			}
		}
	}
	if gotTurnCtxVal != "turn-val" {
		t.Fatalf("ApprovalHandler ctx value = %v, want turn-val (must pass turnCtx, not Background)", gotTurnCtxVal)
	}
	if out.String() != "still-reading|perm=selected:opt-once" {
		t.Fatalf("output = %q, want still-reading|perm=selected:opt-once", out.String())
	}
}

func TestACPStdioCloseSessionWhileApprovalPending(t *testing.T) {
	a := newHelperACPAdapter(t)
	sess, err := a.InitSession(context.Background(), acp.SessionOptions{})
	if err != nil {
		t.Fatalf("InitSession: %v", err)
	}

	entered := make(chan struct{})
	handlerDone := make(chan struct{})

	ch, err := a.SendPrompt(context.Background(), sess, acp.Request{
		Prompt: "need-permission",
		ApprovalHandler: func(hCtx context.Context, tool acp.ToolCallPayload) acp.ApprovalDecision {
			close(entered)
			<-hCtx.Done()
			close(handlerDone)
			return acp.ApprovalDeny
		},
	})
	if err != nil {
		t.Fatalf("SendPrompt: %v", err)
	}

	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for ApprovalHandler to start")
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- a.CloseSession(context.Background(), sess.ID)
	}()

	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("CloseSession failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("CloseSession deadlocked while ApprovalHandler was pending")
	}

	select {
	case <-handlerDone:
	case <-time.After(time.Second):
		t.Fatal("ApprovalHandler ctx was not canceled by CloseSession")
	}

	streamDone := make(chan struct{})
	go func() {
		defer close(streamDone)
		for range ch {
		}
	}()
	select {
	case <-streamDone:
	case <-time.After(2 * time.Second):
		t.Fatal("event stream did not close after CloseSession")
	}
}

func TestACPStdioApprovalHandlerCanCloseItsSession(t *testing.T) {
	adapter := newHelperACPAdapter(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	session, err := adapter.InitSession(ctx, acp.SessionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = adapter.CloseSession(context.Background(), session.ID) })

	closed := make(chan error, 1)
	events, err := adapter.SendPrompt(ctx, session, acp.Request{
		Prompt: "need-permission",
		ApprovalHandler: func(ctx context.Context, _ acp.ToolCallPayload) acp.ApprovalDecision {
			closed <- adapter.CloseSession(ctx, session.ID)
			return acp.ApprovalDeny
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("CloseSession from ApprovalHandler: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("CloseSession hung inside ApprovalHandler")
	}
	for range events {
	}
}

func TestACPStdioPermissionOptionSelection(t *testing.T) {
	runCase := func(t *testing.T, prompt string, mode acp.PermissionMode, handler acp.ApprovalHandler) string {
		t.Helper()
		a := newHelperACPAdapter(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		sess, err := a.InitSession(ctx, acp.SessionOptions{})
		if err != nil {
			t.Fatalf("InitSession: %v", err)
		}
		defer func() { _ = a.CloseSession(context.Background(), sess.ID) }()

		ch, err := a.SendPrompt(ctx, sess, acp.Request{
			Prompt:          prompt,
			PermissionMode:  mode,
			ApprovalHandler: handler,
		})
		if err != nil {
			t.Fatalf("SendPrompt: %v", err)
		}
		var out strings.Builder
		for ev := range ch {
			if ev.Type == acp.EventMessageDelta {
				out.WriteString(ev.Text)
			}
		}
		return out.String()
	}

	t.Run("allow_once_never_selects_reject_option", func(t *testing.T) {
		got := runCase(t, "need-permission-reject-only", acp.PermissionModeAuto, nil)
		if got != "perm=cancelled" {
			t.Fatalf("got %q, want perm=cancelled", got)
		}
	})

	t.Run("allow_always_never_selects_reject_option", func(t *testing.T) {
		got := runCase(t, "need-permission-reject-only", acp.PermissionModeDefault, func(context.Context, acp.ToolCallPayload) acp.ApprovalDecision {
			return acp.ApprovalAllowAlways
		})
		if got != "perm=cancelled" {
			t.Fatalf("got %q, want perm=cancelled", got)
		}
	})

	t.Run("deny_prefers_reject_once_over_reject_always", func(t *testing.T) {
		got := runCase(t, "need-permission-with-rejects", acp.PermissionModeDefault, nil)
		if got != "perm=selected:opt-reject-once" {
			t.Fatalf("got %q, want perm=selected:opt-reject-once", got)
		}
	})

	t.Run("deny_falls_back_to_reject_always", func(t *testing.T) {
		got := runCase(t, "need-permission-reject-always-only", acp.PermissionModeDefault, nil)
		if got != "perm=selected:opt-reject-always" {
			t.Fatalf("got %q, want perm=selected:opt-reject-always", got)
		}
	})
}

func TestACPStdioConcurrentSendPromptGuard(t *testing.T) {
	a := newHelperACPAdapter(t)
	sess, err := a.InitSession(context.Background(), acp.SessionOptions{})
	if err != nil {
		t.Fatalf("InitSession: %v", err)
	}
	defer func() { _ = a.CloseSession(context.Background(), sess.ID) }()

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()

	ch1, err := a.SendPrompt(ctx1, sess, acp.Request{Prompt: "slow"})
	if err != nil {
		t.Fatalf("first SendPrompt: %v", err)
	}

	_, err = a.SendPrompt(context.Background(), sess, acp.Request{Prompt: "second"})
	if !errors.Is(err, acp.ErrInvalidRequest) {
		t.Fatalf("concurrent SendPrompt err = %v, want ErrInvalidRequest", err)
	}
	var acpErr *acp.Error
	if !errors.As(err, &acpErr) || acpErr.Code != acp.CodeInvalidRequest {
		t.Fatalf("concurrent SendPrompt code = %v, want %s", err, acp.CodeInvalidRequest)
	}

	cancel1()
	for range ch1 {
	}

	// After the first turn completes, another SendPrompt on a fresh or same session works
	// (re-open fresh session because slow server ignores cancel for 5s; verify inFlight cleared
	// by using a fast turn).
	sess2, err := a.InitSession(context.Background(), acp.SessionOptions{})
	if err != nil {
		t.Fatalf("InitSession 2: %v", err)
	}
	defer func() { _ = a.CloseSession(context.Background(), sess2.ID) }()

	chA, err := a.SendPrompt(context.Background(), sess2, acp.Request{Prompt: "turn-1"})
	if err != nil {
		t.Fatalf("turn 1: %v", err)
	}
	for range chA {
	}
	chB, err := a.SendPrompt(context.Background(), sess2, acp.Request{Prompt: "turn-2"})
	if err != nil {
		t.Fatalf("turn 2 after turn 1 completed failed: %v", err)
	}
	for range chB {
	}
}

func TestACPStdioScannerErrAndBoundedStderr(t *testing.T) {
	t.Run("oversized_line_surfaces_scanner_err", func(t *testing.T) {
		a := newHelperACPAdapter(t)
		sess, err := a.InitSession(context.Background(), acp.SessionOptions{})
		if err != nil {
			t.Fatalf("InitSession: %v", err)
		}
		defer func() { _ = a.CloseSession(context.Background(), sess.ID) }()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		ch, err := a.SendPrompt(ctx, sess, acp.Request{Prompt: "oversized-line"})
		if err != nil {
			t.Fatalf("SendPrompt: %v", err)
		}
		var gotErr *acp.Error
		for ev := range ch {
			if ev.Type == acp.EventError {
				gotErr = ev.Error
			}
		}
		if gotErr == nil {
			t.Fatal("expected EventError on oversized JSON line, got nil")
		}
		if !errors.Is(gotErr, bufio.ErrTooLong) {
			t.Fatalf("error = %v, want bufio.ErrTooLong", gotErr)
		}
	})

	t.Run("stderr_is_bounded_tail", func(t *testing.T) {
		a := newHelperACPAdapter(t)
		sess, err := a.InitSession(context.Background(), acp.SessionOptions{})
		if err != nil {
			t.Fatalf("InitSession: %v", err)
		}
		defer func() { _ = a.CloseSession(context.Background(), sess.ID) }()

		ch, err := a.SendPrompt(context.Background(), sess, acp.Request{Prompt: "noisy-stderr-crash"})
		if err != nil {
			t.Fatalf("SendPrompt: %v", err)
		}
		var gotErr *acp.Error
		for ev := range ch {
			if ev.Type == acp.EventError {
				gotErr = ev.Error
			}
		}
		if gotErr == nil {
			t.Fatal("expected EventError on stderr crash")
		}
		if !strings.Contains(gotErr.Message, "ACP_STDERR_TAIL_MARKER") {
			t.Fatalf("expected stderr tail marker in error, got len=%d", len(gotErr.Message))
		}
		if len(gotErr.Message) > 70*1024 {
			t.Fatalf("stderr error message was not bounded: len=%d", len(gotErr.Message))
		}
	})
}

func TestACPStdioDoctorInitializeFailure(t *testing.T) {
	t.Run("initialize_error_reports_unavailable", func(t *testing.T) {
		t.Setenv("ACP_HELPER_FAIL_INIT", "1")
		a := newHelperACPAdapter(t)
		st := a.Doctor(context.Background())
		if st.Available {
			t.Fatalf("Doctor expected Available=false on initialize failure, got %+v", st)
		}
		if st.Error == nil || !errors.Is(st.Error, acp.ErrAdapterUnavailable) {
			t.Fatalf("Doctor expected structured ErrAdapterUnavailable, got %+v", st.Error)
		}
	})

	t.Run("initialize_timeout_reports_unavailable", func(t *testing.T) {
		t.Setenv("ACP_HELPER_HANG_INIT", "1")
		a := newHelperACPAdapter(t)
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		st := a.Doctor(ctx)
		if st.Available {
			t.Fatalf("Doctor expected Available=false on initialize timeout, got %+v", st)
		}
		if st.Error == nil || !errors.Is(st.Error, acp.ErrTimeout) {
			t.Fatalf("Doctor expected structured ErrTimeout, got %+v", st.Error)
		}
	})
}

func TestACPStdioAbandonedConsumerAndTerminalDelivery(t *testing.T) {
	t.Run("abandoned_consumer_closes_cleanly", func(t *testing.T) {
		a := newHelperACPAdapter(t)
		sess, err := a.InitSession(context.Background(), acp.SessionOptions{})
		if err != nil {
			t.Fatalf("InitSession: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		// Intentionally do NOT drain ch while server floods 120 events (> 32 buffer).
		_, err = a.SendPrompt(ctx, sess, acp.Request{Prompt: "flood"})
		if err != nil {
			t.Fatalf("SendPrompt: %v", err)
		}
		time.Sleep(80 * time.Millisecond)
		cancel()

		closeDone := make(chan error, 1)
		go func() {
			closeDone <- a.CloseSession(context.Background(), sess.ID)
		}()
		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatalf("CloseSession: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("CloseSession hung after abandoned consumer on ACPStdioAdapter")
		}
	})

	t.Run("canceled_turn_still_delivers_terminal_event", func(t *testing.T) {
		a := newHelperACPAdapter(t)
		sess, err := a.InitSession(context.Background(), acp.SessionOptions{})
		if err != nil {
			t.Fatalf("InitSession: %v", err)
		}
		defer func() { _ = a.CloseSession(context.Background(), sess.ID) }()

		for i := 0; i < 5; i++ {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			ch, err := a.SendPrompt(ctx, sess, acp.Request{Prompt: "hello"})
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
	})
}
