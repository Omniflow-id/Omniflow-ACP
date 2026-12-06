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

			if promptText == "need-permission" {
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
						"options": []map[string]string{
							{"optionId": "opt-once", "name": "Allow once", "kind": "allow_once"},
							{"optionId": "opt-always", "name": "Allow always", "kind": "allow_always"},
						},
					},
				})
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
