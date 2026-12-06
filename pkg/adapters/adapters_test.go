package adapters_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp/acptest"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/adapters"
)

func writeStubBinary(t *testing.T, script string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "stub-cli")
	if err := os.WriteFile(p, []byte("#!/bin/sh\n"+script+"\n"), 0o755); err != nil {
		t.Fatalf("write stub binary: %v", err)
	}
	return p
}

func TestMockAdapterConformanceAndTriggers(t *testing.T) {
	acptest.RunAdapterConformance(t, func(t *testing.T) acp.Adapter {
		return adapters.NewMockAdapter(1 * time.Millisecond)
	})

	t.Run("timeout", func(t *testing.T) {
		m := adapters.NewMockAdapter(5 * time.Millisecond)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		sess, err := m.InitSession(ctx, acp.SessionOptions{})
		if err != nil {
			t.Fatal(err)
		}
		ch, err := m.SendPrompt(ctx, sess, acp.Request{Prompt: "slow"})
		if err != nil {
			t.Fatal(err)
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
	})

	t.Run("auth_error", func(t *testing.T) {
		m := adapters.NewMockAdapter(1 * time.Millisecond)
		sess, _ := m.InitSession(context.Background(), acp.SessionOptions{})
		ch, err := m.SendPrompt(context.Background(), sess, acp.Request{Prompt: "auth-error"})
		if err != nil {
			t.Fatal(err)
		}
		var gotErr *acp.Error
		for ev := range ch {
			if ev.Type == acp.EventError {
				gotErr = ev.Error
			}
		}
		if !errors.Is(gotErr, acp.ErrAuthFailed) {
			t.Fatalf("expected ErrAuthFailed, got %v", gotErr)
		}
	})

	t.Run("tool_approval_skipped_with_yolo", func(t *testing.T) {
		m := adapters.NewMockAdapter(1 * time.Millisecond)
		sess, _ := m.InitSession(context.Background(), acp.SessionOptions{})

		// Default mode emits tool.approval_required
		ch, err := m.SendPrompt(context.Background(), sess, acp.Request{Prompt: "tool"})
		if err != nil {
			t.Fatal(err)
		}
		var sawApproval bool
		for ev := range ch {
			if ev.Type == acp.EventToolApprovalRequired {
				sawApproval = true
			}
		}
		if !sawApproval {
			t.Fatalf("expected tool.approval_required in default mode")
		}

		// Auto mode (--yolo) skips tool.approval_required
		ch2, err := m.SendPrompt(context.Background(), sess, acp.Request{
			Prompt:         "tool",
			PermissionMode: acp.PermissionModeAuto,
		})
		if err != nil {
			t.Fatal(err)
		}
		for ev := range ch2 {
			if ev.Type == acp.EventToolApprovalRequired {
				t.Fatalf("did not expect tool.approval_required in auto mode")
			}
		}
	})
}

func TestAllCLIAdaptersConformance(t *testing.T) {
	stub := writeStubBinary(t, `
if [ "$1" = "--version" ]; then
  echo "stub-cli 1.0.0"
  exit 0
fi
printf '{"type":"message","message":{"content":[{"type":"text","text":"hello from stub"}]}}\n'
printf '{"type":"result","result":""}\n'
`)

	factories := map[string]func() acp.Adapter{
		"agy":         func() acp.Adapter { return adapters.NewAgyAdapter(adapters.WithBinary(stub)) },
		"claude":      func() acp.Adapter { return adapters.NewClaudeAdapter(adapters.WithBinary(stub)) },
		"codex":       func() acp.Adapter { return adapters.NewCodexAdapter(adapters.WithBinary(stub)) },
		"commandcode": func() acp.Adapter { return adapters.NewCommandCodeCLIAdapter(adapters.WithBinary(stub)) },
		"dsh":         func() acp.Adapter { return adapters.NewDshAdapter(adapters.WithBinary(stub)) },
		"grok":        func() acp.Adapter { return adapters.NewGrokAdapter(adapters.WithBinary(stub)) },
		"omp":         func() acp.Adapter { return adapters.NewOmpAdapter(adapters.WithBinary(stub)) },
		"opencode":    func() acp.Adapter { return adapters.NewOpenCodeAdapter(adapters.WithBinary(stub)) },
		"pi":          func() acp.Adapter { return adapters.NewPiAdapter(adapters.WithBinary(stub)) },
	}

	for name, makeAdapter := range factories {
		t.Run(name, func(t *testing.T) {
			acptest.RunAdapterConformance(t, func(t *testing.T) acp.Adapter {
				return makeAdapter()
			})
		})
	}
}

func TestSubprocessCancellationAndProcessGroupKill(t *testing.T) {
	stub := writeStubBinary(t, `
sleep 30 &
sleep 30
`)
	a := adapters.NewClaudeAdapter(adapters.WithBinary(stub))
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()

	sess, err := a.InitSession(ctx, acp.SessionOptions{})
	if err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	ch, err := a.SendPrompt(ctx, sess, acp.Request{Prompt: "hang"})
	if err != nil {
		t.Fatal(err)
	}

	var gotErr *acp.Error
	for ev := range ch {
		if ev.Type == acp.EventError {
			gotErr = ev.Error
		}
	}
	elapsed := time.Since(start)
	if !errors.Is(gotErr, acp.ErrTimeout) {
		t.Fatalf("expected ErrTimeout, got %v", gotErr)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("cancellation took too long (%v); child process group may not have been killed", elapsed)
	}
}

func TestCLIErrorClassification(t *testing.T) {
	t.Run("missing_binary", func(t *testing.T) {
		a := adapters.NewClaudeAdapter(adapters.WithBinary("/nonexistent/omniflow-acp-binary"))
		st := a.Doctor(context.Background())
		if st.Available || !errors.Is(st.Error, acp.ErrAdapterUnavailable) {
			t.Fatalf("Doctor unexpected status: %+v", st)
		}
		sess, err := a.InitSession(context.Background(), acp.SessionOptions{})
		if err != nil {
			t.Fatal(err)
		}
		_, err = a.SendPrompt(context.Background(), sess, acp.Request{Prompt: "hi"})
		if !errors.Is(err, acp.ErrAdapterUnavailable) {
			t.Fatalf("SendPrompt err = %v, want ErrAdapterUnavailable", err)
		}
	})

	t.Run("auth_failed_stderr", func(t *testing.T) {
		stub := writeStubBinary(t, `
echo "Error: 401 Unauthorized - invalid API key" >&2
exit 1
`)
		a := adapters.NewCodexAdapter(adapters.WithBinary(stub))
		sess, _ := a.InitSession(context.Background(), acp.SessionOptions{})
		ch, err := a.SendPrompt(context.Background(), sess, acp.Request{Prompt: "hi"})
		if err != nil {
			t.Fatal(err)
		}
		var gotErr *acp.Error
		for ev := range ch {
			if ev.Type == acp.EventError {
				gotErr = ev.Error
			}
		}
		if !errors.Is(gotErr, acp.ErrAuthFailed) {
			t.Fatalf("got %v, want ErrAuthFailed", gotErr)
		}
	})
}

func TestYoloFlagPropagation(t *testing.T) {
	stub := writeStubBinary(t, `echo "ARGS:$*"`)

	cases := []struct {
		name     string
		adapter  acp.Adapter
		wantFlag string
	}{
		{"claude", adapters.NewClaudeAdapter(adapters.WithBinary(stub)), "--dangerously-skip-permissions"},
		{"codex", adapters.NewCodexAdapter(adapters.WithBinary(stub)), "--dangerously-bypass-approvals-and-sandbox"},
		{"commandcode", adapters.NewCommandCodeCLIAdapter(adapters.WithBinary(stub)), "--yolo"},
		{"opencode", adapters.NewOpenCodeAdapter(adapters.WithBinary(stub)), "--auto"},
		{"agy", adapters.NewAgyAdapter(adapters.WithBinary(stub)), "--dangerously-skip-permissions"},
		{"omp", adapters.NewOmpAdapter(adapters.WithBinary(stub)), "--plan-yolo"},
		{"dsh", adapters.NewDshAdapter(adapters.WithBinary(stub)), "--approval-policy never"},
		{"grok", adapters.NewGrokAdapter(adapters.WithBinary(stub)), "--always-approve"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sess, err := tc.adapter.InitSession(context.Background(), acp.SessionOptions{})
			if err != nil {
				t.Fatal(err)
			}
			ch, err := tc.adapter.SendPrompt(context.Background(), sess, acp.Request{
				Prompt:         "hello",
				PermissionMode: acp.PermissionModeAuto,
			})
			if err != nil {
				t.Fatal(err)
			}
			var output strings.Builder
			for ev := range ch {
				if ev.Type == acp.EventMessageDelta {
					output.WriteString(ev.Text)
				}
			}
			if !strings.Contains(output.String(), tc.wantFlag) {
				t.Errorf("%s args %q missing expected yolo flag %q", tc.name, output.String(), tc.wantFlag)
			}
		})
	}
}

func TestDefaultRegistryContainsAllAdapters(t *testing.T) {
	reg := adapters.DefaultRegistry()
	list := reg.List()
	want := []string{
		"agy", "agy-acp", "anthropic-compat", "claude", "cline", "codex", "codex-acp",
		"commandcode", "commandcode-acp", "cursor", "dsh", "dsh-acp", "gemini", "goose",
		"grok", "grok-acp", "kimi", "mock", "omp", "openai-compat", "opencode", "opencode-acp", "pi", "qwen",
	}
	if len(list) != len(want) {
		t.Fatalf("List len = %d, want %d (%v)", len(list), len(want), list)
	}
	for i, name := range want {
		if list[i].Name != name {
			t.Errorf("List[%d] = %q, want %q", i, list[i].Name, name)
		}
	}
}
