package adapters_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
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

// TestHelperCLIBinary serves as a portable subprocess for CLI adapter behavioral tests.
func TestHelperCLIBinary(t *testing.T) {
	mode := os.Getenv("GO_WANT_CLI_HELPER")
	if mode == "" {
		return
	}
	switch mode {
	case "oversized-line":
		// Write > 4 MiB on one line (exceeds bufio.Scanner limit) and exit 0.
		_, _ = os.Stdout.WriteString(`{"text":"`)
		_, _ = os.Stdout.WriteString(strings.Repeat("a", 4*1024*1024+1024))
		_, _ = os.Stdout.WriteString("\"}\n")
		os.Exit(0)
	case "noisy-stderr":
		_, _ = os.Stderr.WriteString(strings.Repeat("Z", 256*1024))
		_, _ = os.Stderr.WriteString("\nCLI_STDERR_TAIL_MARKER: 401 Unauthorized\n")
		os.Exit(1)
	case "flood":
		for i := 0; i < 120; i++ {
			_, _ = fmt.Fprintf(os.Stdout, "line-%d\n", i)
		}
		time.Sleep(10 * time.Second)
		os.Exit(0)
	case "slow":
		time.Sleep(5 * time.Second)
		os.Exit(0)
	}
	os.Exit(0)
}

func newHelperCLIAdapter(t *testing.T, mode string, cleanup func()) *adapters.CLIAdapter {
	t.Helper()
	t.Setenv("GO_WANT_CLI_HELPER", mode)
	return adapters.NewCLIAdapter(adapters.CLIAdapterConfig{
		Name:   "helper-cli",
		Binary: os.Args[0],
		Capabilities: acp.Capabilities{
			SupportsStreaming: true,
		},
		BuildCommand: func(session *acp.Session, req acp.Request) (adapters.CommandSpec, error) {
			return adapters.CommandSpec{
				Args:    []string{"-test.run=TestHelperCLIBinary"},
				Cleanup: cleanup,
			}, nil
		},
	})
}

func TestCLIScannerErrAndBoundedStderr(t *testing.T) {
	t.Run("oversized_line_emits_error_without_deadlock", func(t *testing.T) {
		a := newHelperCLIAdapter(t, "oversized-line", nil)
		sess, err := a.InitSession(context.Background(), acp.SessionOptions{})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		ch, err := a.SendPrompt(ctx, sess, acp.Request{Prompt: "big"})
		if err != nil {
			t.Fatal(err)
		}
		var gotErr *acp.Error
		var completed bool
		for ev := range ch {
			if ev.Type == acp.EventError {
				gotErr = ev.Error
			}
			if ev.Type == acp.EventSessionCompleted {
				completed = true
			}
		}
		if completed {
			t.Fatal("expected EventError on oversized stdout line, not EventSessionCompleted")
		}
		if !errors.Is(gotErr, bufio.ErrTooLong) {
			t.Fatalf("got error %v, want bufio.ErrTooLong", gotErr)
		}
	})

	t.Run("stderr_is_bounded_tail", func(t *testing.T) {
		a := newHelperCLIAdapter(t, "noisy-stderr", nil)
		sess, err := a.InitSession(context.Background(), acp.SessionOptions{})
		if err != nil {
			t.Fatal(err)
		}
		ch, err := a.SendPrompt(context.Background(), sess, acp.Request{Prompt: "fail"})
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
			t.Fatalf("got error %v, want ErrAuthFailed from stderr tail", gotErr)
		}
		if !strings.Contains(gotErr.Message, "CLI_STDERR_TAIL_MARKER") {
			t.Fatalf("missing tail marker in stderr error")
		}
		if len(gotErr.Message) > 70*1024 {
			t.Fatalf("stderr error message exceeded cap: len=%d", len(gotErr.Message))
		}
	})
}

func TestCLIAbandonedConsumerRunsCleanupAndReapsChild(t *testing.T) {
	tmpFile := filepath.Join(t.TempDir(), "spec-cleanup.tmp")
	if err := os.WriteFile(tmpFile, []byte("temp"), 0o600); err != nil {
		t.Fatal(err)
	}
	cleaned := make(chan struct{})
	a := newHelperCLIAdapter(t, "flood", func() {
		_ = os.Remove(tmpFile)
		close(cleaned)
	})
	sess, err := a.InitSession(context.Background(), acp.SessionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.CloseSession(context.Background(), sess.ID) }()

	ctx, cancel := context.WithCancel(context.Background())
	// Intentionally abandon ch without draining it.
	_, err = a.SendPrompt(ctx, sess, acp.Request{Prompt: "flood"})
	if err != nil {
		t.Fatal(err)
	}

	// Let the subprocess fill the channel buffer, then cancel.
	time.Sleep(80 * time.Millisecond)
	cancel()

	select {
	case <-cleaned:
	case <-time.After(3 * time.Second):
		t.Fatal("spec.Cleanup() did not run for abandoned consumer; goroutine or child leaked")
	}
	if _, err := os.Stat(tmpFile); !os.IsNotExist(err) {
		t.Fatalf("expected temp file to be removed by spec.Cleanup(), stat err=%v", err)
	}
}

func TestCLIConcurrentSendPromptGuard(t *testing.T) {
	a := newHelperCLIAdapter(t, "slow", nil)
	sess, err := a.InitSession(context.Background(), acp.SessionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.CloseSession(context.Background(), sess.ID) }()

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	ch1, err := a.SendPrompt(ctx1, sess, acp.Request{Prompt: "turn1"})
	if err != nil {
		t.Fatal(err)
	}

	_, err = a.SendPrompt(context.Background(), sess, acp.Request{Prompt: "turn2"})
	if !errors.Is(err, acp.ErrInvalidRequest) {
		t.Fatalf("concurrent SendPrompt err = %v, want ErrInvalidRequest", err)
	}

	cancel1()
	for range ch1 {
	}

	// Subsequent turn after first finishes must succeed.
	ctx3, cancel3 := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel3()
	ch3, err := a.SendPrompt(ctx3, sess, acp.Request{Prompt: "turn3"})
	if err != nil {
		t.Fatalf("SendPrompt after previous turn finished failed: %v", err)
	}
	for range ch3 {
	}
}

func TestCLIDoctorFalsePositiveAndTimeoutKill(t *testing.T) {
	t.Run("nonzero_empty_output_reports_unavailable", func(t *testing.T) {
		stub := writeStubBinary(t, `exit 1`)
		a := adapters.NewClaudeAdapter(adapters.WithBinary(stub))
		st := a.Doctor(context.Background())
		if st.Available {
			t.Fatalf("Doctor expected Available=false on non-zero empty version probe, got %+v", st)
		}
		if st.Error == nil || !errors.Is(st.Error, acp.ErrAdapterUnavailable) {
			t.Fatalf("Doctor expected ErrAdapterUnavailable, got %+v", st.Error)
		}
	})

	t.Run("nonzero_with_stderr_text_reports_unavailable", func(t *testing.T) {
		stub := writeStubBinary(t, `
echo "dyld: library not loaded: broken.dylib" >&2
exit 1
`)
		a := adapters.NewClaudeAdapter(adapters.WithBinary(stub))
		st := a.Doctor(context.Background())
		if st.Available {
			t.Fatalf("Doctor expected Available=false on non-zero stderr probe, got %+v", st)
		}
		if st.Version != "" {
			t.Fatalf("Doctor expected empty Version on failure, got %q", st.Version)
		}
		if st.Error == nil || !errors.Is(st.Error, acp.ErrAdapterUnavailable) {
			t.Fatalf("Doctor expected ErrAdapterUnavailable, got %+v", st.Error)
		}
		if !strings.Contains(st.Error.Message, "broken.dylib") {
			t.Fatalf("Doctor error message = %q, want stderr detail", st.Error.Message)
		}
	})

	t.Run("timeout_kills_process_group_promptly", func(t *testing.T) {
		stub := writeStubBinary(t, `
sleep 30 &
sleep 30
`)
		a := adapters.NewClaudeAdapter(adapters.WithBinary(stub))
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()

		start := time.Now()
		st := a.Doctor(ctx)
		elapsed := time.Since(start)

		if st.Available {
			t.Fatalf("Doctor expected Available=false on timeout, got %+v", st)
		}
		if st.Error == nil || !errors.Is(st.Error, acp.ErrTimeout) {
			t.Fatalf("Doctor expected ErrTimeout, got %+v", st.Error)
		}
		if elapsed > 2*time.Second {
			t.Fatalf("Doctor timeout took too long (%v); process group may not have been killed", elapsed)
		}
	})
}

func TestMockConcurrentSendPromptGuardAndTerminalDelivery(t *testing.T) {
	m := adapters.NewMockAdapter(5 * time.Millisecond)
	sess, err := m.InitSession(context.Background(), acp.SessionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = m.CloseSession(context.Background(), sess.ID) }()

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	ch1, err := m.SendPrompt(ctx1, sess, acp.Request{Prompt: "slow"})
	if err != nil {
		t.Fatal(err)
	}

	_, err = m.SendPrompt(context.Background(), sess, acp.Request{Prompt: "concurrent"})
	if !errors.Is(err, acp.ErrInvalidRequest) {
		t.Fatalf("concurrent SendPrompt err = %v, want ErrInvalidRequest", err)
	}

	cancel1()
	var terminalCount int
	for ev := range ch1 {
		if ev.Type.Terminal() {
			terminalCount++
		}
	}
	if terminalCount != 1 {
		t.Fatalf("terminal event count on canceled mock turn = %d, want 1", terminalCount)
	}

	// Next turn succeeds after inFlight clears.
	ch2, err := m.SendPrompt(context.Background(), sess, acp.Request{Prompt: "ok"})
	if err != nil {
		t.Fatalf("subsequent SendPrompt failed: %v", err)
	}
	for range ch2 {
	}
}

// agy's -p takes the prompt as its value, so a bare -p followed by another
// flag makes agy treat that flag as the prompt and exit with status 2.
func TestAgyPassesPromptAsPrintValue(t *testing.T) {
	stub := writeStubBinary(t, `printf 'ARGS:'; for a in "$@"; do printf '[%s]' "$a"; done; echo`)
	ad := adapters.NewAgyAdapter(adapters.WithBinary(stub))
	sess, err := ad.InitSession(context.Background(), acp.SessionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := ad.SendPrompt(context.Background(), sess, acp.Request{Prompt: "-- reply pong"})
	if err != nil {
		t.Fatal(err)
	}
	var output strings.Builder
	for ev := range ch {
		if ev.Type == acp.EventMessageDelta {
			output.WriteString(ev.Text)
		}
	}
	got := output.String()
	if !strings.Contains(got, "[--print=-- reply pong]") || strings.Contains(got, "[-p]") {
		t.Fatalf("agy args = %q, want prompt passed as --print=<prompt>", got)
	}
}

// omp and pi install fine without a login, then fail every prompt with
// "No models available"; doctor must report that instead of "ready".
func TestDoctorReportsAgentsWithoutModels(t *testing.T) {
	newAdapters := map[string]func(string) acp.Adapter{
		"omp": func(stub string) acp.Adapter { return adapters.NewOmpAdapter(adapters.WithBinary(stub)) },
		"pi":  func(stub string) acp.Adapter { return adapters.NewPiAdapter(adapters.WithBinary(stub)) },
	}
	cases := []struct {
		name, listing string
		wantReady     bool
	}{
		{"no login", `echo "No models available. Use /login to log into a provider." >&2`, false},
		{"logged in", `echo "anthropic/claude-sonnet"`, true},
		{"probe fails", `exit 1`, true},
	}
	for name, newAdapter := range newAdapters {
		for _, tc := range cases {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				stub := writeStubBinary(t, `if [ "$1" = "--version" ]; then echo "1.0.0"; exit 0; fi
`+tc.listing)
				status := newAdapter(stub).Doctor(context.Background())
				if status.Available != tc.wantReady || status.Version != "1.0.0" {
					t.Fatalf("Doctor = %+v, want available=%v version 1.0.0", status, tc.wantReady)
				}
				if !tc.wantReady && (acp.ErrorFromErr(status.Error).Code != acp.CodeAdapterUnavailable ||
					!strings.Contains(status.Message, "login")) {
					t.Fatalf("Doctor = %+v, want adapter_unavailable with a login hint", status)
				}
			})
		}
	}
}

func TestPromptWithoutModelsIsUnavailable(t *testing.T) {
	stub := writeStubBinary(t, `echo "No models available. Use /login to log into a provider." >&2; exit 1`)
	ad := adapters.NewPiAdapter(adapters.WithBinary(stub))
	sess, err := ad.InitSession(context.Background(), acp.SessionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := ad.SendPrompt(context.Background(), sess, acp.Request{Prompt: "hi"})
	if err != nil {
		t.Fatal(err)
	}
	var code acp.ErrorCode
	for ev := range ch {
		if ev.Type == acp.EventError {
			code = ev.Error.Code
		}
	}
	if code != acp.CodeAdapterUnavailable {
		t.Fatalf("error code = %q, want %s", code, acp.CodeAdapterUnavailable)
	}
}

func promptArgs(t *testing.T, ad acp.Adapter, opts acp.SessionOptions, mode acp.PermissionMode) string {
	t.Helper()
	sess, err := ad.InitSession(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	ch, err := ad.SendPrompt(context.Background(), sess, acp.Request{Prompt: "hello", PermissionMode: mode})
	if err != nil {
		t.Fatal(err)
	}
	var output strings.Builder
	for ev := range ch {
		if ev.Type == acp.EventMessageDelta {
			output.WriteString(ev.Text)
		}
	}
	return strings.TrimSpace(output.String())
}

func TestGuardedRunArgs(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("stub launcher is a shell script")
	}
	stub := writeStubBinary(t, `printf '%s:' "$(basename "$0")"; for a in "$@"; do printf '[%s]' "$a"; done; echo`)
	dir := filepath.Dir(stub)
	if err := os.Symlink(stub, filepath.Join(dir, "claude-profile")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	name := filepath.Base(stub) + ":"

	cases := []struct {
		name string
		ad   acp.Adapter
		opts acp.SessionOptions
		want string
	}{
		{"claude with a profile", adapters.NewClaudeAdapter(adapters.WithBinary(stub)),
			acp.SessionOptions{Profile: "work", Model: "opus", SettingsFile: "s.json", AddDirs: []string{"a", "b"}},
			"claude-profile:[work][-p][--add-dir][a][--add-dir][b][--verbose][--output-format][stream-json][--settings][s.json][--model][opus][--permission-mode][auto][hello]"},
		{"codex", adapters.NewCodexAdapter(adapters.WithBinary(stub)),
			acp.SessionOptions{AddDirs: []string{"a"}},
			name + "[exec][--add-dir][a][--approve-for-me][--json][hello]"},
		{"codex resume keeps the sandbox flags on exec", adapters.NewCodexAdapter(adapters.WithBinary(stub)),
			acp.SessionOptions{SessionID: "id1", AddDirs: []string{"a"}},
			name + "[exec][--add-dir][a][--approve-for-me][resume][id1][--json][hello]"},
		{"agy", adapters.NewAgyAdapter(adapters.WithBinary(stub)),
			acp.SessionOptions{SettingsFile: "s.json", AddDirs: []string{"a"}},
			name + "[--output-format][stream-json][--settings][s.json][--add-dir][a][--mode][accept-edits][--print=hello]"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := promptArgs(t, tc.ad, tc.opts, acp.PermissionModeGuarded); got != tc.want {
				t.Errorf("args\n got %s\nwant %s", got, tc.want)
			}
		})
	}
}

// Dropping one of these options silently would run an agent on the wrong
// account or without its permission rules.
func TestUnsupportedRunOptionsAreRejected(t *testing.T) {
	reg := adapters.DefaultRegistry()
	for _, info := range reg.List() {
		ad, err := reg.Get(info.Name)
		if err != nil {
			t.Fatal(err)
		}
		caps := info.Capabilities
		for name, tc := range map[string]struct {
			supported bool
			opts      acp.SessionOptions
		}{
			"profile":  {caps.SupportsProfiles, acp.SessionOptions{Profile: "work"}},
			"settings": {caps.SupportsSettingsFile, acp.SessionOptions{SettingsFile: "s.json"}},
			"add dirs": {caps.SupportsAddDirs, acp.SessionOptions{AddDirs: []string{"a"}}},
		} {
			if tc.supported {
				continue
			}
			if _, err := ad.InitSession(context.Background(), tc.opts); !errors.Is(err, acp.ErrUnsupportedCapability) {
				t.Errorf("%s with %s: err = %v, want ErrUnsupportedCapability", info.Name, name, err)
			}
		}
		if !caps.SupportsGuarded {
			err := acp.ValidateRequest(caps, &acp.Session{ID: "x"}, acp.Request{Prompt: "hi", PermissionMode: acp.PermissionModeGuarded})
			if !errors.Is(err, acp.ErrUnsupportedCapability) {
				t.Errorf("%s guarded: err = %v, want ErrUnsupportedCapability", info.Name, err)
			}
		}
	}
	for _, bad := range []string{"--model", "a b", "../x"} {
		if _, err := adapters.NewClaudeAdapter().InitSession(context.Background(), acp.SessionOptions{Profile: bad}); !errors.Is(err, acp.ErrInvalidRequest) {
			t.Errorf("profile %q: err = %v, want ErrInvalidRequest", bad, err)
		}
	}
}
