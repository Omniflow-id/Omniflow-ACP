package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/adapters"
)

func main() {
	adapterName := flag.String("adapter", "mock", "ACP adapter name (mock, claude, codex, opencode, agy, pi, omp, dsh)")
	yolo := flag.Bool("yolo", false, "enable PermissionModeAuto")
	timeout := flag.Duration("timeout", 30*time.Second, "request timeout")
	prompt := flag.String("prompt", "Summarize the current workspace in one sentence.", "prompt to send")
	flag.Parse()

	reg := adapters.DefaultRegistry()
	adapter, err := reg.Get(*adapterName)
	if err != nil {
		fmt.Fprintf(os.Stderr, "adapter lookup failed: %v\n", err)
		os.Exit(1)
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	session, err := adapter.InitSession(ctx, acp.SessionOptions{})
	if err != nil {
		fmt.Fprintf(os.Stderr, "init session failed: %v\n", err)
		os.Exit(1)
	}
	defer func() {
		_ = adapter.CloseSession(context.Background(), session.ID)
	}()

	req := acp.Request{Prompt: *prompt}
	if *yolo {
		req.PermissionMode = acp.PermissionModeAuto
	}

	events, err := adapter.SendPrompt(ctx, session, req)
	if err != nil {
		if errors.Is(err, acp.ErrUnsupportedCapability) {
			fmt.Fprintf(os.Stderr, "adapter %q does not support requested options: %v\n", adapter.Name(), err)
			os.Exit(1)
		}
		fmt.Fprintf(os.Stderr, "send prompt failed: %v\n", err)
		os.Exit(1)
	}

	for ev := range events {
		switch ev.Type {
		case acp.EventMessageDelta:
			fmt.Print(ev.Text)
		case acp.EventToolCall:
			if ev.ToolCall != nil {
				fmt.Fprintf(os.Stderr, "\n[tool] %s\n", ev.ToolCall.Name)
			}
		case acp.EventError:
			fmt.Fprintf(os.Stderr, "\nerror: %v\n", ev.Error)
			os.Exit(1)
		case acp.EventSessionCompleted:
			fmt.Println()
		}
	}
}
