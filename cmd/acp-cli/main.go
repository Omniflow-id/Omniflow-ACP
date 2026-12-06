package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/adapters"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	code := runCLI(ctx, os.Args[1:], adapters.DefaultRegistry(), os.Stdout, os.Stderr)
	os.Exit(code)
}

func runCLI(ctx context.Context, args []string, reg *acp.Registry, stdout, stderr io.Writer) int {
	logLevel := slog.LevelWarn
	if os.Getenv("ACP_DEBUG") == "1" {
		logLevel = slog.LevelDebug
	}
	logger := slog.New(slog.NewJSONHandler(stderr, &slog.HandlerOptions{Level: logLevel}))

	if len(args) == 0 {
		printUsage(stderr)
		return 2
	}

	sub := args[0]
	subArgs := args[1:]

	switch sub {
	case "doctor":
		return cmdDoctor(ctx, subArgs, reg, stdout, stderr, logger)
	case "adapters":
		return cmdAdapters(subArgs, reg, stdout, stderr)
	case "run":
		return cmdRun(ctx, subArgs, reg, stdout, stderr, logger, false)
	case "inspect":
		return cmdRun(ctx, subArgs, reg, stdout, stderr, logger, true)
	case "-h", "--help", "help":
		printUsage(stdout)
		return 0
	default:
		fmt.Fprintf(stderr, "unknown subcommand %q\n\n", sub)
		printUsage(stderr)
		return 2
	}
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, `acp-cli — Omniflow Agent Communication Protocol CLI

Usage:
  acp-cli doctor [--json]
  acp-cli adapters [--json]
  acp-cli run --adapter <name> [flags] "<prompt>"
  acp-cli inspect --adapter <name> [flags] "<prompt>"

Flags for run / inspect:
  --adapter <name>      Target adapter (mock, agy, agy-acp, claude, codex, dsh, omp, opencode, opencode-acp, pi)
  --acp-cmd <command>   Run any Open-Standard ACP stdio server directly (e.g. "codex-acp" or "agy acp --stdio")
  --cwd <dir>           Working directory for the session
  --model <model>       Override model name
  --session <id>        Resume an existing session ID
  --schema <json|path>  Structured output JSON schema (if supported)
  --timeout <duration>  Request timeout (e.g. 30s, 2m)
  --yolo                Enable non-interactive auto-approve (PermissionModeAuto)
  --plan                Enable read-only/plan permission mode (PermissionModePlan)
  --json                Emit NDJSON events on stdout (always enabled for inspect)`)
}

func cmdAdapters(args []string, reg *acp.Registry, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("adapters", flag.ContinueOnError)
	fs.SetOutput(stderr)
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	infos := reg.List()
	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(infos); err != nil {
			fmt.Fprintf(stderr, "encode error: %v\n", err)
			return 1
		}
		return 0
	}

	tw := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ADAPTER\tTRANSPORT\tSTREAMING\tRESUME\tAPPROVAL\tSTRUCTURED\tYOLO")
	for _, info := range infos {
		c := info.Capabilities
		transport := string(c.Transport)
		if transport == "" {
			transport = "cli"
		}
		fmt.Fprintf(tw, "%s\t%s\t%t\t%t\t%t\t%t\t%t\n",
			info.Name,
			transport,
			c.SupportsStreaming,
			c.SupportsSessionResume,
			c.SupportsToolApproval,
			c.SupportsStructuredOutput,
			c.SupportsAutoApprove,
		)
	}
	_ = tw.Flush()
	return 0
}

func cmdDoctor(ctx context.Context, args []string, reg *acp.Registry, stdout, stderr io.Writer, logger *slog.Logger) int {
	fs := flag.NewFlagSet("doctor", flag.ContinueOnError)
	fs.SetOutput(stderr)
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	logger.Debug("running doctor across registered adapters")
	statuses := reg.DoctorAll(ctx)

	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(statuses); err != nil {
			fmt.Fprintf(stderr, "encode error: %v\n", err)
			return 1
		}
		return 0
	}

	tw := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ADAPTER\tSTATUS\tVERSION\tPATH / MESSAGE")
	for _, st := range statuses {
		state := "unavailable"
		detail := st.Message
		if st.Available {
			state = "available"
			if st.BinaryPath != "" {
				detail = st.BinaryPath
			}
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", st.Adapter, state, st.Version, detail)
	}
	_ = tw.Flush()
	return 0
}

func cmdRun(ctx context.Context, args []string, reg *acp.Registry, stdout, stderr io.Writer, logger *slog.Logger, inspect bool) int {
	name := "run"
	if inspect {
		name = "inspect"
	}
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)

	adapterName := fs.String("adapter", "", "adapter name")
	acpCmd := fs.String("acp-cmd", "", "generic Open-Standard ACP stdio server command (binary and args)")
	workDir := fs.String("cwd", "", "working directory")
	model := fs.String("model", "", "model override")
	sessionID := fs.String("session", "", "existing session ID to resume")
	schema := fs.String("schema", "", "JSON schema string or file path")
	timeout := fs.Duration("timeout", 0, "request timeout")
	yolo := fs.Bool("yolo", false, "auto-approve tool calls without prompting")
	plan := fs.Bool("plan", false, "run in read-only/plan mode")
	asJSON := fs.Bool("json", false, "output NDJSON stream")

	if err := fs.Parse(args); err != nil {
		return 2
	}
	if strings.TrimSpace(*adapterName) == "" && strings.TrimSpace(*acpCmd) == "" {
		fmt.Fprintln(stderr, "error: --adapter or --acp-cmd is required")
		return 2
	}
	if strings.TrimSpace(*adapterName) != "" && strings.TrimSpace(*acpCmd) != "" {
		fmt.Fprintln(stderr, "error: --adapter and --acp-cmd are mutually exclusive")
		return 2
	}
	prompt := strings.TrimSpace(strings.Join(fs.Args(), " "))
	if prompt == "" {
		fmt.Fprintln(stderr, "error: prompt argument is required")
		return 2
	}
	if *yolo && *plan {
		fmt.Fprintln(stderr, "error: --yolo and --plan are mutually exclusive")
		return 2
	}

	var (
		ad  acp.Adapter
		err error
	)
	if strings.TrimSpace(*acpCmd) != "" {
		fields := strings.Fields(*acpCmd)
		ad = adapters.NewGenericACPAdapter("custom-acp", fields[0], fields[1:]...)
	} else {
		ad, err = reg.Get(*adapterName)
		if err != nil {
			writeCLIError(err, *asJSON || inspect, stdout, stderr)
			return 1
		}
	}

	runCtx := ctx
	var cancel context.CancelFunc
	if *timeout > 0 {
		runCtx, cancel = context.WithTimeout(ctx, *timeout)
		defer cancel()
	}

	sess, err := ad.InitSession(runCtx, acp.SessionOptions{
		SessionID: *sessionID,
		WorkDir:   *workDir,
		Model:     *model,
	})
	if err != nil {
		writeCLIError(err, *asJSON || inspect, stdout, stderr)
		return 1
	}
	defer func() {
		_ = ad.CloseSession(context.Background(), sess.ID)
	}()

	permMode := acp.PermissionModeDefault
	if *yolo {
		permMode = acp.PermissionModeAuto
	} else if *plan {
		permMode = acp.PermissionModePlan
	}

	req := acp.Request{
		Prompt:         prompt,
		WorkDir:        *workDir,
		Model:          *model,
		PermissionMode: permMode,
		JSONSchema:     *schema,
	}

	logger.Debug("sending ACP prompt",
		"adapter", ad.Name(),
		"session_id", sess.ID,
		"permission_mode", req.PermissionMode,
	)

	if inspect {
		_ = json.NewEncoder(stdout).Encode(map[string]any{
			"direction": "request",
			"adapter":   ad.Name(),
			"session":   sess,
			"request":   req,
		})
	}

	ch, err := ad.SendPrompt(runCtx, sess, req)
	if err != nil {
		writeCLIError(err, *asJSON || inspect, stdout, stderr)
		return 1
	}

	start := time.Now()
	var eventCount int
	var failed bool
	var wroteText bool

	for ev := range ch {
		eventCount++
		if ev.Type == acp.EventError {
			failed = true
		}

		if inspect {
			_ = json.NewEncoder(stdout).Encode(map[string]any{
				"direction": "event",
				"event":     ev,
			})
			continue
		}

		if *asJSON {
			_ = json.NewEncoder(stdout).Encode(ev)
			continue
		}

		switch ev.Type {
		case acp.EventMessageDelta:
			fmt.Fprint(stdout, ev.Text)
			wroteText = true
		case acp.EventToolCall:
			if ev.ToolCall != nil {
				fmt.Fprintf(stderr, "[tool.call] %s\n", ev.ToolCall.Name)
			}
		case acp.EventToolApprovalRequired:
			if ev.ToolCall != nil {
				fmt.Fprintf(stderr, "[tool.approval_required] %s: %s\n", ev.ToolCall.Name, ev.ToolCall.Reason)
			}
		case acp.EventError:
			if ev.Error != nil {
				fmt.Fprintf(stderr, "error [%s]: %s\n", ev.Error.Code, ev.Error.Message)
			}
		}
	}

	if inspect {
		_ = json.NewEncoder(stdout).Encode(map[string]any{
			"direction":   "summary",
			"adapter":     ad.Name(),
			"session_id":  sess.ID,
			"event_count": eventCount,
			"duration_ms": time.Since(start).Milliseconds(),
			"ok":          !failed,
		})
	} else if !*asJSON && wroteText {
		fmt.Fprintln(stdout)
	}

	if failed {
		return 1
	}
	return 0
}

func writeCLIError(err error, asJSON bool, stdout, stderr io.Writer) {
	acpErr := acp.ErrorFromErr(err)
	if asJSON {
		_ = json.NewEncoder(stdout).Encode(map[string]any{
			"type":  acp.EventError,
			"error": acpErr,
		})
		return
	}
	fmt.Fprintf(stderr, "error [%s]: %s\n", acpErr.Code, acpErr.Message)
}
