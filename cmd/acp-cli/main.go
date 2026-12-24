package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"sync"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/adapters"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/mcpserver"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/server"
)

// The GitHub release build sets releaseVersion to the tag.
var releaseVersion string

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
	case "models":
		return cmdModels(ctx, subArgs, reg, stdout, stderr)
	case "compare":
		return cmdCompare(ctx, subArgs, reg, stdout, stderr)
	case "serve":
		return cmdServe(ctx, subArgs, reg, stdout, stderr)
	case "mcp-serve":
		return cmdMCPServe(ctx, subArgs, reg, stdout, stderr)
	case "run":
		return cmdRun(ctx, subArgs, reg, stdout, stderr, logger, false)
	case "inspect":
		return cmdRun(ctx, subArgs, reg, stdout, stderr, logger, true)
	case "--version":
		info, _ := debug.ReadBuildInfo()
		fmt.Fprintln(stdout, cliVersion(releaseVersion, info))
		return 0
	case "-h", "--help", "help":
		printUsage(stdout)
		return 0
	default:
		fmt.Fprintf(stderr, "unknown subcommand %q\n\n", sub)
		printUsage(stderr)
		return 2
	}
}

func cliVersion(tag string, info *debug.BuildInfo) string {
	if tag != "" {
		return tag
	}
	// Go can infer a Git version for local builds. Module installs include a checksum.
	if info != nil && info.Main.Sum != "" && info.Main.Version != "" {
		return info.Main.Version
	}
	return "dev"
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, `acp-cli — Omniflow Agent Communication Protocol CLI

Usage:
  acp-cli doctor [--available-only] [--json]
  acp-cli adapters [--json]
  acp-cli models --adapter <name> [--json]
  acp-cli compare --adapters a,b,c [flags] "<prompt>"
  acp-cli serve [--addr 127.0.0.1:8787] [--allow-origin <origin>] [--auth-token <token>]
  acp-cli mcp-serve [--name <server-name>] [--version <version>]
  acp-cli run --adapter <name> [flags] "<prompt>"
  acp-cli inspect --adapter <name> [flags] "<prompt>"

Use - as the prompt to read it from stdin.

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
  --guarded             Run unattended with the agent's own permission checks on (claude, codex, agy)
  --profile <name>      Account to use (claude, through claude-profile)
  --settings <path>     Agent settings for this run only, such as permission rules (claude, agy)
  --add-dir <dir>       Extra directory the agent may use, repeatable (claude, codex, agy)
  --json                Emit NDJSON events on stdout (always enabled for inspect)

Flags for serve:
  --addr <host:port>      Listen address (default 127.0.0.1:8787)
  --allow-origin <origin> CORS Access-Control-Allow-Origin header (disabled by default)
  --auth-token <token>    Require Bearer auth on /v1/* (prefer ACP_SERVE_TOKEN env var to avoid exposing the secret in ps)`)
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
	availOnly := fs.Bool("available-only", false, "show only adapters available on this machine")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	logger.Debug("running doctor across registered adapters")
	statuses := reg.DoctorAll(ctx)
	if *availOnly {
		filtered := make([]acp.HealthStatus, 0, len(statuses))
		for _, st := range statuses {
			if st.Available {
				filtered = append(filtered, st)
			}
		}
		statuses = filtered
	}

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

func cmdModels(ctx context.Context, args []string, reg *acp.Registry, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("models", flag.ContinueOnError)
	fs.SetOutput(stderr)
	adapterName := fs.String("adapter", "", "adapter name")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if strings.TrimSpace(*adapterName) == "" {
		fmt.Fprintln(stderr, "error: --adapter is required")
		return 2
	}

	ad, err := reg.Get(*adapterName)
	if err != nil {
		writeCLIError(err, *asJSON, stdout, stderr)
		return 1
	}

	lister, ok := ad.(acp.ModelLister)
	if !ok {
		writeCLIError(acp.NewError(acp.CodeUnsupportedCapability, fmt.Sprintf("adapter %q does not support model listing", ad.Name()), acp.ErrUnsupportedCapability), *asJSON, stdout, stderr)
		return 1
	}

	models, err := lister.ListModels(ctx)
	if err != nil {
		writeCLIError(err, *asJSON, stdout, stderr)
		return 1
	}

	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(models)
		return 0
	}

	tw := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "MODEL ID\tNAME\tCURRENT")
	for _, m := range models {
		cur := ""
		if m.Current {
			cur = "*"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\n", m.ID, m.Name, cur)
	}
	_ = tw.Flush()
	return 0
}

type compareItem struct {
	Adapter    string     `json:"adapter"`
	OK         bool       `json:"ok"`
	DurationMs int64      `json:"duration_ms"`
	Text       string     `json:"text,omitempty"`
	Usage      *acp.Usage `json:"usage,omitempty"`
	Error      *acp.Error `json:"error,omitempty"`
}

func cmdCompare(ctx context.Context, args []string, reg *acp.Registry, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("compare", flag.ContinueOnError)
	fs.SetOutput(stderr)
	adaptersCSV := fs.String("adapters", "", "comma-separated list of adapter names")
	workDir := fs.String("cwd", "", "working directory")
	timeout := fs.Duration("timeout", 60*time.Second, "per-adapter request timeout")
	yolo := fs.Bool("yolo", false, "enable PermissionModeAuto")
	asJSON := fs.Bool("json", false, "output JSON")

	if err := fs.Parse(args); err != nil {
		return 2
	}
	rawNames := strings.Split(*adaptersCSV, ",")
	var names []string
	for _, n := range rawNames {
		if t := strings.TrimSpace(n); t != "" {
			names = append(names, t)
		}
	}
	if len(names) == 0 {
		fmt.Fprintln(stderr, "error: --adapters is required (e.g. --adapters mock,claude)")
		return 2
	}
	prompt := strings.TrimSpace(strings.Join(fs.Args(), " "))
	if prompt == "" {
		fmt.Fprintln(stderr, "error: prompt argument is required")
		return 2
	}

	permMode := acp.PermissionModeDefault
	if *yolo {
		permMode = acp.PermissionModeAuto
	}

	results := make([]compareItem, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		wg.Add(1)
		go func(idx int, adapterName string) {
			defer wg.Done()
			start := time.Now()
			item := compareItem{Adapter: adapterName}

			ad, err := reg.Get(adapterName)
			if err != nil {
				item.Error = acp.ErrorFromErr(err)
				item.DurationMs = time.Since(start).Milliseconds()
				results[idx] = item
				return
			}

			runCtx := ctx
			var cancel context.CancelFunc
			if *timeout > 0 {
				runCtx, cancel = context.WithTimeout(ctx, *timeout)
				defer cancel()
			}

			sess, err := ad.InitSession(runCtx, acp.SessionOptions{WorkDir: *workDir})
			if err != nil {
				item.Error = acp.ErrorFromErr(err)
				item.DurationMs = time.Since(start).Milliseconds()
				results[idx] = item
				return
			}
			defer func() { _ = ad.CloseSession(context.Background(), sess.ID) }()

			ch, err := ad.SendPrompt(runCtx, sess, acp.Request{
				Prompt:         prompt,
				WorkDir:        *workDir,
				PermissionMode: permMode,
			})
			if err != nil {
				item.Error = acp.ErrorFromErr(err)
				item.DurationMs = time.Since(start).Milliseconds()
				results[idx] = item
				return
			}

			var sb strings.Builder
			for ev := range ch {
				switch ev.Type {
				case acp.EventMessageDelta:
					sb.WriteString(ev.Text)
				case acp.EventSessionCompleted:
					item.Usage = ev.Usage
				case acp.EventError:
					item.Error = ev.Error
				}
			}
			item.Text = strings.TrimSpace(sb.String())
			item.OK = item.Error == nil
			item.DurationMs = time.Since(start).Milliseconds()
			results[idx] = item
		}(i, name)
	}
	wg.Wait()

	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(results)
		return 0
	}

	for _, r := range results {
		status := "OK"
		if !r.OK {
			status = "ERROR"
		}
		fmt.Fprintf(stdout, "=== %s [%s | %dms] ===\n", r.Adapter, status, r.DurationMs)
		if r.Error != nil {
			fmt.Fprintf(stdout, "error [%s]: %s\n\n", r.Error.Code, r.Error.Message)
		} else {
			fmt.Fprintf(stdout, "%s\n\n", r.Text)
		}
	}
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
	guarded := fs.Bool("guarded", false, "run unattended with the agent's own permission checks on")
	profile := fs.String("profile", "", "account to use")
	settings := fs.String("settings", "", "agent settings file for this run only")
	var addDirs []string
	fs.Func("add-dir", "extra directory the agent may use (repeatable)", func(dir string) error {
		addDirs = append(addDirs, dir)
		return nil
	})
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
	if prompt == "-" {
		b, err := io.ReadAll(os.Stdin)
		if err != nil {
			fmt.Fprintf(stderr, "error: read prompt from stdin: %v\n", err)
			return 1
		}
		prompt = strings.TrimSpace(string(b))
	}
	if prompt == "" {
		fmt.Fprintln(stderr, "error: prompt argument is required")
		return 2
	}
	permMode := acp.PermissionModeDefault
	modes := 0
	for mode, on := range map[acp.PermissionMode]bool{
		acp.PermissionModeAuto:    *yolo,
		acp.PermissionModePlan:    *plan,
		acp.PermissionModeGuarded: *guarded,
	} {
		if on {
			permMode = mode
			modes++
		}
	}
	if modes > 1 {
		fmt.Fprintln(stderr, "error: --yolo, --plan and --guarded are mutually exclusive")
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
		SessionID:    *sessionID,
		WorkDir:      *workDir,
		Model:        *model,
		Profile:      *profile,
		SettingsFile: *settings,
		AddDirs:      addDirs,
	})
	if err != nil {
		writeCLIError(err, *asJSON || inspect, stdout, stderr)
		return 1
	}
	defer func() {
		_ = ad.CloseSession(context.Background(), sess.ID)
	}()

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

func cmdServe(ctx context.Context, args []string, reg *acp.Registry, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", "127.0.0.1:8787", "listen address")
	allowOrigin := fs.String("allow-origin", "", "CORS Access-Control-Allow-Origin header (disabled by default)")
	authToken := fs.String("auth-token", "", "require Authorization: Bearer <token> on /v1/* routes (prefer ACP_SERVE_TOKEN env var to avoid exposing the secret in ps)")
	accessLog := fs.Bool("access-log", false, "write one JSON access log entry per request to stderr")
	openAIMode := fs.String("openai-mode", "agent", "default Chat Completions mode: agent, temporary, or chat")
	var openAIOverrides []string
	fs.Func("openai-adapter-mode", "override Chat Completions mode for adapter=mode (repeatable)", func(value string) error {
		openAIOverrides = append(openAIOverrides, value)
		return nil
	})
	if err := fs.Parse(args); err != nil {
		return 2
	}

	var authTokenSet bool
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "auth-token" {
			authTokenSet = true
		}
	})
	token := strings.TrimSpace(*authToken)
	if authTokenSet && token == "" {
		fmt.Fprintln(stderr, "error: --auth-token must not be empty or whitespace")
		return 2
	}
	envToken, hasEnvToken := os.LookupEnv("ACP_SERVE_TOKEN")
	if token == "" {
		token = strings.TrimSpace(envToken)
	}

	modes, err := server.WithOpenAIChatModes(reg, *openAIMode, openAIOverrides)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	if hasEnvToken {
		// Adapter subprocesses inherit the CLI environment.
		if err := os.Unsetenv("ACP_SERVE_TOKEN"); err != nil {
			fmt.Fprintln(stderr, "error: could not clear ACP_SERVE_TOKEN from the process environment")
			return 1
		}
	}
	options := []server.Option{
		server.WithAllowOrigin(*allowOrigin),
		server.WithAuthToken(token),
		modes,
	}
	if *accessLog {
		options = append(options, server.WithAccessLogger(slog.New(slog.NewJSONHandler(stderr, nil))))
	}
	gateway := server.New(reg, options...)

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		fmt.Fprintf(stderr, "serve error: %v\n", err)
		return 1
	}
	defer func() { _ = ln.Close() }()

	serveCtx, cancelServe := context.WithCancel(ctx)
	defer cancelServe()

	httpSrv := &http.Server{
		Addr:              ln.Addr().String(),
		Handler:           gateway,
		BaseContext:       func(net.Listener) context.Context { return serveCtx },
		ReadHeaderTimeout: 10 * time.Second,
	}

	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		<-serveCtx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			if err := httpSrv.Shutdown(shutdownCtx); err != nil {
				_ = httpSrv.Close()
			}
		}()
		go func() {
			defer wg.Done()
			gateway.CloseAll(shutdownCtx)
		}()
		wg.Wait()
	}()

	fmt.Fprintf(stdout, "Omniflow-ACP HTTP+SSE server listening on http://%s\n", ln.Addr().String())
	if err := httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		cancelServe()
		<-shutdownDone
		fmt.Fprintf(stderr, "serve error: %v\n", err)
		return 1
	}
	<-shutdownDone
	return 0
}

func cmdMCPServe(ctx context.Context, args []string, reg *acp.Registry, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("mcp-serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	name := fs.String("name", "omniflow-acp", "MCP serverInfo.name")
	version := fs.String("version", "0.1.0", "MCP serverInfo.version")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	srv := mcpserver.New(reg,
		mcpserver.WithInput(os.Stdin),
		mcpserver.WithOutput(stdout),
		mcpserver.WithErrorOutput(stderr),
		mcpserver.WithName(*name),
		mcpserver.WithVersion(*version),
	)
	if err := srv.Serve(ctx); err != nil && ctx.Err() == nil {
		fmt.Fprintf(stderr, "mcp-serve error: %v\n", err)
		return 1
	}
	return 0
}
