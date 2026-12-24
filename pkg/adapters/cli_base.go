package adapters

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

// Option configures a CLI adapter instance.
type Option func(*CLIAdapterConfig)

// WithBinary overrides the executable name or path used by the adapter.
func WithBinary(binary string) Option {
	return func(cfg *CLIAdapterConfig) {
		if strings.TrimSpace(binary) != "" {
			cfg.Binary = binary
		}
	}
}

// CommandSpec describes how to invoke a CLI binary for a single ACP request.
type CommandSpec struct {
	Binary   string // Overrides the adapter's binary for this request.
	Args     []string
	Stdin    string
	ExtraEnv []string
	Cleanup  func()
}

// CLIAdapterConfig parameterizes a subprocess-backed ACP adapter.
type CLIAdapterConfig struct {
	Name         string
	Binary       string
	VersionArgs  []string
	Capabilities acp.Capabilities
	BuildCommand func(session *acp.Session, req acp.Request) (CommandSpec, error)
	ParseLine    func(sessionID string, line []byte) []acp.Event
	// ReadyProbe, when set, lets doctor tell an installed agent that has no
	// usable model or login from one that can answer prompts.
	ReadyProbe *ReadyProbe
}

// ReadyProbe runs a cheap command that sends no prompt, such as listing
// models, and treats output containing any NotReady marker as not ready.
type ReadyProbe struct {
	Args     []string
	NotReady []string
	Hint     string
}

const readyProbeTimeout = 10 * time.Second

type sessionState struct {
	session   *acp.Session
	cancel    context.CancelFunc
	inFlight  bool
	closed    bool
	ephemeral bool
}

// CLIAdapter implements acp.Adapter by wrapping an external CLI tool with
// process-group cancellation, stderr error mapping, and unified event streaming.
type CLIAdapter struct {
	cfg CLIAdapterConfig

	mu       sync.Mutex
	sessions map[string]*sessionState
	closed   closedSessionSet
}

// NewCLIAdapter constructs a CLI-backed adapter from cfg.
func NewCLIAdapter(cfg CLIAdapterConfig) *CLIAdapter {
	if cfg.ParseLine == nil {
		cfg.ParseLine = ParseGenericStreamLine
	}
	if len(cfg.VersionArgs) == 0 {
		cfg.VersionArgs = []string{"--version"}
	}
	if cfg.Capabilities.Transport == "" {
		cfg.Capabilities.Transport = acp.TransportCLI
	}
	return &CLIAdapter{
		cfg:      cfg,
		sessions: make(map[string]*sessionState),
	}
}

func (a *CLIAdapter) Name() string {
	return a.cfg.Name
}

func (a *CLIAdapter) Capabilities() acp.Capabilities {
	return a.cfg.Capabilities
}

func (a *CLIAdapter) Doctor(ctx context.Context) acp.HealthStatus {
	path, err := exec.LookPath(a.cfg.Binary)
	if err != nil {
		return acp.HealthStatus{
			Adapter:   a.cfg.Name,
			Available: false,
			Message:   fmt.Sprintf("binary %q not found in PATH", a.cfg.Binary),
			Error:     acp.NewError(acp.CodeAdapterUnavailable, fmt.Sprintf("binary %q not found", a.cfg.Binary), acp.ErrAdapterUnavailable),
		}
	}

	stdoutBuf, stderrBuf, timedOut, vErr := runProbe(ctx, path, a.cfg.VersionArgs, 3*time.Second)
	if timedOut {
		return acp.HealthStatus{
			Adapter:    a.cfg.Name,
			Available:  false,
			BinaryPath: path,
			Message:    "version probe timed out",
			Error:      acp.NewError(acp.CodeTimeout, "version probe timed out", acp.ErrTimeout),
		}
	}
	if vErr != nil {
		detail := firstNonEmptyLine(stderrBuf)
		if detail == "" {
			detail = firstNonEmptyLine(stdoutBuf)
		}
		msg := fmt.Sprintf("version probe failed: %v", vErr)
		if detail != "" {
			msg = fmt.Sprintf("version probe failed (%v): %s", vErr, detail)
		}
		return acp.HealthStatus{
			Adapter:    a.cfg.Name,
			Available:  false,
			BinaryPath: path,
			Message:    msg,
			Error:      acp.NewError(acp.CodeAdapterUnavailable, msg, acp.ErrAdapterUnavailable),
		}
	}

	version := firstNonEmptyLine(stdoutBuf)
	if version == "" {
		version = firstNonEmptyLine(stderrBuf)
	}
	if reason := a.notReady(ctx, path); reason != "" {
		return acp.HealthStatus{
			Adapter:    a.cfg.Name,
			Available:  false,
			BinaryPath: path,
			Version:    version,
			Message:    reason,
			Error:      acp.NewError(acp.CodeAdapterUnavailable, reason, acp.ErrAdapterUnavailable),
		}
	}
	return acp.HealthStatus{
		Adapter:    a.cfg.Name,
		Available:  true,
		BinaryPath: path,
		Version:    version,
		Message:    "ready",
	}
}

// notReady returns why the agent cannot serve prompts, or "" when it can or
// when the probe itself fails: a flaky probe must not hide a working agent.
func (a *CLIAdapter) notReady(ctx context.Context, path string) string {
	probe := a.cfg.ReadyProbe
	if probe == nil {
		return ""
	}
	stdout, stderr, timedOut, err := runProbe(ctx, path, probe.Args, readyProbeTimeout)
	if timedOut || (err != nil && ctx.Err() != nil) {
		return ""
	}
	marker := a.notReadyMarker(stdout + "\n" + stderr)
	if marker != "" && probe.Hint != "" {
		return marker + ": " + probe.Hint
	}
	return marker
}

// notReadyMarker returns the first ReadyProbe marker found in output, so a
// prompt that fails for lack of a model answers like an unavailable adapter.
func (a *CLIAdapter) notReadyMarker(output string) string {
	if a.cfg.ReadyProbe == nil {
		return ""
	}
	for _, marker := range a.cfg.ReadyProbe.NotReady {
		if strings.Contains(output, marker) {
			return marker
		}
	}
	return ""
}

// runProbe runs a short-lived command in its own process group and returns
// its bounded output.
func runProbe(ctx context.Context, path string, args []string, timeout time.Duration) (stdout, stderr string, timedOut bool, err error) {
	pCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	prog, cmdArgs := resolvePlatformCommand(path, args)
	cmd := exec.CommandContext(pCtx, prog, cmdArgs...)
	configureProcessGroup(cmd)
	cmd.Cancel = func() error {
		killProcessGroup(cmd)
		return nil
	}
	cmd.WaitDelay = 500 * time.Millisecond
	var stdoutBuf, stderrBuf boundedBuffer
	cmd.Stdout = &stdoutBuf
	cmd.Stderr = &stderrBuf
	err = cmd.Run()
	return stdoutBuf.String(), stderrBuf.String(), pCtx.Err() != nil, err
}

func (a *CLIAdapter) InitSession(ctx context.Context, opts acp.SessionOptions) (*acp.Session, error) {
	if err := acp.ValidateSessionOptions(a.cfg.Capabilities, opts); err != nil {
		return nil, err
	}

	id := strings.TrimSpace(opts.SessionID)
	resumed := id != ""
	if id == "" {
		id = acp.NewSessionID(a.cfg.Name)
	}

	sess := &acp.Session{
		ID:        id,
		Adapter:   a.cfg.Name,
		Resumed:   resumed,
		WorkDir:   opts.WorkDir,
		Model:     opts.Model,
		CreatedAt: time.Now().UTC(),
		Metadata:  cloneMap(opts.Metadata),

		Profile:      opts.Profile,
		SettingsFile: opts.SettingsFile,
		AddDirs:      append([]string(nil), opts.AddDirs...),
	}

	a.mu.Lock()
	a.closed.remove(id)
	a.sessions[id] = &sessionState{session: sess, ephemeral: opts.Ephemeral}
	a.mu.Unlock()

	return sess, nil
}

func (a *CLIAdapter) SendPrompt(ctx context.Context, session *acp.Session, req acp.Request) (<-chan acp.Event, error) {
	if err := acp.ValidateRequest(a.cfg.Capabilities, session, req); err != nil {
		return nil, err
	}

	a.mu.Lock()
	st, ok := a.sessions[session.ID]
	if !ok {
		closed := a.closed.has(session.ID)
		a.mu.Unlock()
		if closed {
			return nil, acp.NewError(acp.CodeSessionClosed, "session is already closed", acp.ErrSessionClosed)
		}
		return nil, acp.NewError(acp.CodeSessionNotFound, fmt.Sprintf("session %q not found", session.ID), acp.ErrSessionNotFound)
	}
	if st.inFlight {
		a.mu.Unlock()
		return nil, acp.NewError(acp.CodeInvalidRequest, "session already has an active prompt in flight", acp.ErrInvalidRequest)
	}
	st.inFlight = true
	a.mu.Unlock()

	releaseTurn := func() {
		a.mu.Lock()
		if cur, exists := a.sessions[session.ID]; exists && cur == st {
			cur.cancel = nil
			cur.inFlight = false
		}
		a.mu.Unlock()
	}

	spec, err := a.cfg.BuildCommand(session, req)
	if err != nil {
		releaseTurn()
		return nil, err
	}

	binary := a.cfg.Binary
	if spec.Binary != "" {
		binary = spec.Binary
	}
	binPath, err := exec.LookPath(binary)
	if err != nil {
		releaseTurn()
		if spec.Cleanup != nil {
			spec.Cleanup()
		}
		return nil, acp.NewError(
			acp.CodeAdapterUnavailable,
			fmt.Sprintf("binary %q not found in PATH", binary),
			acp.ErrAdapterUnavailable,
		)
	}

	runCtx, cancel := context.WithCancel(ctx)
	a.mu.Lock()
	if st.closed {
		st.inFlight = false
		a.mu.Unlock()
		cancel()
		if spec.Cleanup != nil {
			spec.Cleanup()
		}
		return nil, acp.NewError(acp.CodeSessionClosed, "session is already closed", acp.ErrSessionClosed)
	}
	st.cancel = cancel
	a.mu.Unlock()

	prog, cmdArgs := resolvePlatformCommand(binPath, spec.Args)
	cmd := exec.Command(prog, cmdArgs...)
	configureProcessGroup(cmd)

	workDir := req.WorkDir
	if workDir == "" {
		workDir = session.WorkDir
	}
	if workDir != "" {
		cmd.Dir = workDir
	}

	if len(req.Env) > 0 || len(spec.ExtraEnv) > 0 {
		env := os.Environ()
		for k, v := range req.Env {
			env = append(env, fmt.Sprintf("%s=%s", k, v))
		}
		env = append(env, spec.ExtraEnv...)
		cmd.Env = env
	}

	if spec.Stdin != "" {
		cmd.Stdin = strings.NewReader(spec.Stdin)
	}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		releaseTurn()
		if spec.Cleanup != nil {
			spec.Cleanup()
		}
		return nil, acp.NewError(acp.CodeInternal, "failed to open stdout pipe", err)
	}

	var stderrBuf boundedBuffer
	cmd.Stderr = &stderrBuf

	if err := cmd.Start(); err != nil {
		cancel()
		releaseTurn()
		if spec.Cleanup != nil {
			spec.Cleanup()
		}
		return nil, acp.NewError(acp.CodeAdapterUnavailable, fmt.Sprintf("failed to start %s: %v", binary, err), acp.ErrAdapterUnavailable)
	}

	ch := make(chan acp.Event, 32)

	go func() {
		defer close(ch)
		defer releaseTurn()
		if spec.Cleanup != nil {
			defer spec.Cleanup()
		}
		defer cancel()

		// Kill the entire process group if the context is cancelled or scanning aborts.
		var killOnce sync.Once
		kill := func() {
			killOnce.Do(func() { killProcessGroup(cmd) })
		}
		stopWatch := make(chan struct{})
		watchDone := make(chan struct{})
		go func() {
			defer close(watchDone)
			select {
			case <-runCtx.Done():
				kill()
			case <-stopWatch:
			}
		}()

		scanner := bufio.NewScanner(stdout)
		// Allow large JSON lines (up to 4 MiB).
		scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

		var terminalSent bool
		var aborted bool
		for scanner.Scan() {
			events := a.cfg.ParseLine(session.ID, scanner.Bytes())
			for _, ev := range events {
				if !ev.Type.Valid() {
					continue
				}
				if ev.SessionID == "" {
					ev.SessionID = session.ID
				}
				if ev.Timestamp.IsZero() {
					ev.Timestamp = time.Now().UTC()
				}
				if ev.Type.Terminal() {
					if terminalSent {
						continue
					}
					if sendTerminalEvent(runCtx, ch, ev) {
						terminalSent = true
						continue
					}
					aborted = true
					break
				}
				if terminalSent {
					continue
				}
				if !sendEvent(runCtx, ch, ev) {
					aborted = true
					break
				}
			}
			if aborted {
				break
			}
		}

		scanErr := scanner.Err()
		if aborted || scanErr != nil || runCtx.Err() != nil {
			kill()
		}
		waitErr := cmd.Wait()
		close(stopWatch)
		<-watchDone

		if terminalSent {
			return
		}

		if runCtx.Err() != nil {
			code := acp.CodeTimeout
			msg := "request canceled or timed out"
			if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
				msg = "request timed out"
			}
			sendTerminalEvent(runCtx, ch, acp.Event{
				Type:      acp.EventError,
				SessionID: session.ID,
				Timestamp: time.Now().UTC(),
				Error:     acp.NewError(code, msg, acp.ErrTimeout),
			})
			return
		}

		if scanErr != nil {
			sendTerminalEvent(runCtx, ch, acp.Event{
				Type:      acp.EventError,
				SessionID: session.ID,
				Timestamp: time.Now().UTC(),
				Error:     acp.NewError(acp.CodeInternal, fmt.Sprintf("stdout read error: %v", scanErr), scanErr),
			})
			return
		}

		if waitErr != nil {
			stderrStr := strings.TrimSpace(stderrBuf.String())
			acpErr := classifyProcessError(waitErr, stderrStr)
			if a.notReadyMarker(stderrStr) != "" {
				acpErr = acp.NewError(acp.CodeAdapterUnavailable, stderrStr, acp.ErrAdapterUnavailable)
			}
			sendTerminalEvent(runCtx, ch, acp.Event{
				Type:      acp.EventError,
				SessionID: session.ID,
				Timestamp: time.Now().UTC(),
				Error:     acpErr,
			})
			return
		}

		sendTerminalEvent(runCtx, ch, acp.Event{
			Type:      acp.EventSessionCompleted,
			SessionID: session.ID,
			Timestamp: time.Now().UTC(),
		})
	}()

	return ch, nil
}

func (a *CLIAdapter) Cancel(ctx context.Context, sessionID string) error {
	a.mu.Lock()
	st, ok := a.sessions[sessionID]
	closed := !ok && a.closed.has(sessionID)
	var cancel context.CancelFunc
	if ok {
		cancel = st.cancel
	}
	a.mu.Unlock()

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

func (a *CLIAdapter) CloseSession(ctx context.Context, sessionID string) error {
	a.mu.Lock()
	st, ok := a.sessions[sessionID]
	var cancel context.CancelFunc
	if ok {
		st.closed = true
		cancel = st.cancel
		st.cancel = nil
		delete(a.sessions, sessionID)
		if !st.ephemeral {
			a.closed.add(sessionID)
		}
	}
	a.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	return nil
}

func classifyProcessError(waitErr error, stderr string) *acp.Error {
	if looksLikeAuthError(stderr) {
		return acp.NewError(acp.CodeAuthFailed, stderr, acp.ErrAuthFailed)
	}
	msg := waitErr.Error()
	if stderr != "" {
		msg = fmt.Sprintf("%s: %s", waitErr.Error(), stderr)
	}
	return acp.NewError(acp.CodeInternal, msg, waitErr)
}

func firstNonEmptyLine(s string) string {
	for _, line := range strings.Split(s, "\n") {
		if t := strings.TrimSpace(line); t != "" {
			return t
		}
	}
	return ""
}

func cloneMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func resolveModel(session *acp.Session, req acp.Request) string {
	if strings.TrimSpace(req.Model) != "" {
		return strings.TrimSpace(req.Model)
	}
	if session != nil && strings.TrimSpace(session.Model) != "" {
		return strings.TrimSpace(session.Model)
	}
	return ""
}
