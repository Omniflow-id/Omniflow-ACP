package adapters

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

const acpProtocolVersion = 1

// ACPStdioOption configures an ACPStdioAdapter.
type ACPStdioOption func(*ACPStdioConfig)

// WithACPBinary overrides the executable name or path for an ACP stdio adapter.
func WithACPBinary(binary string) ACPStdioOption {
	return func(cfg *ACPStdioConfig) {
		if strings.TrimSpace(binary) != "" {
			cfg.Binary = binary
		}
	}
}

// WithACPArgs overrides the command-line arguments used to start the ACP stdio server.
func WithACPArgs(args ...string) ACPStdioOption {
	return func(cfg *ACPStdioConfig) {
		cfg.Args = append([]string(nil), args...)
	}
}

// ACPStdioConfig configures a reusable adapter for any Open-Standard Agent Client
// Protocol (ACP) JSON-RPC 2.0 stdio server.
type ACPStdioConfig struct {
	Name         string
	Binary       string
	AltBins      []string
	Args         []string
	AuthMethod   string
	ModelFlag    string
	Capabilities acp.Capabilities
	prepareChat  func(acp.SessionOptions) (*acpChatProcess, error)
}

// ACPStdioAdapter speaks standard Agent Client Protocol (JSON-RPC 2.0 over stdio)
// and translates it into the unified Omniflow pkg/acp.Adapter contract.
type ACPStdioAdapter struct {
	cfg ACPStdioConfig

	mu       sync.Mutex
	sessions map[string]*acpStdioSession
	closed   closedSessionSet
}

// NewACPStdioAdapter builds an adapter for any ACP JSON-RPC 2.0 stdio server.
func NewACPStdioAdapter(cfg ACPStdioConfig) *ACPStdioAdapter {
	cfg.Capabilities.Transport = acp.TransportACPStdio
	cfg.Capabilities.SupportsChatOnly = cfg.prepareChat != nil
	if !cfg.Capabilities.SupportsStreaming {
		cfg.Capabilities.SupportsStreaming = true
	}
	return &ACPStdioAdapter{
		cfg:      cfg,
		sessions: make(map[string]*acpStdioSession),
	}
}

func (a *ACPStdioAdapter) Name() string {
	return a.cfg.Name
}

func (a *ACPStdioAdapter) Capabilities() acp.Capabilities {
	return a.cfg.Capabilities
}

func (a *ACPStdioAdapter) resolveBinary() (string, error) {
	candidates := append([]string{a.cfg.Binary}, a.cfg.AltBins...)
	for _, b := range candidates {
		if strings.TrimSpace(b) == "" {
			continue
		}
		if p, err := exec.LookPath(b); err == nil {
			return p, nil
		}
	}
	return "", fmt.Errorf("binary %q not found in PATH", a.cfg.Binary)
}

func (a *ACPStdioAdapter) Doctor(ctx context.Context) acp.HealthStatus {
	path, err := a.resolveBinary()
	if err != nil {
		return acp.HealthStatus{
			Adapter:   a.cfg.Name,
			Available: false,
			Message:   err.Error(),
			Error:     acp.NewError(acp.CodeAdapterUnavailable, fmt.Sprintf("binary %q not found", a.cfg.Binary), acp.ErrAdapterUnavailable),
		}
	}

	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	proc, err := startACPProcess(probeCtx, path, a.cfg.Args, "", nil)
	if err != nil {
		return acp.HealthStatus{
			Adapter:    a.cfg.Name,
			Available:  false,
			BinaryPath: path,
			Message:    fmt.Sprintf("failed to start ACP stdio server: %v", err),
			Error:      acp.NewError(acp.CodeAdapterUnavailable, err.Error(), acp.ErrAdapterUnavailable),
		}
	}
	defer proc.close()

	initRes, err := proc.initialize(probeCtx)
	if err != nil {
		acpErr := mapACPDoctorError(probeCtx, err)
		return acp.HealthStatus{
			Adapter:    a.cfg.Name,
			Available:  false,
			BinaryPath: path,
			Message:    fmt.Sprintf("initialize handshake failed: %v", err),
			Error:      acpErr,
		}
	}

	version := fmt.Sprintf("ACP v%d", initRes.ProtocolVersion)
	if initRes.AgentInfo.Name != "" || initRes.AgentInfo.Version != "" {
		version = strings.TrimSpace(fmt.Sprintf("%s %s (ACP v%d)", initRes.AgentInfo.Name, initRes.AgentInfo.Version, initRes.ProtocolVersion))
	}

	return acp.HealthStatus{
		Adapter:    a.cfg.Name,
		Available:  true,
		BinaryPath: path,
		Version:    version,
		Message:    "ready (ACP JSON-RPC 2.0 stdio)",
	}
}

func (a *ACPStdioAdapter) InitSession(ctx context.Context, opts acp.SessionOptions) (*acp.Session, error) {
	if err := acp.ValidateSessionOptions(a.cfg.Capabilities, opts); err != nil {
		return nil, err
	}

	path, err := a.resolveBinary()
	if err != nil {
		return nil, acp.NewError(
			acp.CodeAdapterUnavailable,
			err.Error(),
			acp.ErrAdapterUnavailable,
		)
	}

	cwd := strings.TrimSpace(opts.WorkDir)
	if cwd == "" {
		if wd, wdErr := os.Getwd(); wdErr == nil {
			cwd = wd
		}
	} else if abs, absErr := filepath.Abs(cwd); absErr == nil {
		cwd = abs
	}

	args := append([]string(nil), a.cfg.Args...)
	if strings.TrimSpace(opts.Model) != "" && strings.TrimSpace(a.cfg.ModelFlag) != "" {
		args = append(args, a.cfg.ModelFlag, strings.TrimSpace(opts.Model))
	}

	env := opts.Env
	var chat *acpChatProcess
	if len(opts.ChatMessages) > 0 {
		if a.cfg.prepareChat == nil || opts.SessionID != "" || len(opts.MCPServers) > 0 {
			return nil, acp.NewError(acp.CodeUnsupportedCapability, "adapter cannot start this chat-only session", acp.ErrUnsupportedCapability)
		}
		chat, err = a.cfg.prepareChat(opts)
		if err != nil {
			return nil, err
		}
		args = append(chat.args, args...)
		env = chat.env
	}
	proc, err := startACPProcess(ctx, path, args, cwd, env)
	if err != nil {
		if chat != nil {
			chat.cleanup()
		}
		return nil, acp.NewError(acp.CodeAdapterUnavailable, fmt.Sprintf("failed to start %s: %v", a.cfg.Binary, err), acp.ErrAdapterUnavailable)
	}
	if chat != nil {
		proc.cleanup = chat.cleanup
	}

	initRes, err := proc.initialize(ctx)
	if err != nil {
		proc.close()
		return nil, mapACPInitError(err)
	}

	if strings.TrimSpace(a.cfg.AuthMethod) != "" {
		if _, err := proc.call(ctx, "authenticate", map[string]any{
			"methodId": a.cfg.AuthMethod,
		}); err != nil {
			proc.close()
			return nil, mapACPInitError(err)
		}
	}

	mcpServers := serializeMCPServers(opts.MCPServers)
	var (
		sessionID  string
		sessionRaw json.RawMessage
	)
	resumed := strings.TrimSpace(opts.SessionID) != ""
	if resumed {
		sessionID = strings.TrimSpace(opts.SessionID)
		method := "session/load"
		if !initRes.AgentCapabilities.LoadSession && initRes.AgentCapabilities.SessionCapabilities.Resume != nil {
			method = "session/resume"
		} else {
			proc.setLoading(true)
		}
		sessionRaw, err = proc.call(ctx, method, map[string]any{
			"sessionId":  sessionID,
			"cwd":        cwd,
			"mcpServers": mcpServers,
		})
		proc.setLoading(false)
		if err != nil {
			proc.close()
			return nil, mapACPInitError(err)
		}
	} else {
		rawRes, callErr := proc.call(ctx, "session/new", map[string]any{
			"cwd":        cwd,
			"mcpServers": mcpServers,
		})
		if callErr != nil {
			proc.close()
			return nil, mapACPInitError(callErr)
		}
		sessionRaw = rawRes
		var newRes struct {
			SessionID string `json:"sessionId"`
		}
		if err := json.Unmarshal(rawRes, &newRes); err != nil || strings.TrimSpace(newRes.SessionID) == "" {
			proc.close()
			return nil, acp.NewError(acp.CodeInternal, "ACP server returned empty sessionId from session/new", err)
		}
		sessionID = newRes.SessionID
	}

	if chat != nil {
		if err := chat.verify(); err != nil {
			proc.close()
			return nil, err
		}
	}
	models, cfgOptID, cfgValues := parseSessionModels(sessionRaw)
	if strings.TrimSpace(opts.Model) != "" && strings.TrimSpace(a.cfg.ModelFlag) == "" {
		_ = proc.applyModel(ctx, sessionID, strings.TrimSpace(opts.Model), cfgOptID, cfgValues)
	}

	sess := &acp.Session{
		ID:        sessionID,
		Adapter:   a.cfg.Name,
		Resumed:   resumed,
		WorkDir:   cwd,
		Model:     opts.Model,
		CreatedAt: time.Now().UTC(),
		Metadata:  cloneMap(opts.Metadata),
	}

	a.mu.Lock()
	a.closed.remove(sessionID)
	a.sessions[sessionID] = &acpStdioSession{
		session:   sess,
		ephemeral: opts.Ephemeral,
		chatOnly:  chat != nil,
		proc:      proc,
		models:    models,
		cfgOptID:  cfgOptID,
		cfgValues: cfgValues,
	}
	a.mu.Unlock()

	return sess, nil
}

// ListModels implements acp.ModelLister by probing an ephemeral ACP session.
func (a *ACPStdioAdapter) ListModels(ctx context.Context) ([]acp.ModelInfo, error) {
	probeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	sess, err := a.InitSession(probeCtx, acp.SessionOptions{Ephemeral: true})
	if err != nil {
		return nil, err
	}
	a.mu.Lock()
	var out []acp.ModelInfo
	if st, ok := a.sessions[sess.ID]; ok {
		out = append([]acp.ModelInfo(nil), st.models...)
	}
	a.mu.Unlock()
	_ = a.CloseSession(context.Background(), sess.ID)
	return out, nil
}

func (a *ACPStdioAdapter) SendPrompt(ctx context.Context, session *acp.Session, req acp.Request) (<-chan acp.Event, error) {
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
	if st.closed || st.proc == nil {
		a.mu.Unlock()
		return nil, acp.NewError(acp.CodeSessionClosed, "session is already closed", acp.ErrSessionClosed)
	}
	if st.inFlight {
		a.mu.Unlock()
		return nil, acp.NewError(acp.CodeInvalidRequest, "session already has an active prompt in flight", acp.ErrInvalidRequest)
	}
	proc := st.proc
	cfgOptID := st.cfgOptID
	cfgValues := st.cfgValues
	chatOnly := st.chatOnly
	runCtx, cancel := context.WithCancel(ctx)
	st.cancel = cancel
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

	promptRequest := req
	if chatOnly {
		// The mod supplies the chat messages. A fixed prompt bypasses slash-command parsing.
		promptRequest = acp.Request{Prompt: "Reply to the current chat."}
	}
	promptBlocks, err := buildACPPromptBlocks(promptRequest)
	if err != nil {
		cancel()
		releaseTurn()
		return nil, acp.NewError(acp.CodeInvalidRequest, err.Error(), acp.ErrInvalidRequest)
	}

	ch := make(chan acp.Event, 32)

	// Attach active event sink and permission policy for this turn.
	proc.setTurnHandler(runCtx, session.ID, req, ch)

	go func() {
		defer close(ch)
		defer releaseTurn()
		defer proc.clearTurnHandler()
		defer cancel()

		if m := strings.TrimSpace(req.Model); m != "" && strings.TrimSpace(a.cfg.ModelFlag) == "" {
			_ = proc.applyModel(runCtx, session.ID, m, cfgOptID, cfgValues)
		}

		params := map[string]any{
			"sessionId": session.ID,
			"prompt":    promptBlocks,
		}

		// Watch for context cancellation and send ACP session/cancel notification.
		done := make(chan struct{})
		cancelDone := make(chan struct{})
		go func() {
			defer close(cancelDone)
			select {
			case <-runCtx.Done():
				_ = proc.notify("session/cancel", map[string]any{
					"sessionId": session.ID,
				})
				proc.cancelPending()
			case <-done:
			}
		}()

		rawResp, err := proc.call(runCtx, "session/prompt", params)
		close(done)
		<-cancelDone

		if runCtx.Err() != nil {
			sendTerminalEvent(runCtx, ch, acp.Event{
				Type:      acp.EventError,
				SessionID: session.ID,
				Timestamp: time.Now().UTC(),
				Error:     acp.NewError(acp.CodeTimeout, "ACP prompt canceled or timed out", acp.ErrTimeout),
			})
			return
		}

		if err != nil {
			sendTerminalEvent(runCtx, ch, acp.Event{
				Type:      acp.EventError,
				SessionID: session.ID,
				Timestamp: time.Now().UTC(),
				Error:     mapACPInitError(err),
			})
			return
		}

		usage := parsePromptUsage(rawResp)
		if usage == nil {
			usage = proc.lastUsage()
		}
		sendTerminalEvent(runCtx, ch, acp.Event{
			Type:      acp.EventSessionCompleted,
			SessionID: session.ID,
			Timestamp: time.Now().UTC(),
			Usage:     usage,
		})
	}()

	return ch, nil
}

func (a *ACPStdioAdapter) Cancel(ctx context.Context, sessionID string) error {
	a.mu.Lock()
	st, ok := a.sessions[sessionID]
	closed := !ok && a.closed.has(sessionID)
	var cancel context.CancelFunc
	var proc *acpProcess
	if ok {
		cancel = st.cancel
		proc = st.proc
	}
	a.mu.Unlock()

	if !ok {
		if closed {
			return acp.NewError(acp.CodeSessionClosed, "session is already closed", acp.ErrSessionClosed)
		}
		return acp.NewError(acp.CodeSessionNotFound, fmt.Sprintf("session %q not found", sessionID), acp.ErrSessionNotFound)
	}
	if proc != nil {
		_ = proc.notify("session/cancel", map[string]any{"sessionId": sessionID})
	}
	if cancel != nil {
		cancel()
	}
	return nil
}

func (a *ACPStdioAdapter) CloseSession(ctx context.Context, sessionID string) error {
	a.mu.Lock()
	st, ok := a.sessions[sessionID]
	var cancel context.CancelFunc
	var proc *acpProcess
	if ok {
		st.closed = true
		cancel = st.cancel
		st.cancel = nil
		proc = st.proc
		st.proc = nil
		delete(a.sessions, sessionID)
		if !st.ephemeral {
			a.closed.add(sessionID)
		}
	}
	a.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if proc != nil {
		proc.close()
	}
	return nil
}

type acpStdioSession struct {
	session   *acp.Session
	ephemeral bool
	chatOnly  bool
	proc      *acpProcess
	cancel    context.CancelFunc
	inFlight  bool
	closed    bool
	models    []acp.ModelInfo
	cfgOptID  string
	cfgValues map[string]bool
}

// --- JSON-RPC 2.0 Stdio Process Transport ---

type rpcMessage struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *rpcError) Error() string {
	return fmt.Sprintf("jsonrpc error %d: %s", e.Code, e.Message)
}

type acpInitializeResult struct {
	ProtocolVersion   int `json:"protocolVersion"`
	AgentCapabilities struct {
		LoadSession         bool `json:"loadSession"`
		SessionCapabilities struct {
			Resume *struct{} `json:"resume"`
		} `json:"sessionCapabilities"`
	} `json:"agentCapabilities"`
	AgentInfo struct {
		Name    string `json:"name"`
		Version string `json:"version"`
	} `json:"agentInfo"`
}

type rpcResponse struct {
	result json.RawMessage
	err    error
}

type acpProcess struct {
	cmd       *exec.Cmd
	stdin     io.WriteCloser
	stderrBuf boundedBuffer

	ctx    context.Context
	cancel context.CancelFunc

	writeMu sync.Mutex
	nextID  atomic.Int64

	pendingMu  sync.Mutex
	pending    map[string]chan rpcResponse
	readExited bool
	readErr    error

	turnMu    sync.RWMutex
	sessionID string
	turnCtx   context.Context
	req       acp.Request
	events    chan<- acp.Event
	loading   bool
	usage     *acp.Usage

	reqWG      sync.WaitGroup
	closedOnce sync.Once
	readDone   chan struct{}
	cleanup    func()
}

func startACPProcess(ctx context.Context, binPath string, args []string, workDir string, env map[string]string) (*acpProcess, error) {
	prog, cmdArgs := resolvePlatformCommand(binPath, args)
	cmd := exec.Command(prog, cmdArgs...)
	configureProcessGroup(cmd)
	if workDir != "" {
		cmd.Dir = workDir
	}
	if len(env) > 0 {
		fullEnv := os.Environ()
		for k, v := range env {
			fullEnv = append(fullEnv, fmt.Sprintf("%s=%s", k, v))
		}
		cmd.Env = fullEnv
	}

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, err
	}

	procCtx, procCancel := context.WithCancel(context.Background())
	p := &acpProcess{
		cmd:      cmd,
		stdin:    stdin,
		ctx:      procCtx,
		cancel:   procCancel,
		pending:  make(map[string]chan rpcResponse),
		readDone: make(chan struct{}),
	}
	cmd.Stderr = &p.stderrBuf

	if err := cmd.Start(); err != nil {
		procCancel()
		_ = stdin.Close()
		return nil, err
	}

	go p.readLoop(stdout)
	return p, nil
}

func (p *acpProcess) initialize(ctx context.Context) (*acpInitializeResult, error) {
	raw, err := p.call(ctx, "initialize", map[string]any{
		"protocolVersion": acpProtocolVersion,
		"clientCapabilities": map[string]any{
			"fs": map[string]any{
				"readTextFile":  false,
				"writeTextFile": false,
			},
			"terminal": false,
		},
		"clientInfo": map[string]any{
			"name":    "omniflow-acp",
			"version": "0.2.0",
		},
	})
	if err != nil {
		return nil, err
	}
	var res acpInitializeResult
	if err := json.Unmarshal(raw, &res); err != nil {
		return nil, err
	}
	return &res, nil
}

func (p *acpProcess) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	idNum := p.nextID.Add(1)
	idKey := fmt.Sprintf("%d", idNum)
	respCh := make(chan rpcResponse, 1)

	p.pendingMu.Lock()
	if p.readExited {
		err := p.readErr
		p.pendingMu.Unlock()
		return nil, err
	}
	p.pending[idKey] = respCh
	p.pendingMu.Unlock()

	defer func() {
		p.pendingMu.Lock()
		delete(p.pending, idKey)
		p.pendingMu.Unlock()
	}()

	payload := map[string]any{
		"jsonrpc": "2.0",
		"id":      idNum,
		"method":  method,
		"params":  params,
	}
	if err := p.writeJSON(payload); err != nil {
		return nil, err
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case resp := <-respCh:
		return resp.result, resp.err
	}
}

func (p *acpProcess) notify(method string, params any) error {
	return p.writeJSON(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  params,
	})
}

func (p *acpProcess) writeJSON(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	_, err = p.stdin.Write(b)
	return err
}

func (p *acpProcess) setTurnHandler(ctx context.Context, sessionID string, req acp.Request, ch chan<- acp.Event) {
	p.turnMu.Lock()
	p.sessionID = sessionID
	p.turnCtx = ctx
	p.req = req
	p.events = ch
	p.usage = nil
	p.turnMu.Unlock()
}

func (p *acpProcess) setLoading(loading bool) {
	p.turnMu.Lock()
	p.loading = loading
	p.turnMu.Unlock()
}

func (p *acpProcess) lastUsage() *acp.Usage {
	p.turnMu.RLock()
	defer p.turnMu.RUnlock()
	if p.usage == nil {
		return nil
	}
	u := *p.usage
	return &u
}

func (p *acpProcess) applyModel(ctx context.Context, sessionID, model, cfgOptID string, cfgValues map[string]bool) error {
	if cfgOptID != "" && cfgValues[model] {
		_, err := p.call(ctx, "session/set_config_option", map[string]any{
			"sessionId": sessionID,
			"configId":  cfgOptID,
			"value":     model,
		})
		return err
	}
	_, err := p.call(ctx, "session/set_model", map[string]any{
		"sessionId": sessionID,
		"modelId":   model,
	})
	return err
}

func (p *acpProcess) clearTurnHandler() {
	p.turnMu.Lock()
	p.events = nil
	p.turnCtx = nil
	p.turnMu.Unlock()
}

func (p *acpProcess) emitEvent(ev acp.Event) {
	p.emitEventForTurn(nil, ev)
}

func (p *acpProcess) emitEventForTurn(expectedCtx context.Context, ev acp.Event) {
	p.turnMu.RLock()
	defer p.turnMu.RUnlock()
	if p.events == nil || p.turnCtx == nil {
		return
	}
	if expectedCtx != nil && p.turnCtx != expectedCtx {
		return
	}
	if p.turnCtx.Err() != nil || p.ctx.Err() != nil {
		return
	}
	if ev.SessionID == "" {
		ev.SessionID = p.sessionID
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	select {
	case p.events <- ev:
	case <-p.turnCtx.Done():
	case <-p.ctx.Done():
	}
}

func (p *acpProcess) readLoop(stdout io.Reader) {
	defer close(p.readDone)
	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 || line[0] != '{' {
			continue
		}
		var msg rpcMessage
		if err := json.Unmarshal(line, &msg); err != nil {
			continue
		}

		// Response to a client->server request
		if msg.Method == "" && len(msg.ID) > 0 {
			idKey := normalizeRPCID(msg.ID)
			p.pendingMu.Lock()
			ch, ok := p.pending[idKey]
			delete(p.pending, idKey)
			p.pendingMu.Unlock()
			if ok {
				resp := rpcResponse{result: msg.Result}
				if msg.Error != nil {
					resp = rpcResponse{err: msg.Error}
				}
				select {
				case ch <- resp:
				default:
				}
			}
			continue
		}

		// Server->client request (requires JSON-RPC response)
		if msg.Method != "" && len(msg.ID) > 0 {
			rawCopy := append([]byte(nil), line...)
			p.turnMu.RLock()
			turnCtx := p.turnCtx
			req := p.req
			sessionID := p.sessionID
			p.turnMu.RUnlock()
			p.reqWG.Add(1)
			go func(m rpcMessage, raw []byte, tCtx context.Context, r acp.Request, sID string) {
				defer p.reqWG.Done()
				p.handleServerRequest(m, raw, tCtx, r, sID)
			}(msg, rawCopy, turnCtx, req, sessionID)
			continue
		}

		// Server->client notification
		if msg.Method == "session/update" {
			p.handleSessionUpdate(msg.Params, line)
		}
	}

	// Unblock any pending RPC calls if the server exited or scanner failed.
	scanErr := scanner.Err()
	stderrStr := strings.TrimSpace(p.stderrBuf.String())
	eofErr := io.EOF
	if scanErr != nil {
		if stderrStr != "" {
			eofErr = fmt.Errorf("ACP stdio read error: %w (stderr: %s)", scanErr, stderrStr)
		} else {
			eofErr = fmt.Errorf("ACP stdio read error: %w", scanErr)
		}
	} else if stderrStr != "" {
		eofErr = fmt.Errorf("ACP server closed stream: %s", stderrStr)
	}
	p.pendingMu.Lock()
	p.readExited = true
	p.readErr = eofErr
	for id, ch := range p.pending {
		select {
		case ch <- rpcResponse{err: eofErr}:
		default:
		}
		delete(p.pending, id)
	}
	p.pendingMu.Unlock()
}

func (p *acpProcess) handleSessionUpdate(paramsRaw json.RawMessage, rawLine []byte) {
	p.turnMu.RLock()
	loading := p.loading
	p.turnMu.RUnlock()
	if loading {
		return
	}

	var params struct {
		SessionID string          `json:"sessionId"`
		Update    json.RawMessage `json:"update"`
	}
	if err := json.Unmarshal(paramsRaw, &params); err != nil || len(params.Update) == 0 {
		return
	}

	var upd map[string]any
	if err := json.Unmarshal(params.Update, &upd); err != nil {
		return
	}

	rawCopy := make(json.RawMessage, len(rawLine))
	copy(rawCopy, rawLine)

	kind, _ := upd["sessionUpdate"].(string)
	switch kind {
	case "usage_update":
		if u := parseUsageObject(upd); u != nil {
			p.turnMu.Lock()
			p.usage = u
			p.turnMu.Unlock()
		}
	case "agent_message_chunk", "message_chunk":
		if content, ok := upd["content"].(map[string]any); ok {
			if text, _ := content["text"].(string); text != "" {
				p.emitEvent(acp.Event{
					Type:      acp.EventMessageDelta,
					SessionID: params.SessionID,
					Timestamp: time.Now().UTC(),
					Text:      text,
					Raw:       rawCopy,
				})
			}
		}
	case "tool_call", "tool_call_update":
		name := extractString(upd, "title", "name", "kind")
		if name == "" {
			name = "tool"
		}
		var argsRaw json.RawMessage
		if rawInput, ok := upd["rawInput"]; ok {
			if b, err := json.Marshal(rawInput); err == nil {
				argsRaw = b
			}
		}
		p.emitEvent(acp.Event{
			Type:      acp.EventToolCall,
			SessionID: params.SessionID,
			Timestamp: time.Now().UTC(),
			ToolCall: &acp.ToolCallPayload{
				ID:        extractString(upd, "toolCallId", "id"),
				Name:      name,
				Arguments: argsRaw,
			},
			Raw: rawCopy,
		})
	}
}

type acpPermissionOption struct {
	OptionID string `json:"optionId"`
	Name     string `json:"name"`
	Kind     string `json:"kind"`
}

func (p *acpProcess) handleServerRequest(msg rpcMessage, rawLine []byte, turnCtx context.Context, req acp.Request, sessionID string) {
	if msg.Method != "session/request_permission" {
		if p.ctx.Err() == nil {
			_ = p.writeJSON(map[string]any{
				"jsonrpc": "2.0",
				"id":      json.RawMessage(msg.ID),
				"error": map[string]any{
					"code":    -32601,
					"message": fmt.Sprintf("method %q not supported by client", msg.Method),
				},
			})
		}
		return
	}

	var permParams struct {
		SessionID string `json:"sessionId"`
		ToolCall  struct {
			ToolCallID string          `json:"toolCallId"`
			Title      string          `json:"title"`
			Kind       string          `json:"kind"`
			RawInput   json.RawMessage `json:"rawInput"`
		} `json:"toolCall"`
		Options []acpPermissionOption `json:"options"`
	}
	_ = json.Unmarshal(msg.Params, &permParams)

	toolName := permParams.ToolCall.Title
	if toolName == "" {
		toolName = permParams.ToolCall.Kind
	}
	if toolName == "" {
		toolName = "tool"
	}

	payload := acp.ToolCallPayload{
		ID:        permParams.ToolCall.ToolCallID,
		Name:      toolName,
		Arguments: permParams.ToolCall.RawInput,
		Reason:    "ACP server requested tool permission",
	}

	evSessionID := permParams.SessionID
	if evSessionID == "" {
		evSessionID = sessionID
	}

	p.emitEventForTurn(turnCtx, acp.Event{
		Type:      acp.EventToolApprovalRequired,
		SessionID: evSessionID,
		Timestamp: time.Now().UTC(),
		ToolCall:  &payload,
		Raw:       json.RawMessage(rawLine),
	})

	approvalCtx := turnCtx
	if approvalCtx == nil {
		approvalCtx = p.ctx
	} else {
		var cancelApproval context.CancelFunc
		approvalCtx, cancelApproval = context.WithCancel(turnCtx)
		stop := context.AfterFunc(p.ctx, cancelApproval)
		defer func() {
			stop()
			cancelApproval()
		}()
	}

	decision := acp.ApprovalDeny
	if req.PermissionMode == acp.PermissionModeAuto {
		decision = acp.ApprovalAllowOnce
	} else if req.ApprovalHandler != nil && approvalCtx.Err() == nil {
		decision = req.ApprovalHandler(approvalCtx, payload)
	}

	var outcome map[string]any
	if approvalCtx.Err() == nil {
		if selectedID := pickPermissionOption(permParams.Options, decision); selectedID != "" {
			outcome = map[string]any{
				"outcome":  "selected",
				"optionId": selectedID,
			}
		}
	}
	if outcome == nil {
		outcome = map[string]any{"outcome": "cancelled"}
	}

	if p.ctx.Err() != nil {
		return
	}
	_ = p.writeJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      json.RawMessage(msg.ID),
		"result": map[string]any{
			"outcome": outcome,
		},
	})
}

func pickPermissionOption(options []acpPermissionOption, decision acp.ApprovalDecision) string {
	var preferred, fallback, prefix string
	switch decision {
	case acp.ApprovalAllowOnce:
		preferred, fallback, prefix = "allow_once", "allow_always", "allow"
	case acp.ApprovalAllowAlways:
		preferred, fallback, prefix = "allow_always", "allow_once", "allow"
	case acp.ApprovalDeny:
		preferred, fallback, prefix = "reject_once", "reject_always", "reject"
	default:
		return ""
	}
	for _, opt := range options {
		if opt.Kind == preferred && opt.OptionID != "" {
			return opt.OptionID
		}
	}
	for _, opt := range options {
		if opt.Kind == fallback && opt.OptionID != "" {
			return opt.OptionID
		}
	}
	for _, opt := range options {
		if strings.HasPrefix(opt.Kind, prefix) && opt.OptionID != "" {
			return opt.OptionID
		}
	}
	return ""
}

func (p *acpProcess) cancelPending() {
	p.pendingMu.Lock()
	for id, ch := range p.pending {
		select {
		case ch <- rpcResponse{err: context.Canceled}:
		default:
		}
		delete(p.pending, id)
	}
	p.pendingMu.Unlock()
}

func (p *acpProcess) close() {
	p.closedOnce.Do(func() {
		if p.cleanup != nil {
			defer p.cleanup()
		}
		p.cancel()
		p.cancelPending()
		killProcessGroup(p.cmd)
		_ = p.stdin.Close()
		_ = p.cmd.Wait()
		<-p.readDone
		p.reqWG.Wait()
	})
}

func normalizeRPCID(raw json.RawMessage) string {
	s := strings.TrimSpace(string(raw))
	return strings.Trim(s, `"`)
}

func mapACPDoctorError(ctx context.Context, err error) *acp.Error {
	if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return acp.NewError(acp.CodeTimeout, fmt.Sprintf("initialize handshake failed: %v", err), acp.ErrTimeout)
	}
	if looksLikeAuthError(err.Error()) {
		return acp.NewError(acp.CodeAuthFailed, fmt.Sprintf("initialize handshake failed: %v", err), acp.ErrAuthFailed)
	}
	return acp.NewError(acp.CodeAdapterUnavailable, fmt.Sprintf("initialize handshake failed: %v", err), acp.ErrAdapterUnavailable)
}

func mapACPInitError(err error) *acp.Error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return acp.NewError(acp.CodeTimeout, err.Error(), acp.ErrTimeout)
	}
	if looksLikeAuthError(err.Error()) {
		return acp.NewError(acp.CodeAuthFailed, err.Error(), acp.ErrAuthFailed)
	}
	return acp.NewError(acp.CodeInternal, err.Error(), err)
}
