// Package mcpserver exposes an acp.Registry as a Model Context Protocol (MCP)
// server speaking newline-delimited JSON-RPC 2.0 over stdio using only the Go
// standard library.
package mcpserver

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

// MCP protocol version implemented by this server.
const ProtocolVersion = "2024-11-05"

// Server is a stdio MCP server that translates MCP tool calls into ACP adapter
// operations against a shared acp.Registry.
type Server struct {
	reg     *acp.Registry
	in      io.Reader
	out     io.Writer
	errOut  io.Writer
	logger  *log.Logger
	name    string
	version string

	writeMu sync.Mutex
}

// Option configures a Server.
type Option func(*Server)

// WithInput overrides the JSON-RPC input stream (default os.Stdin).
func WithInput(r io.Reader) Option {
	return func(s *Server) {
		if r != nil {
			s.in = r
		}
	}
}

// WithOutput overrides the JSON-RPC output stream (default os.Stdout).
func WithOutput(w io.Writer) Option {
	return func(s *Server) {
		if w != nil {
			s.out = w
		}
	}
}

// WithErrorOutput overrides the diagnostic log stream (default os.Stderr).
func WithErrorOutput(w io.Writer) Option {
	return func(s *Server) {
		if w != nil {
			s.errOut = w
		}
	}
}

// WithName sets the serverInfo.name reported during initialize.
func WithName(name string) Option {
	return func(s *Server) {
		if name != "" {
			s.name = name
		}
	}
}

// WithVersion sets the serverInfo.version reported during initialize.
func WithVersion(version string) Option {
	return func(s *Server) {
		if version != "" {
			s.version = version
		}
	}
}

// New constructs an MCP server over reg.
func New(reg *acp.Registry, opts ...Option) *Server {
	s := &Server{
		reg:     reg,
		in:      os.Stdin,
		out:     os.Stdout,
		errOut:  os.Stderr,
		name:    "omniflow-acp",
		version: "0.1.0",
	}
	for _, opt := range opts {
		opt(s)
	}
	if s.logger == nil {
		s.logger = log.New(s.errOut, "mcp: ", log.LstdFlags)
	}
	return s
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

// Standard JSON-RPC 2.0 error codes.
const (
	codeParseError     = -32700
	codeInvalidRequest = -32600
	codeMethodNotFound = -32601
	codeInvalidParams  = -32602
	codeInternalError  = -32603
)

// Serve reads newline-delimited JSON-RPC messages from the configured input
// stream until EOF or context cancellation. Diagnostic output never touches the
// JSON-RPC output stream.
func (s *Server) Serve(ctx context.Context) error {
	dec := json.NewDecoder(bufio.NewReader(s.in))
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			if err == io.EOF {
				return nil
			}
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			// Attempt a best-effort parse error reply, then stop: the stream
			// position is unknown after a decode failure.
			_ = s.writeMessage(rpcResponse{
				JSONRPC: "2.0",
				Error:   &rpcError{Code: codeParseError, Message: "parse error: " + err.Error()},
			})
			return err
		}

		var req rpcRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			_ = s.writeMessage(rpcResponse{
				JSONRPC: "2.0",
				Error:   &rpcError{Code: codeParseError, Message: "parse error: " + err.Error()},
			})
			continue
		}

		// Ignore client responses to server-originated requests (none today).
		if req.Method == "" {
			continue
		}

		if isNotification(req) {
			s.handleNotification(req)
			continue
		}

		result, rpcErr := s.handle(ctx, req)
		resp := rpcResponse{JSONRPC: "2.0", ID: req.ID}
		if rpcErr != nil {
			resp.Error = rpcErr
		} else {
			resp.Result = result
		}
		if err := s.writeMessage(resp); err != nil {
			return err
		}
	}
}

func isNotification(req rpcRequest) bool {
	if len(req.ID) == 0 {
		return true
	}
	return string(req.ID) == "null"
}

func (s *Server) handleNotification(req rpcRequest) {
	switch req.Method {
	case "notifications/initialized", "initialized":
		// No response is expected for notifications.
	default:
		s.logger.Printf("ignoring notification %q", req.Method)
	}
}

func (s *Server) handle(ctx context.Context, req rpcRequest) (any, *rpcError) {
	switch req.Method {
	case "initialize":
		return s.initializeResult(), nil
	case "ping":
		return map[string]any{}, nil
	case "tools/list":
		return s.toolsListResult(), nil
	case "tools/call":
		return s.handleToolsCall(ctx, req.Params)
	default:
		return nil, &rpcError{
			Code:    codeMethodNotFound,
			Message: fmt.Sprintf("method %q not found", req.Method),
		}
	}
}

func (s *Server) initializeResult() map[string]any {
	return map[string]any{
		"protocolVersion": ProtocolVersion,
		"capabilities": map[string]any{
			"tools": map[string]any{"listChanged": false},
		},
		"serverInfo": map[string]any{
			"name":    s.name,
			"version": s.version,
		},
	}
}

func (s *Server) writeMessage(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	b = append(b, '\n')

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if _, err := s.out.Write(b); err != nil {
		return err
	}
	if f, ok := s.out.(interface{ Flush() error }); ok {
		return f.Flush()
	}
	return nil
}

// toolDef describes a single MCP tool and its JSON input schema.
type toolDef struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
}

func (s *Server) tools() []toolDef {
	return []toolDef{
		{
			Name:        "acp_adapters",
			Description: "List all registered ACP adapters with their declared capabilities.",
			InputSchema: map[string]any{
				"type":       "object",
				"properties": map[string]any{},
			},
		},
		{
			Name:        "acp_doctor",
			Description: "Run local readiness checks (Doctor) across registered ACP adapters.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"available_only": map[string]any{
						"type":        "boolean",
						"description": "Return only adapters available on this machine.",
					},
				},
			},
		},
		{
			Name:        "acp_run",
			Description: "Run a single prompt against one ACP adapter and return the aggregated text, usage, and session ID.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"adapter", "prompt"},
				"properties": map[string]any{
					"adapter":     map[string]any{"type": "string", "description": "Registered adapter name."},
					"prompt":      map[string]any{"type": "string", "description": "Prompt text to send."},
					"work_dir":    map[string]any{"type": "string", "description": "Working directory for the session."},
					"model":       map[string]any{"type": "string", "description": "Model override."},
					"yolo":        map[string]any{"type": "boolean", "description": "Auto-approve tool calls (PermissionModeAuto)."},
					"timeout_sec": map[string]any{"type": "integer", "description": "Per-run timeout in seconds."},
				},
			},
		},
		{
			Name:        "acp_compare",
			Description: "Run the same prompt against multiple ACP adapters in parallel and return per-adapter results and durations.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"adapters", "prompt"},
				"properties": map[string]any{
					"adapters":    map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Adapter names to compare."},
					"prompt":      map[string]any{"type": "string", "description": "Prompt text to send to every adapter."},
					"work_dir":    map[string]any{"type": "string", "description": "Working directory for each session."},
					"yolo":        map[string]any{"type": "boolean", "description": "Auto-approve tool calls (PermissionModeAuto)."},
					"timeout_sec": map[string]any{"type": "integer", "description": "Per-adapter timeout in seconds."},
				},
			},
		},
	}
}

func (s *Server) toolsListResult() map[string]any {
	return map[string]any{"tools": s.tools()}
}

type toolContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type toolCallResult struct {
	Content []toolContent `json:"content"`
	IsError bool          `json:"isError,omitempty"`
}

func (s *Server) handleToolsCall(ctx context.Context, params json.RawMessage) (any, *rpcError) {
	var call struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	}
	if len(params) > 0 {
		if err := json.Unmarshal(params, &call); err != nil {
			return nil, &rpcError{Code: codeInvalidParams, Message: "invalid tools/call params: " + err.Error()}
		}
	}
	if call.Name == "" {
		return nil, &rpcError{Code: codeInvalidParams, Message: "tools/call requires a tool name"}
	}

	switch call.Name {
	case "acp_adapters":
		return s.callAdapters()
	case "acp_doctor":
		return s.callDoctor(ctx, call.Arguments)
	case "acp_run":
		return s.callRun(ctx, call.Arguments)
	case "acp_compare":
		return s.callCompare(ctx, call.Arguments)
	default:
		return nil, &rpcError{Code: codeInvalidParams, Message: fmt.Sprintf("unknown tool %q", call.Name)}
	}
}

func (s *Server) callAdapters() (any, *rpcError) {
	infos := s.reg.List()
	return jsonToolResult(infos, false)
}

type doctorArgs struct {
	AvailableOnly bool `json:"available_only"`
}

func (s *Server) callDoctor(ctx context.Context, raw json.RawMessage) (any, *rpcError) {
	var args doctorArgs
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &args); err != nil {
			return nil, &rpcError{Code: codeInvalidParams, Message: "invalid acp_doctor arguments: " + err.Error()}
		}
	}
	statuses := s.reg.DoctorAll(ctx)
	if args.AvailableOnly {
		filtered := make([]acp.HealthStatus, 0, len(statuses))
		for _, st := range statuses {
			if st.Available {
				filtered = append(filtered, st)
			}
		}
		statuses = filtered
	}
	return jsonToolResult(statuses, false)
}

type runArgs struct {
	Adapter    string `json:"adapter"`
	Prompt     string `json:"prompt"`
	WorkDir    string `json:"work_dir"`
	Model      string `json:"model"`
	Yolo       bool   `json:"yolo"`
	TimeoutSec int    `json:"timeout_sec"`
}

type runResult struct {
	Adapter    string     `json:"adapter"`
	OK         bool       `json:"ok"`
	SessionID  string     `json:"session_id,omitempty"`
	Text       string     `json:"text,omitempty"`
	Usage      *acp.Usage `json:"usage,omitempty"`
	Error      *acp.Error `json:"error,omitempty"`
	DurationMS int64      `json:"duration_ms"`
}

func (s *Server) callRun(ctx context.Context, raw json.RawMessage) (any, *rpcError) {
	var args runArgs
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &args); err != nil {
			return nil, &rpcError{Code: codeInvalidParams, Message: "invalid acp_run arguments: " + err.Error()}
		}
	}
	if args.Adapter == "" {
		return nil, &rpcError{Code: codeInvalidParams, Message: "acp_run requires an adapter"}
	}
	if args.Prompt == "" {
		return nil, &rpcError{Code: codeInvalidParams, Message: "acp_run requires a prompt"}
	}

	res := s.runOne(ctx, args)
	return jsonToolResult(res, !res.OK)
}

type compareArgs struct {
	Adapters   []string `json:"adapters"`
	Prompt     string   `json:"prompt"`
	WorkDir    string   `json:"work_dir"`
	Yolo       bool     `json:"yolo"`
	TimeoutSec int      `json:"timeout_sec"`
}

func (s *Server) callCompare(ctx context.Context, raw json.RawMessage) (any, *rpcError) {
	var args compareArgs
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &args); err != nil {
			return nil, &rpcError{Code: codeInvalidParams, Message: "invalid acp_compare arguments: " + err.Error()}
		}
	}
	if len(args.Adapters) == 0 {
		return nil, &rpcError{Code: codeInvalidParams, Message: "acp_compare requires at least one adapter"}
	}
	if args.Prompt == "" {
		return nil, &rpcError{Code: codeInvalidParams, Message: "acp_compare requires a prompt"}
	}

	results := make([]runResult, len(args.Adapters))
	var wg sync.WaitGroup
	for i, name := range args.Adapters {
		wg.Add(1)
		go func(idx int, adapterName string) {
			defer wg.Done()
			results[idx] = s.runOne(ctx, runArgs{
				Adapter:    adapterName,
				Prompt:     args.Prompt,
				WorkDir:    args.WorkDir,
				Yolo:       args.Yolo,
				TimeoutSec: args.TimeoutSec,
			})
		}(i, name)
	}
	wg.Wait()

	isErr := false
	for _, r := range results {
		if !r.OK {
			isErr = true
			break
		}
	}
	return jsonToolResult(results, isErr)
}

func (s *Server) runOne(ctx context.Context, args runArgs) runResult {
	start := time.Now()
	res := runResult{Adapter: args.Adapter}

	ad, err := s.reg.Get(args.Adapter)
	if err != nil {
		res.Error = acp.ErrorFromErr(err)
		res.DurationMS = time.Since(start).Milliseconds()
		return res
	}

	runCtx := ctx
	var cancel context.CancelFunc
	if args.TimeoutSec > 0 {
		runCtx, cancel = context.WithTimeout(ctx, time.Duration(args.TimeoutSec)*time.Second)
		defer cancel()
	}

	sess, err := ad.InitSession(runCtx, acp.SessionOptions{
		WorkDir: args.WorkDir,
		Model:   args.Model,
	})
	if err != nil {
		res.Error = acp.ErrorFromErr(err)
		res.DurationMS = time.Since(start).Milliseconds()
		return res
	}
	res.SessionID = sess.ID
	defer func() { _ = ad.CloseSession(context.Background(), sess.ID) }()

	permMode := acp.PermissionModeDefault
	if args.Yolo {
		permMode = acp.PermissionModeAuto
	}

	ch, err := ad.SendPrompt(runCtx, sess, acp.Request{
		Prompt:         args.Prompt,
		WorkDir:        args.WorkDir,
		Model:          args.Model,
		PermissionMode: permMode,
	})
	if err != nil {
		res.Error = acp.ErrorFromErr(err)
		res.DurationMS = time.Since(start).Milliseconds()
		return res
	}

	var sb strings.Builder
	for ev := range ch {
		switch ev.Type {
		case acp.EventMessageDelta:
			sb.WriteString(ev.Text)
		case acp.EventSessionCompleted:
			res.Usage = ev.Usage
		case acp.EventError:
			res.Error = ev.Error
		}
	}

	res.Text = strings.TrimSpace(sb.String())
	res.OK = res.Error == nil
	res.DurationMS = time.Since(start).Milliseconds()
	return res
}

func jsonToolResult(v any, isErr bool) (any, *rpcError) {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return nil, &rpcError{Code: codeInternalError, Message: "marshal result: " + err.Error()}
	}
	return toolCallResult{
		Content: []toolContent{{Type: "text", Text: string(b)}},
		IsError: isErr,
	}, nil
}
