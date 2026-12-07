package server

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

// defaultApprovalTimeout bounds how long a pending interactive approval waits
// before defaulting to deny, preventing goroutine leaks when a client vanishes.
const defaultApprovalTimeout = 10 * time.Minute

type managedSession struct {
	adapter   acp.Adapter
	session   *acp.Session
	approvals *sessionApprovals
}

// sessionApprovals tracks in-flight interactive permission requests for one
// session, keyed by tool call ID.
type sessionApprovals struct {
	done chan struct{}
	once sync.Once

	mu      sync.Mutex
	pending map[string]chan acp.ApprovalDecision
}

func newSessionApprovals() *sessionApprovals {
	return &sessionApprovals{
		done:    make(chan struct{}),
		pending: make(map[string]chan acp.ApprovalDecision),
	}
}

// add registers a pending approval unless the session is already closing.
func (a *sessionApprovals) add(callID string, ch chan acp.ApprovalDecision) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	select {
	case <-a.done:
		return false
	default:
	}
	a.pending[callID] = ch
	return true
}

func (a *sessionApprovals) remove(callID string, ch chan acp.ApprovalDecision) {
	a.mu.Lock()
	if cur, ok := a.pending[callID]; ok && cur == ch {
		delete(a.pending, callID)
	}
	a.mu.Unlock()
}

// resolve delivers decision to the waiting handler, reporting whether a pending
// approval existed.
func (a *sessionApprovals) resolve(callID string, decision acp.ApprovalDecision) bool {
	a.mu.Lock()
	ch, ok := a.pending[callID]
	if ok {
		delete(a.pending, callID)
	}
	a.mu.Unlock()
	if !ok {
		return false
	}
	select {
	case ch <- decision:
		return true
	default:
		return false
	}
}

// close unblocks every waiting handler and rejects future registrations.
func (a *sessionApprovals) close() {
	a.once.Do(func() {
		close(a.done)
		a.mu.Lock()
		a.pending = make(map[string]chan acp.ApprovalDecision)
		a.mu.Unlock()
	})
}

// Server exposes an acp.Registry over a local HTTP + SSE API so non-Go
// frontends (Web, Tauri, Electron, Python, Rust, Mobile) can orchestrate any
// registered ACP, CLI, or BYOK HTTP adapter.
type Server struct {
	registry     *acp.Registry
	allowOrigin  string
	openAIModes  openAIChatModes
	accessLogger *slog.Logger

	mu       sync.RWMutex
	sessions map[string]managedSession
	mux      *http.ServeMux
}

// Option configures a Server.
type Option func(*Server)

// WithAllowOrigin sets the Access-Control-Allow-Origin header (default "*").
func WithAllowOrigin(origin string) Option {
	return func(s *Server) {
		s.allowOrigin = origin
	}
}

// New constructs a new HTTP + SSE gateway over reg.
func New(reg *acp.Registry, opts ...Option) *Server {
	s := &Server{
		registry:    reg,
		allowOrigin: "*",
		sessions:    make(map[string]managedSession),
		mux:         http.NewServeMux(),
	}
	for _, opt := range opts {
		opt(s)
	}

	s.mux.HandleFunc("GET /health", s.handleHealth)
	s.mux.HandleFunc("GET /v1/adapters", s.handleAdapters)
	s.mux.HandleFunc("GET /v1/doctor", s.handleDoctor)
	s.mux.HandleFunc("GET /v1/models", s.handleOpenAIModels)
	s.mux.HandleFunc("POST /v1/chat/completions", s.handleOpenAIChat)
	s.mux.HandleFunc("POST /v1/sessions", s.handleCreateSession)
	s.mux.HandleFunc("POST /v1/sessions/{id}/prompt", s.handlePrompt)
	s.mux.HandleFunc("POST /v1/sessions/{id}/approvals/{callId}", s.handleApproval)
	s.mux.HandleFunc("POST /v1/sessions/{id}/cancel", s.handleCancel)
	s.mux.HandleFunc("DELETE /v1/sessions/{id}", s.handleCloseSession)
	return s
}

// ServeHTTP implements http.Handler with CORS headers for local sidecar clients.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.accessLogger != nil {
		s.serveWithAccessLog(w, r)
		return
	}
	s.serveHTTP(w, r)
}

func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if s.allowOrigin != "" {
		w.Header().Set("Access-Control-Allow-Origin", s.allowOrigin)
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
	}
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	s.mux.ServeHTTP(w, r)
}

// CloseAll closes all active managed sessions cleanly (call on shutdown).
func (s *Server) CloseAll(ctx context.Context) {
	s.mu.Lock()
	all := make([]managedSession, 0, len(s.sessions))
	for id, ms := range s.sessions {
		all = append(all, ms)
		delete(s.sessions, id)
	}
	s.mu.Unlock()

	for _, ms := range all {
		if ms.approvals != nil {
			ms.approvals.close()
		}
		_ = ms.adapter.CloseSession(ctx, ms.session.ID)
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleAdapters(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.registry.List())
}

func (s *Server) handleDoctor(w http.ResponseWriter, r *http.Request) {
	statuses := s.registry.DoctorAll(r.Context())
	if r.URL.Query().Get("available_only") == "true" {
		filtered := make([]acp.HealthStatus, 0, len(statuses))
		for _, st := range statuses {
			if st.Available {
				filtered = append(filtered, st)
			}
		}
		statuses = filtered
	}
	writeJSON(w, http.StatusOK, statuses)
}

type createSessionRequest struct {
	Adapter    string            `json:"adapter"`
	SessionID  string            `json:"session_id,omitempty"`
	WorkDir    string            `json:"work_dir,omitempty"`
	Model      string            `json:"model,omitempty"`
	Env        map[string]string `json:"env,omitempty"`
	Metadata   map[string]string `json:"metadata,omitempty"`
	MCPServers []acp.MCPServer   `json:"mcp_servers,omitempty"`
}

func (s *Server) handleCreateSession(w http.ResponseWriter, r *http.Request) {
	var body createSessionRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeACPError(w, acp.NewError(acp.CodeInvalidRequest, "invalid JSON body", acp.ErrInvalidRequest))
		return
	}
	ad, err := s.registry.Get(body.Adapter)
	if err != nil {
		writeACPError(w, err)
		return
	}
	sess, err := ad.InitSession(r.Context(), acp.SessionOptions{
		SessionID:  body.SessionID,
		WorkDir:    body.WorkDir,
		Model:      body.Model,
		Env:        body.Env,
		Metadata:   body.Metadata,
		MCPServers: body.MCPServers,
	})
	if err != nil {
		writeACPError(w, err)
		return
	}

	s.mu.Lock()
	s.sessions[sess.ID] = managedSession{adapter: ad, session: sess, approvals: newSessionApprovals()}
	s.mu.Unlock()

	writeJSON(w, http.StatusCreated, sess)
}

type promptRequest struct {
	acp.Request
	// InteractiveApproval routes tool permission requests to the approvals
	// endpoint instead of auto-denying, when not in auto permission mode.
	InteractiveApproval bool `json:"interactive_approval,omitempty"`
}

func (s *Server) handlePrompt(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	s.mu.RLock()
	ms, ok := s.sessions[id]
	s.mu.RUnlock()
	if !ok {
		writeACPError(w, acp.NewError(acp.CodeSessionNotFound, fmt.Sprintf("session %q not found", id), acp.ErrSessionNotFound))
		return
	}

	var body promptRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeACPError(w, acp.NewError(acp.CodeInvalidRequest, "invalid JSON body", acp.ErrInvalidRequest))
		return
	}
	req := body.Request

	if body.InteractiveApproval && req.PermissionMode != acp.PermissionModeAuto {
		req.ApprovalHandler = s.newApprovalHandler(ms.approvals, r.Context())
	}

	ch, err := ms.adapter.SendPrompt(r.Context(), ms.session, req)
	if err != nil {
		writeACPError(w, err)
		return
	}

	if r.URL.Query().Get("stream") == "false" {
		var (
			events   []acp.Event
			textBuf  strings.Builder
			usage    *acp.Usage
			finalErr *acp.Error
		)
		for ev := range ch {
			events = append(events, ev)
			switch ev.Type {
			case acp.EventMessageDelta:
				textBuf.WriteString(ev.Text)
			case acp.EventSessionCompleted:
				usage = ev.Usage
			case acp.EventError:
				finalErr = ev.Error
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"session_id": id,
			"text":       textBuf.String(),
			"usage":      usage,
			"error":      finalErr,
			"events":     events,
		})
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	flusher, _ := w.(http.Flusher)

	for ev := range ch {
		b, err := json.Marshal(ev)
		if err != nil {
			continue
		}
		_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Type, b)
		if flusher != nil {
			flusher.Flush()
		}
	}
}

// newApprovalHandler builds an ApprovalHandler that blocks the adapter's
// permission request until a matching POST /approvals/{callId} arrives, the
// session is closed, the client disconnects, or a safety timeout elapses.
func (s *Server) newApprovalHandler(approvals *sessionApprovals, reqCtx context.Context) acp.ApprovalHandler {
	return func(ctx context.Context, tool acp.ToolCallPayload) acp.ApprovalDecision {
		callID := strings.TrimSpace(tool.ID)
		if callID == "" {
			callID = acp.NewSessionID("call")
		}

		ch := make(chan acp.ApprovalDecision, 1)
		if !approvals.add(callID, ch) {
			return acp.ApprovalDeny
		}
		defer approvals.remove(callID, ch)

		timeout := time.NewTimer(defaultApprovalTimeout)
		defer timeout.Stop()

		select {
		case decision := <-ch:
			return decision
		case <-approvals.done:
			return acp.ApprovalDeny
		case <-reqCtx.Done():
			return acp.ApprovalDeny
		case <-ctx.Done():
			return acp.ApprovalDeny
		case <-timeout.C:
			return acp.ApprovalDeny
		}
	}
}

type approvalRequest struct {
	Decision string `json:"decision"`
}

func (s *Server) handleApproval(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	callID := r.PathValue("callId")

	s.mu.RLock()
	ms, ok := s.sessions[id]
	s.mu.RUnlock()
	if !ok {
		writeACPError(w, acp.NewError(acp.CodeSessionNotFound, fmt.Sprintf("session %q not found", id), acp.ErrSessionNotFound))
		return
	}

	var body approvalRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeACPError(w, acp.NewError(acp.CodeInvalidRequest, "invalid JSON body", acp.ErrInvalidRequest))
		return
	}

	decision, ok := parseApprovalDecision(body.Decision)
	if !ok {
		writeACPError(w, acp.NewError(acp.CodeInvalidRequest, "decision must be one of: allow_once, allow_always, deny", acp.ErrInvalidRequest))
		return
	}

	if ms.approvals == nil || !ms.approvals.resolve(callID, decision) {
		writeJSON(w, http.StatusNotFound, map[string]any{
			"error": map[string]string{
				"code":    "approval_not_found",
				"message": fmt.Sprintf("no pending approval %q for session %q", callID, id),
			},
		})
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{
		"status":     "accepted",
		"session_id": id,
		"call_id":    callID,
		"decision":   string(decision),
	})
}

func parseApprovalDecision(raw string) (acp.ApprovalDecision, bool) {
	switch acp.ApprovalDecision(strings.ToLower(strings.TrimSpace(raw))) {
	case acp.ApprovalAllowOnce:
		return acp.ApprovalAllowOnce, true
	case acp.ApprovalAllowAlways:
		return acp.ApprovalAllowAlways, true
	case acp.ApprovalDeny:
		return acp.ApprovalDeny, true
	default:
		return "", false
	}
}

func (s *Server) handleCancel(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	s.mu.RLock()
	ms, ok := s.sessions[id]
	s.mu.RUnlock()
	if !ok {
		writeACPError(w, acp.NewError(acp.CodeSessionNotFound, fmt.Sprintf("session %q not found", id), acp.ErrSessionNotFound))
		return
	}
	if err := ms.adapter.Cancel(r.Context(), id); err != nil {
		writeACPError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "canceled", "session_id": id})
}

func (s *Server) handleCloseSession(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	s.mu.Lock()
	ms, ok := s.sessions[id]
	if ok {
		delete(s.sessions, id)
	}
	s.mu.Unlock()
	if !ok {
		writeACPError(w, acp.NewError(acp.CodeSessionNotFound, fmt.Sprintf("session %q not found", id), acp.ErrSessionNotFound))
		return
	}
	if ms.approvals != nil {
		ms.approvals.close()
	}
	_ = ms.adapter.CloseSession(r.Context(), id)
	w.WriteHeader(http.StatusNoContent)
}

func writeJSON(w http.ResponseWriter, status int, v any) error {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	return json.NewEncoder(w).Encode(v)
}

func writeACPError(w http.ResponseWriter, err error) {
	acpErr := acp.ErrorFromErr(err)
	status := http.StatusInternalServerError
	switch acpErr.Code {
	case acp.CodeInvalidRequest, acp.CodeUnsupportedCapability:
		status = http.StatusBadRequest
	case acp.CodeAuthFailed:
		status = http.StatusUnauthorized
	case acp.CodeSessionNotFound, acp.CodeAdapterUnavailable:
		status = http.StatusNotFound
	case acp.CodeTimeout:
		status = http.StatusGatewayTimeout
	}
	writeJSON(w, status, map[string]any{"error": acpErr})
}
