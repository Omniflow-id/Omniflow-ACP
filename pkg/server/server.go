package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

type managedSession struct {
	adapter acp.Adapter
	session *acp.Session
}

// Server exposes an acp.Registry over a local HTTP + SSE API so non-Go
// frontends (Web, Tauri, Electron, Python, Rust, Mobile) can orchestrate any
// registered ACP, CLI, or BYOK HTTP adapter.
type Server struct {
	registry    *acp.Registry
	allowOrigin string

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
	s.mux.HandleFunc("POST /v1/sessions", s.handleCreateSession)
	s.mux.HandleFunc("POST /v1/sessions/{id}/prompt", s.handlePrompt)
	s.mux.HandleFunc("POST /v1/sessions/{id}/cancel", s.handleCancel)
	s.mux.HandleFunc("DELETE /v1/sessions/{id}", s.handleCloseSession)
	return s
}

// ServeHTTP implements http.Handler with CORS headers for local sidecar clients.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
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
	s.sessions[sess.ID] = managedSession{adapter: ad, session: sess}
	s.mu.Unlock()

	writeJSON(w, http.StatusCreated, sess)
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

	var req acp.Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeACPError(w, acp.NewError(acp.CodeInvalidRequest, "invalid JSON body", acp.ErrInvalidRequest))
		return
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
	_ = ms.adapter.CloseSession(r.Context(), id)
	w.WriteHeader(http.StatusNoContent)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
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
