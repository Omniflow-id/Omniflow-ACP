package adapters

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

// HTTPCompatOption configures an OpenAI-compatible or Anthropic-compatible adapter.
type HTTPCompatOption func(*HTTPCompatConfig)

// WithHTTPBaseURL overrides the API base URL (e.g. "https://api.openai.com/v1" or "http://localhost:11434/v1").
func WithHTTPBaseURL(url string) HTTPCompatOption {
	return func(cfg *HTTPCompatConfig) {
		if strings.TrimSpace(url) != "" {
			cfg.BaseURL = strings.TrimRight(strings.TrimSpace(url), "/")
		}
	}
}

// WithHTTPAPIKey overrides the API key directly instead of reading from env.
func WithHTTPAPIKey(key string) HTTPCompatOption {
	return func(cfg *HTTPCompatConfig) {
		cfg.APIKey = strings.TrimSpace(key)
	}
}

// WithHTTPDefaultModel overrides the default model when Request.Model is empty.
func WithHTTPDefaultModel(model string) HTTPCompatOption {
	return func(cfg *HTTPCompatConfig) {
		if strings.TrimSpace(model) != "" {
			cfg.DefaultModel = strings.TrimSpace(model)
		}
	}
}

// WithHTTPClient overrides the underlying *http.Client (useful for testing).
func WithHTTPClient(client *http.Client) HTTPCompatOption {
	return func(cfg *HTTPCompatConfig) {
		if client != nil {
			cfg.Client = client
		}
	}
}

type httpProtocol string

const (
	httpProtoOpenAI    httpProtocol = "openai"
	httpProtoAnthropic httpProtocol = "anthropic"
)

// HTTPCompatConfig configures a BYOK HTTP streaming adapter.
type HTTPCompatConfig struct {
	Name         string
	Protocol     httpProtocol
	BaseURL      string
	BaseURLEnv   string
	APIKey       string
	APIKeyEnv    string
	DefaultModel string
	ModelEnv     string
	Client       *http.Client
}

type chatMessage = acp.ChatMessage

type httpSessionState struct {
	session      *acp.Session
	history      []chatMessage
	cancel       context.CancelFunc
	inFlight     bool
	closed       bool
	ephemeral    bool
	chatMessages []chatMessage
}

// HTTPCompatAdapter implements acp.Adapter for OpenAI-compatible and
// Anthropic-compatible HTTP SSE endpoints (BYOK: OpenAI, Anthropic, Orvix,
// OpenRouter, Ollama, LiteLLM, etc.).
type HTTPCompatAdapter struct {
	cfg HTTPCompatConfig

	mu       sync.Mutex
	sessions map[string]*httpSessionState
	closed   closedSessionSet
}

// NewOpenAICompatAdapter creates an adapter targeting any OpenAI-compatible
// `/chat/completions` SSE endpoint (reads OPENAI_BASE_URL, OPENAI_API_KEY, OPENAI_MODEL).
func NewOpenAICompatAdapter(opts ...HTTPCompatOption) *HTTPCompatAdapter {
	cfg := HTTPCompatConfig{
		Name:         "openai-compat",
		Protocol:     httpProtoOpenAI,
		BaseURL:      "https://api.openai.com/v1",
		BaseURLEnv:   "OPENAI_BASE_URL",
		APIKeyEnv:    "OPENAI_API_KEY",
		DefaultModel: "gpt-4o-mini",
		ModelEnv:     "OPENAI_MODEL",
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return newHTTPCompatAdapter(cfg)
}

// NewAnthropicCompatAdapter creates an adapter targeting any Anthropic-compatible
// `/v1/messages` SSE endpoint (reads ANTHROPIC_BASE_URL, ANTHROPIC_API_KEY, ANTHROPIC_MODEL).
func NewAnthropicCompatAdapter(opts ...HTTPCompatOption) *HTTPCompatAdapter {
	cfg := HTTPCompatConfig{
		Name:         "anthropic-compat",
		Protocol:     httpProtoAnthropic,
		BaseURL:      "https://api.anthropic.com",
		BaseURLEnv:   "ANTHROPIC_BASE_URL",
		APIKeyEnv:    "ANTHROPIC_API_KEY",
		DefaultModel: "claude-sonnet-4-20250514",
		ModelEnv:     "ANTHROPIC_MODEL",
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return newHTTPCompatAdapter(cfg)
}

func newHTTPCompatAdapter(cfg HTTPCompatConfig) *HTTPCompatAdapter {
	if cfg.Client == nil {
		cfg.Client = &http.Client{}
	}
	return &HTTPCompatAdapter{
		cfg:      cfg,
		sessions: make(map[string]*httpSessionState),
	}
}

func (a *HTTPCompatAdapter) Name() string { return a.cfg.Name }

func (a *HTTPCompatAdapter) Capabilities() acp.Capabilities {
	return acp.Capabilities{
		Transport:                acp.TransportHTTP,
		SupportsStreaming:        true,
		SupportsSessionResume:    true,
		SupportsToolApproval:     false,
		SupportsStructuredOutput: a.cfg.Protocol == httpProtoOpenAI,
		SupportsAutoApprove:      false,
		SupportsChatOnly:         true,
	}
}

func (a *HTTPCompatAdapter) resolveEndpoint(reqEnv map[string]string) (baseURL, apiKey, model string) {
	lookup := func(envKey string) string {
		if v := strings.TrimSpace(reqEnv[envKey]); v != "" {
			return v
		}
		if envKey != "" {
			return strings.TrimSpace(os.Getenv(envKey))
		}
		return ""
	}

	baseURL = a.cfg.BaseURL
	if v := lookup(a.cfg.BaseURLEnv); v != "" {
		baseURL = strings.TrimRight(v, "/")
	}
	apiKey = a.cfg.APIKey
	if apiKey == "" {
		apiKey = lookup(a.cfg.APIKeyEnv)
	}
	model = a.cfg.DefaultModel
	if v := lookup(a.cfg.ModelEnv); v != "" {
		model = v
	}
	return baseURL, apiKey, model
}

func (a *HTTPCompatAdapter) Doctor(ctx context.Context) acp.HealthStatus {
	baseURL, apiKey, model := a.resolveEndpoint(nil)
	if apiKey == "" {
		return acp.HealthStatus{
			Adapter:   a.cfg.Name,
			Available: false,
			Message:   fmt.Sprintf("%s not set (endpoint: %s)", a.cfg.APIKeyEnv, baseURL),
			Error:     acp.NewError(acp.CodeAdapterUnavailable, fmt.Sprintf("%s is not configured", a.cfg.APIKeyEnv), acp.ErrAdapterUnavailable),
		}
	}
	return acp.HealthStatus{
		Adapter:    a.cfg.Name,
		Available:  true,
		BinaryPath: baseURL,
		Version:    model,
		Message:    "API key configured",
	}
}

func (a *HTTPCompatAdapter) InitSession(ctx context.Context, opts acp.SessionOptions) (*acp.Session, error) {
	if err := acp.ValidateSessionOptions(a.Capabilities(), opts); err != nil {
		return nil, err
	}
	id := strings.TrimSpace(opts.SessionID)
	resumed := id != ""
	if id == "" {
		id = acp.NewSessionID(a.cfg.Name)
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	if resumed {
		if existing, ok := a.sessions[id]; ok && !existing.closed {
			return existing.session, nil
		}
	}

	sess := &acp.Session{
		ID:        id,
		Adapter:   a.cfg.Name,
		Resumed:   resumed,
		WorkDir:   opts.WorkDir,
		Model:     opts.Model,
		CreatedAt: time.Now().UTC(),
		Metadata:  cloneMap(opts.Metadata),
	}
	a.closed.remove(id)
	a.sessions[id] = &httpSessionState{
		session: sess, ephemeral: opts.Ephemeral,
		chatMessages: append([]chatMessage(nil), opts.ChatMessages...),
	}
	return sess, nil
}

func (a *HTTPCompatAdapter) SendPrompt(ctx context.Context, session *acp.Session, req acp.Request) (<-chan acp.Event, error) {
	if err := acp.ValidateRequest(a.Capabilities(), session, req); err != nil {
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
	messages := append([]chatMessage(nil), st.history...)
	if len(st.chatMessages) == 0 {
		messages = append(messages, chatMessage{Role: "user", Content: req.Prompt})
	} else {
		req.SystemPrompt, messages = acp.SplitChatMessages(st.chatMessages)
	}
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

	baseURL, apiKey, defaultModel := a.resolveEndpoint(req.Env)
	if apiKey == "" {
		cancel()
		releaseTurn()
		return nil, acp.NewError(acp.CodeAdapterUnavailable, fmt.Sprintf("%s is required", a.cfg.APIKeyEnv), acp.ErrAdapterUnavailable)
	}
	model := resolveModel(session, req)
	if model == "" {
		model = defaultModel
	}

	ch := make(chan acp.Event, 32)
	go func() {
		defer close(ch)
		defer releaseTurn()
		defer cancel()

		var (
			assistantText string
			usage         *acp.Usage
			err           error
		)
		if a.cfg.Protocol == httpProtoAnthropic {
			assistantText, usage, err = a.streamAnthropic(runCtx, baseURL, apiKey, model, session.ID, messages, req, ch)
		} else {
			assistantText, usage, err = a.streamOpenAI(runCtx, baseURL, apiKey, model, session.ID, messages, req, ch)
		}

		if err != nil {
			acpErr := classifyHTTPError(runCtx, err)
			sendTerminalEvent(runCtx, ch, acp.Event{
				Type:      acp.EventError,
				SessionID: session.ID,
				Timestamp: time.Now().UTC(),
				Error:     acpErr,
			})
			return
		}

		a.mu.Lock()
		if cur, exists := a.sessions[session.ID]; exists && cur == st && !cur.closed {
			cur.history = append(cur.history,
				chatMessage{Role: "user", Content: req.Prompt},
				chatMessage{Role: "assistant", Content: assistantText},
			)
		}
		a.mu.Unlock()

		sendTerminalEvent(runCtx, ch, acp.Event{
			Type:      acp.EventSessionCompleted,
			SessionID: session.ID,
			Timestamp: time.Now().UTC(),
			Usage:     usage,
		})
	}()

	return ch, nil
}

func (a *HTTPCompatAdapter) streamOpenAI(ctx context.Context, baseURL, apiKey, model, sessionID string, messages []chatMessage, req acp.Request, ch chan<- acp.Event) (string, *acp.Usage, error) {
	if sys := strings.TrimSpace(req.SystemPrompt); sys != "" {
		messages = append([]chatMessage{{Role: "system", Content: sys}}, messages...)
	}

	body := map[string]any{
		"model":    model,
		"messages": messages,
		"stream":   true,
	}
	if req.MaxCompletionTokens > 0 {
		body["max_completion_tokens"] = req.MaxCompletionTokens
	} else if req.MaxTokens > 0 {
		body["max_tokens"] = req.MaxTokens
	}
	if len(req.StopSequences) > 0 {
		body["stop"] = req.StopSequences
	}
	if schema := strings.TrimSpace(req.JSONSchema); schema != "" {
		body["response_format"] = map[string]any{"type": "json_object"}
	}

	rawBody, err := json.Marshal(body)
	if err != nil {
		return "", nil, err
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/chat/completions", bytes.NewReader(rawBody))
	if err != nil {
		return "", nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+apiKey)

	resp, err := a.cfg.Client.Do(httpReq)
	if err != nil {
		return "", nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", nil, &httpStatusError{StatusCode: resp.StatusCode, Body: strings.TrimSpace(string(errBody))}
	}

	var full strings.Builder
	var usage *acp.Usage
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if data == "" || data == "[DONE]" {
			continue
		}
		var chunk struct {
			Choices []struct {
				Delta struct {
					Content string `json:"content"`
				} `json:"delta"`
			} `json:"choices"`
			Usage *struct {
				PromptTokens     int `json:"prompt_tokens"`
				CompletionTokens int `json:"completion_tokens"`
			} `json:"usage"`
		}
		if err := json.Unmarshal([]byte(data), &chunk); err != nil {
			continue
		}
		if chunk.Usage != nil {
			usage = &acp.Usage{
				InputTokens:  chunk.Usage.PromptTokens,
				OutputTokens: chunk.Usage.CompletionTokens,
			}
		}
		for _, c := range chunk.Choices {
			if c.Delta.Content != "" {
				full.WriteString(c.Delta.Content)
				if !sendEvent(ctx, ch, acp.Event{
					Type:      acp.EventMessageDelta,
					SessionID: sessionID,
					Timestamp: time.Now().UTC(),
					Text:      c.Delta.Content,
					Raw:       json.RawMessage(data),
				}) {
					return "", nil, ctx.Err()
				}
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return "", nil, err
	}
	return full.String(), usage, nil
}

func (a *HTTPCompatAdapter) streamAnthropic(ctx context.Context, baseURL, apiKey, model, sessionID string, messages []chatMessage, req acp.Request, ch chan<- acp.Event) (string, *acp.Usage, error) {
	body := map[string]any{
		"model":      model,
		"max_tokens": 4096,
		"messages":   messages,
		"stream":     true,
	}
	if req.MaxCompletionTokens > 0 {
		body["max_tokens"] = req.MaxCompletionTokens
	} else if req.MaxTokens > 0 {
		body["max_tokens"] = req.MaxTokens
	}
	if len(req.StopSequences) > 0 {
		body["stop_sequences"] = req.StopSequences
	}
	if sys := strings.TrimSpace(req.SystemPrompt); sys != "" {
		body["system"] = sys
	}

	rawBody, err := json.Marshal(body)
	if err != nil {
		return "", nil, err
	}

	endpoint := baseURL + "/v1/messages"
	if strings.HasSuffix(baseURL, "/v1") {
		endpoint = baseURL + "/messages"
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(rawBody))
	if err != nil {
		return "", nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("x-api-key", apiKey)
	httpReq.Header.Set("anthropic-version", "2023-06-01")

	resp, err := a.cfg.Client.Do(httpReq)
	if err != nil {
		return "", nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", nil, &httpStatusError{StatusCode: resp.StatusCode, Body: strings.TrimSpace(string(errBody))}
	}

	var full strings.Builder
	var usage *acp.Usage
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if data == "" {
			continue
		}
		var ev struct {
			Type  string `json:"type"`
			Delta *struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"delta"`
			Usage *struct {
				InputTokens  int `json:"input_tokens"`
				OutputTokens int `json:"output_tokens"`
			} `json:"usage"`
		}
		if err := json.Unmarshal([]byte(data), &ev); err != nil {
			continue
		}
		if ev.Usage != nil {
			if usage == nil {
				usage = &acp.Usage{}
			}
			if ev.Usage.InputTokens > 0 {
				usage.InputTokens = ev.Usage.InputTokens
			}
			if ev.Usage.OutputTokens > 0 {
				usage.OutputTokens = ev.Usage.OutputTokens
			}
		}
		if ev.Type == "content_block_delta" && ev.Delta != nil && ev.Delta.Text != "" {
			full.WriteString(ev.Delta.Text)
			if !sendEvent(ctx, ch, acp.Event{
				Type:      acp.EventMessageDelta,
				SessionID: sessionID,
				Timestamp: time.Now().UTC(),
				Text:      ev.Delta.Text,
				Raw:       json.RawMessage(data),
			}) {
				return "", nil, ctx.Err()
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return "", nil, err
	}
	return full.String(), usage, nil
}

func (a *HTTPCompatAdapter) Cancel(ctx context.Context, sessionID string) error {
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

func (a *HTTPCompatAdapter) CloseSession(ctx context.Context, sessionID string) error {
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

type httpStatusError struct {
	StatusCode int
	Body       string
}

func (e *httpStatusError) Error() string {
	return fmt.Sprintf("http %d: %s", e.StatusCode, e.Body)
}

func classifyHTTPError(ctx context.Context, err error) *acp.Error {
	if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return acp.NewError(acp.CodeTimeout, "HTTP request canceled or timed out", acp.ErrTimeout)
	}
	var statusErr *httpStatusError
	if errors.As(err, &statusErr) {
		if statusErr.StatusCode == http.StatusUnauthorized || statusErr.StatusCode == http.StatusForbidden {
			return acp.NewError(acp.CodeAuthFailed, statusErr.Error(), acp.ErrAuthFailed)
		}
		return acp.NewError(acp.CodeInternal, statusErr.Error(), statusErr)
	}
	return acp.NewError(acp.CodeInternal, err.Error(), err)
}
