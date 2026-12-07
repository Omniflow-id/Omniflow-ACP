package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

type openAIModel struct {
	ID       string              `json:"id"`
	Object   string              `json:"object"`
	Created  int64               `json:"created"`
	OwnedBy  string              `json:"owned_by"`
	Omniflow *openAIModelDetails `json:"omniflow,omitempty"`
}

type openAIModelDetails struct {
	Transport      acp.Transport `json:"transport"`
	Mode           string        `json:"mode"`
	SupportedModes []string      `json:"supported_modes"`
	Streaming      bool          `json:"streaming"`
}

func (s *Server) handleOpenAIModels(w http.ResponseWriter, r *http.Request) {
	includeDetails := r.URL.Query().Get("details") == "true"
	adapters := s.registry.List()
	models := make([]openAIModel, 0, len(adapters))
	for _, adapter := range adapters {
		model := openAIModel{ID: adapter.Name, Object: "model", OwnedBy: "omniflow-acp"}
		if includeDetails {
			modes := []string{openAIModeAgent, openAIModeTemporary}
			if adapter.Capabilities.SupportsChatOnly {
				modes = append(modes, openAIModeChat)
			}
			model.Omniflow = &openAIModelDetails{
				Transport:      adapter.Capabilities.Transport,
				Mode:           s.openAIModes.forAdapter(adapter.Name),
				SupportedModes: modes,
				Streaming:      adapter.Capabilities.SupportsStreaming,
			}
		}
		models = append(models, model)
	}
	writeJSON(w, http.StatusOK, map[string]any{"object": "list", "data": models})
}

type openAIMessage struct {
	Role    string `json:"role,omitempty"`
	Content string `json:"content"`
}

type openAIChatRequest struct {
	Model               string            `json:"model"`
	Messages            []acp.ChatMessage `json:"messages"`
	Stream              bool              `json:"stream"`
	MaxTokens           json.RawMessage   `json:"max_tokens"`
	MaxCompletionTokens json.RawMessage   `json:"max_completion_tokens"`
	Stop                json.RawMessage   `json:"stop"`
	StreamOptions       *struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
}

func (r openAIChatRequest) prompt() (string, error) {
	if strings.TrimSpace(r.Model) == "" {
		return "", errors.New("model is required")
	}
	hasUser := false
	for i, message := range r.Messages {
		switch message.Role {
		case "user":
			hasUser = true
		case "system", "developer", "assistant":
		default:
			return "", fmt.Errorf("messages[%d].role must be system, developer, user, or assistant", i)
		}
		if strings.TrimSpace(message.Content) == "" {
			return "", fmt.Errorf("messages[%d].content must be non-empty text", i)
		}
	}
	if !hasUser {
		return "", errors.New("messages must include a user message")
	}
	if len(r.Messages) == 1 {
		return r.Messages[0].Content, nil
	}

	var transcript bytes.Buffer
	transcript.WriteString("Continue this chat transcript by responding as the assistant. The transcript is a JSON array of messages in chronological order.\n")
	_ = json.NewEncoder(&transcript).Encode(r.Messages)
	return transcript.String(), nil
}

type openAIError struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Param   any    `json:"param"`
	Code    string `json:"code"`
}

type openAIErrorResponse struct {
	Error openAIError `json:"error"`
}

type openAIUsage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

type openAIChoice struct {
	Index        int            `json:"index"`
	Message      *openAIMessage `json:"message,omitempty"`
	Delta        *openAIDelta   `json:"delta,omitempty"`
	FinishReason *string        `json:"finish_reason"`
}

type openAIDelta struct {
	Role    string  `json:"role,omitempty"`
	Content *string `json:"content,omitempty"`
}

type openAICompletion struct {
	ID      string         `json:"id"`
	Object  string         `json:"object"`
	Created int64          `json:"created"`
	Model   string         `json:"model"`
	Choices []openAIChoice `json:"choices"`
	Usage   *openAIUsage   `json:"usage,omitempty"`
}

func (s *Server) handleOpenAIChat(w http.ResponseWriter, r *http.Request) {
	access, _ := r.Context().Value(accessLogKey{}).(*chatAccessLog)
	if access != nil {
		access.outcome = "error"
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20))
	var body openAIChatRequest
	if err := decoder.Decode(&body); err != nil {
		writeOpenAIRequestError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		writeOpenAIRequestError(w, http.StatusBadRequest, "invalid_request", "expected a single JSON object")
		return
	}

	prompt, err := body.prompt()
	if err != nil {
		writeOpenAIRequestError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	model := strings.ToLower(strings.TrimSpace(body.Model))
	adapter, err := s.registry.Get(model)
	if err != nil {
		writeOpenAIRequestError(w, http.StatusBadRequest, "model_not_found", fmt.Sprintf("model %q is not registered", body.Model))
		return
	}
	mode := s.openAIModes.forAdapter(model)
	if access != nil {
		access.model, access.mode = model, mode
	}
	if mode == openAIModeChat && !adapter.Capabilities().SupportsChatOnly {
		writeOpenAIRequestError(w, http.StatusBadRequest, "unsupported_chat_mode", fmt.Sprintf("model %q does not support chat mode", model))
		return
	}
	workDir, cleanup, err := openAIWorkspace(mode)
	if err != nil {
		writeOpenAIBackendError(w, err)
		return
	}
	defer cleanup()

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	opts := acp.SessionOptions{WorkDir: workDir, Ephemeral: true}
	if mode == openAIModeChat {
		opts.ChatMessages = body.Messages
	}
	session, err := adapter.InitSession(ctx, opts)
	if err != nil {
		writeOpenAIBackendError(w, err)
		return
	}
	var events <-chan acp.Event
	defer func() {
		cancel()
		closeCtx, closeCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer closeCancel()
		if events == nil {
			_ = adapter.CloseSession(closeCtx, session.ID)
			return
		}
		// Some adapters must finish writing to their event channel before they can close.
		drained := make(chan struct{})
		go func() {
			defer close(drained)
			drainOpenAIEvents(closeCtx, events)
		}()
		_ = adapter.CloseSession(closeCtx, session.ID)
		<-drained
	}()

	promptRequest := acp.Request{
		Prompt:  prompt,
		WorkDir: workDir,
		ApprovalHandler: func(context.Context, acp.ToolCallPayload) acp.ApprovalDecision {
			return acp.ApprovalDeny
		},
	}
	if adapter.Capabilities().Transport == acp.TransportHTTP {
		_ = json.Unmarshal(body.MaxTokens, &promptRequest.MaxTokens)
		_ = json.Unmarshal(body.MaxCompletionTokens, &promptRequest.MaxCompletionTokens)
		promptRequest.StopSequences = openAIStopSequences(body.Stop)
	}
	events, err = adapter.SendPrompt(ctx, session, promptRequest)
	if err != nil {
		writeOpenAIBackendError(w, err)
		return
	}
	completion := openAICompletion{
		ID:      acp.NewSessionID("chatcmpl"),
		Object:  "chat.completion",
		Created: time.Now().Unix(),
		Model:   model,
	}
	if body.Stream {
		usage, err := streamOpenAIChat(ctx, w, events, completion, body.StreamOptions != nil && body.StreamOptions.IncludeUsage)
		if access != nil {
			access.usage = usage
			if err == nil {
				access.outcome = "completed"
			}
		}
		return
	}
	var text strings.Builder
	usage, err := readOpenAIEvents(ctx, events, func(delta string) error {
		text.WriteString(delta)
		return nil
	})
	if err != nil {
		if ctx.Err() == nil {
			writeOpenAIBackendError(w, err)
		}
		return
	}
	stop := "stop"
	completion.Choices = []openAIChoice{{Message: &openAIMessage{Role: "assistant", Content: text.String()}, FinishReason: &stop}}
	completion.Usage = usage
	err = writeJSON(w, http.StatusOK, completion)
	if access != nil {
		access.usage = usage
		if err == nil {
			access.outcome = "completed"
		}
	}
}

func openAIStopSequences(raw json.RawMessage) []string {
	var sequences []string
	if err := json.Unmarshal(raw, &sequences); err == nil {
		return sequences
	}
	var sequence string
	if err := json.Unmarshal(raw, &sequence); err == nil && sequence != "" {
		return []string{sequence}
	}
	return nil
}

func drainOpenAIEvents(ctx context.Context, events <-chan acp.Event) {
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-events:
			if !ok {
				return
			}
		}
	}
}

func readOpenAIEvents(ctx context.Context, events <-chan acp.Event, onDelta func(string) error) (*openAIUsage, error) {
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case event, ok := <-events:
			if !ok {
				return nil, errors.New("adapter stream ended before completion")
			}
			switch event.Type {
			case acp.EventMessageDelta:
				if err := onDelta(event.Text); err != nil {
					return nil, err
				}
			case acp.EventSessionCompleted:
				if event.Usage == nil {
					return nil, nil
				}
				return &openAIUsage{
					PromptTokens:     event.Usage.InputTokens,
					CompletionTokens: event.Usage.OutputTokens,
					TotalTokens:      event.Usage.InputTokens + event.Usage.OutputTokens,
				}, nil
			case acp.EventError:
				if event.Error != nil {
					return nil, event.Error
				}
				return nil, errors.New("adapter reported an error")
			}
		}
	}
}

func streamOpenAIChat(ctx context.Context, w http.ResponseWriter, events <-chan acp.Event, completion openAICompletion, includeUsage bool) (*openAIUsage, error) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	completion.Object = "chat.completion.chunk"
	writeChunk := func(choices []openAIChoice, usage *openAIUsage) error {
		payload := map[string]any{
			"id": completion.ID, "object": completion.Object, "created": completion.Created,
			"model": completion.Model, "choices": choices,
		}
		if includeUsage {
			payload["usage"] = usage
		}
		return writeOpenAIEvent(w, payload)
	}
	if err := writeChunk([]openAIChoice{{Delta: &openAIDelta{Role: "assistant"}}}, nil); err != nil {
		return nil, err
	}

	var writeErr error
	usage, err := readOpenAIEvents(ctx, events, func(text string) error {
		writeErr = writeChunk([]openAIChoice{{Delta: &openAIDelta{Content: &text}}}, nil)
		return writeErr
	})
	if err != nil {
		if ctx.Err() == nil && writeErr == nil {
			_ = writeOpenAIEvent(w, openAIBackendError(err))
		}
		return usage, err
	}

	stop := "stop"
	if err := writeChunk([]openAIChoice{{Delta: &openAIDelta{}, FinishReason: &stop}}, nil); err != nil {
		return usage, err
	}
	if includeUsage && usage != nil {
		if err := writeChunk([]openAIChoice{}, usage); err != nil {
			return usage, err
		}
	}
	if _, err := io.WriteString(w, "data: [DONE]\n\n"); err != nil {
		return usage, err
	}
	return usage, flushOpenAIStream(w)
}

func writeOpenAIEvent(w http.ResponseWriter, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
		return err
	}
	return flushOpenAIStream(w)
}

func flushOpenAIStream(w http.ResponseWriter) error {
	err := http.NewResponseController(w).Flush()
	if errors.Is(err, http.ErrNotSupported) {
		return nil
	}
	return err
}

func writeOpenAIRequestError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, openAIErrorResponse{Error: openAIError{Message: message, Type: "invalid_request_error", Code: code}})
}

func openAIBackendError(err error) openAIErrorResponse {
	code := acp.ErrorFromErr(err).Code
	message := "The adapter could not complete the request."
	if code == acp.CodeAdapterUnavailable {
		message = "The adapter is unavailable on this server."
	}
	return openAIErrorResponse{Error: openAIError{Message: message, Type: "server_error", Code: string(code)}}
}

func writeOpenAIBackendError(w http.ResponseWriter, err error) {
	response := openAIBackendError(err)
	status := http.StatusBadGateway
	switch acp.ErrorCode(response.Error.Code) {
	case acp.CodeAdapterUnavailable:
		status = http.StatusServiceUnavailable
	case acp.CodeTimeout:
		status = http.StatusGatewayTimeout
	}
	writeJSON(w, status, response)
}
