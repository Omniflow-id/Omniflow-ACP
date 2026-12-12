package server_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/adapters"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/server"
)

const openAIChatPath = "/v1/chat/completions"

type chatTestAdapter struct {
	acp.Adapter
	name  string
	init  func(acp.SessionOptions) (*acp.Session, error)
	send  func(context.Context, *acp.Session, acp.Request) (<-chan acp.Event, error)
	close func(context.Context, string) error
}

func (a *chatTestAdapter) Name() string { return a.name }

func (a *chatTestAdapter) Doctor(context.Context) acp.HealthStatus {
	return acp.HealthStatus{Adapter: a.name, Available: true}
}

func (a *chatTestAdapter) Capabilities() acp.Capabilities {
	return acp.Capabilities{SupportsStreaming: true}
}

func (a *chatTestAdapter) InitSession(_ context.Context, opts acp.SessionOptions) (*acp.Session, error) {
	return a.init(opts)
}

func (a *chatTestAdapter) SendPrompt(ctx context.Context, session *acp.Session, req acp.Request) (<-chan acp.Event, error) {
	return a.send(ctx, session, req)
}

func (a *chatTestAdapter) CloseSession(ctx context.Context, id string) error {
	return a.close(ctx, id)
}

func chatEvents(events ...acp.Event) <-chan acp.Event {
	ch := make(chan acp.Event, len(events))
	for _, event := range events {
		ch <- event
	}
	close(ch)
	return ch
}

func postChat(handler http.Handler, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, openAIChatPath, strings.NewReader(body))
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	return w
}

func TestOpenAIChatRoutesAndClosesEachRequest(t *testing.T) {
	workDir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	var inits []acp.SessionOptions
	var requests []acp.Request
	var closed []string
	gateway := acp.NewRegistry()
	gateway.MustRegister(&chatTestAdapter{name: "other"})
	gateway.MustRegister(&chatTestAdapter{
		name: "coding-agent",
		init: func(opts acp.SessionOptions) (*acp.Session, error) {
			inits = append(inits, opts)
			return &acp.Session{ID: acp.NewSessionID("test")}, nil
		},
		send: func(ctx context.Context, _ *acp.Session, req acp.Request) (<-chan acp.Event, error) {
			requests = append(requests, req)
			if req.ApprovalHandler(ctx, acp.ToolCallPayload{Name: "shell"}) != acp.ApprovalDeny {
				t.Error("agent approval was granted")
			}
			return chatEvents(
				acp.Event{Type: acp.EventMessageDelta, Text: "one"},
				acp.Event{Type: acp.EventToolCall, Text: "internal event"},
				acp.Event{Type: acp.EventMessageDelta, Text: " two"},
				acp.Event{Type: acp.EventSessionCompleted, Usage: &acp.Usage{InputTokens: 9, OutputTokens: 3}},
			), nil
		},
		close: func(ctx context.Context, id string) error {
			if ctx.Err() != nil {
				t.Error("close received a canceled context")
			}
			closed = append(closed, id)
			return nil
		},
	})
	handler := server.New(gateway)
	models := httptest.NewRecorder()
	handler.ServeHTTP(models, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
	var listing struct {
		Object string
		Data   []struct{ ID, Object string }
	}
	if err := json.Unmarshal(models.Body.Bytes(), &listing); err != nil {
		t.Fatal(err)
	}
	if models.Code != http.StatusOK || listing.Object != "list" || len(listing.Data) != 2 ||
		listing.Data[0].ID != "coding-agent" || listing.Data[1].ID != "other" || listing.Data[0].Object != "model" {
		t.Fatalf("unexpected model list: %d %s", models.Code, models.Body)
	}

	for _, tc := range []struct {
		body string
		want int
		code string
	}{
		{`{"model":"missing","messages":[{"role":"user","content":"hi"}]}`, 400, "model_not_found"},
		{`{"model":"coding-agent"}`, 400, "invalid_request"},
		{`{"model":"coding-agent","messages":[]}`, 400, "invalid_request"},
		{`{"model":`, 400, "invalid_request"},
		{`{"model":"coding-agent","messages":[{"role":"tool","content":"hi"}]}`, 400, "invalid_request"},
		{`{"model":"coding-agent","messages":[{"role":"user","content":"hi"}]} {}`, 400, "invalid_request"},
	} {
		w := postChat(handler, tc.body)
		var response struct {
			Error struct{ Code, Type string }
		}
		if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil ||
			w.Code != tc.want || response.Error.Code != tc.code || response.Error.Type != "invalid_request_error" {
			t.Errorf("%s => %d %s (%v)", tc.body, w.Code, w.Body, err)
		}
	}
	if len(inits) != 0 {
		t.Fatalf("invalid requests opened %d sessions", len(inits))
	}

	messages := `[{"role":"system","content":"system text"},{"role":"developer","content":"developer text"},{"role":"user","content":"first"},{"role":"assistant","content":"previous reply"},{"role":"user","content":"last\nline"}]`
	w := postChat(handler, `{
		"model":"coding-agent","messages":`+messages+`,
		"temperature":0.7,"top_p":0.9,"max_tokens":128,"max_completion_tokens":256,
		"stream":false,"stream_options":{"include_usage":true},"stop":["END"],"n":2,
		"presence_penalty":0.5,"frequency_penalty":0.3,"seed":42,"user":"example",
		"response_format":{"type":"json_object"},
		"tools":[{"type":"function","function":{"name":"lookup"}}],"tool_choice":"auto",
		"parallel_tool_calls":true,"logit_bias":{"10":1},"logprobs":true,"top_logprobs":2,
		"metadata":{"scenario":"sdk"},"store":false,"reasoning_effort":"low","work_dir":"/tmp"
	}`)
	var response struct {
		ID, Model, Object string
		Choices           []struct {
			Index        int
			Message      struct{ Role, Content string }
			FinishReason string `json:"finish_reason"`
		}
		Usage map[string]int
	}
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusOK || !strings.HasPrefix(response.ID, "chatcmpl-") ||
		response.Model != "coding-agent" || response.Object != "chat.completion" ||
		len(response.Choices) != 1 || response.Choices[0].Index != 0 ||
		response.Choices[0].Message.Role != "assistant" || response.Choices[0].Message.Content != "one two" ||
		response.Choices[0].FinishReason != "stop" ||
		!reflect.DeepEqual(response.Usage, map[string]int{"prompt_tokens": 9, "completion_tokens": 3, "total_tokens": 12}) {
		t.Fatalf("unexpected completion: %d %s", w.Code, w.Body)
	}

	w = postChat(handler, `{"model":"coding-agent","messages":[{"role":"user","content":"independent prompt"}]}`)
	if w.Code != http.StatusOK || len(inits) != 2 || len(requests) != 2 || len(closed) != 2 || closed[0] == closed[1] {
		t.Fatalf("requests did not get independent sessions: status=%d, started=%d, closed=%v", w.Code, len(inits), closed)
	}
	for i, opts := range inits {
		if opts.WorkDir != workDir || opts.Model != "" || opts.SessionID != "" || !opts.Ephemeral ||
			requests[i].WorkDir != workDir || requests[i].PermissionMode != acp.PermissionModeDefault ||
			requests[i].MaxTokens != 0 || requests[i].MaxCompletionTokens != 0 || len(requests[i].StopSequences) != 0 {
			t.Fatalf("unexpected settings for request %d: %+v, %+v", i, opts, requests[i])
		}
	}
	_, transcript, _ := strings.Cut(requests[0].Prompt, "\n")
	if strings.TrimSpace(transcript) != messages || requests[1].Prompt != "independent prompt" {
		t.Fatalf("unexpected prompt mapping: %q, %q", requests[0].Prompt, requests[1].Prompt)
	}
}

func TestOpenAIChatForwardsLimitsToHTTPAdapters(t *testing.T) {
	for _, tc := range []struct {
		name, model, path, options string
		want                       map[string]json.RawMessage
	}{
		{"legacy OpenAI limit", "openai-compat", "/chat/completions", `"max_tokens":128,"stop":"END"`,
			map[string]json.RawMessage{"max_tokens": json.RawMessage("128"), "stop": json.RawMessage(`["END"]`)}},
		{"OpenAI completion limit takes precedence", "openai-compat", "/chat/completions", `"max_tokens":128,"max_completion_tokens":256,"stop":["END","DONE"]`,
			map[string]json.RawMessage{"max_completion_tokens": json.RawMessage("256"), "stop": json.RawMessage(`["END","DONE"]`)}},
		{"Anthropic option names", "anthropic-compat", "/v1/messages", `"max_completion_tokens":256,"stop":["END","DONE"]`,
			map[string]json.RawMessage{"max_tokens": json.RawMessage("256"), "stop_sequences": json.RawMessage(`["END","DONE"]`)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			received := make(chan map[string]json.RawMessage, 1)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != tc.path {
					http.NotFound(w, r)
					return
				}
				var body map[string]json.RawMessage
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				received <- body
				w.Header().Set("Content-Type", "text/event-stream")
				if tc.model == "openai-compat" {
					_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\ndata: [DONE]\n\n"))
					return
				}
				_, _ = w.Write([]byte("event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"hello\"}}\n\n"))
			}))
			defer upstream.Close()
			t.Setenv("OPENAI_BASE_URL", upstream.URL)
			t.Setenv("ANTHROPIC_BASE_URL", upstream.URL)
			registry := acp.NewRegistry()
			registry.MustRegister(adapters.NewOpenAICompatAdapter(adapters.WithHTTPAPIKey("test-key")))
			registry.MustRegister(adapters.NewAnthropicCompatAdapter(adapters.WithHTTPAPIKey("test-key")))

			mode, err := server.WithOpenAIChatModes(registry, "chat", nil)
			if err != nil {
				t.Fatal(err)
			}
			w := postChat(server.New(registry, mode), `{"model":"`+tc.model+`","messages":[{"role":"system","content":"Keep it brief"},{"role":"user","content":"first"},{"role":"assistant","content":"prior"},{"role":"user","content":"/model"}],`+tc.options+`}`)
			if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"content":"hello"`) {
				t.Fatalf("unexpected completion: %d %s", w.Code, w.Body)
			}
			body := <-received
			for _, key := range []string{"max_tokens", "max_completion_tokens", "stop", "stop_sequences"} {
				if string(body[key]) != string(tc.want[key]) {
					t.Errorf("%s = %s, want %s", key, body[key], tc.want[key])
				}
			}
			wantMessages := []acp.ChatMessage{
				{Role: "user", Content: "first"},
				{Role: "assistant", Content: "prior"},
				{Role: "user", Content: "/model"},
			}
			if tc.model == "openai-compat" {
				wantMessages = append([]acp.ChatMessage{{Role: "system", Content: "Keep it brief"}}, wantMessages...)
			} else if string(body["system"]) != `"Keep it brief"` {
				t.Errorf("wrong Anthropic system prompt: %s", body["system"])
			}
			var messages []acp.ChatMessage
			if err := json.Unmarshal(body["messages"], &messages); err != nil || !reflect.DeepEqual(messages, wantMessages) || body["tools"] != nil {
				t.Errorf("unexpected upstream chat: messages=%s, tools=%s (%v)", body["messages"], body["tools"], err)
			}
		})
	}
}

func TestOpenAIChatStreaming(t *testing.T) {
	for _, failure := range []bool{false, true} {
		t.Run(map[bool]string{false: "success", true: "upstream error"}[failure], func(t *testing.T) {
			registry := acp.NewRegistry()
			closed := false
			registry.MustRegister(&chatTestAdapter{
				name: "coding-agent",
				init: func(acp.SessionOptions) (*acp.Session, error) {
					return &acp.Session{ID: "session"}, nil
				},
				send: func(context.Context, *acp.Session, acp.Request) (<-chan acp.Event, error) {
					terminal := acp.Event{Type: acp.EventSessionCompleted, Usage: &acp.Usage{InputTokens: 3, OutputTokens: 2}}
					if failure {
						terminal = acp.Event{Type: acp.EventError, Error: acp.NewError(acp.CodeInternal, "upstream diagnostic", nil)}
					}
					return chatEvents(acp.Event{Type: acp.EventMessageDelta, Text: "alpha"}, acp.Event{Type: acp.EventMessageDelta, Text: " beta"}, terminal), nil
				},
				close: func(context.Context, string) error { closed = true; return nil },
			})
			w := postChat(server.New(registry), `{"model":"coding-agent","messages":[{"role":"user","content":"hi"}],"stream":true,"stream_options":{"include_usage":true}}`)
			if w.Code != http.StatusOK || w.Header().Get("Content-Type") != "text/event-stream" || !closed {
				t.Fatalf("unexpected stream status: %d, %v, closed=%v", w.Code, w.Header(), closed)
			}
			frames := strings.Split(strings.TrimSpace(w.Body.String()), "\n\n")
			wantFrames := 6
			if failure {
				wantFrames = 4
			}
			if len(frames) != wantFrames {
				t.Fatalf("unexpected SSE frames: %v", frames)
			}
			id := ""
			for i, frame := range frames {
				data, ok := strings.CutPrefix(frame, "data: ")
				if !ok {
					t.Fatalf("invalid SSE frame: %s", frame)
				}
				if i == 5 {
					if data != "[DONE]" {
						t.Fatalf("unexpected terminator: %s", data)
					}
					continue
				}
				var payload struct {
					ID, Object, Model string
					Choices           []struct {
						Delta        map[string]string
						FinishReason *string `json:"finish_reason"`
					}
					Usage json.RawMessage
					Error *struct{ Type string }
				}
				if err := json.Unmarshal([]byte(data), &payload); err != nil {
					t.Fatal(err)
				}
				if failure && i == 3 {
					if payload.Error == nil || payload.Error.Type != "server_error" || strings.Contains(data, "upstream diagnostic") {
						t.Fatalf("unexpected error frame: %s", data)
					}
					continue
				}
				if i == 0 {
					id = payload.ID
				}
				if id == "" || payload.ID != id || payload.Object != "chat.completion.chunk" || payload.Model != "coding-agent" {
					t.Fatalf("inconsistent chunk metadata: %s", data)
				}
				if i == 4 {
					var usage map[string]int
					if err := json.Unmarshal(payload.Usage, &usage); err != nil ||
						payload.Choices == nil || len(payload.Choices) != 0 ||
						!reflect.DeepEqual(usage, map[string]int{"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5}) {
						t.Fatalf("unexpected usage frame: %s", data)
					}
					continue
				}
				if len(payload.Choices) != 1 || string(payload.Usage) != "null" {
					t.Fatalf("unexpected choices or usage: %s", data)
				}
				deltas := []map[string]string{{"role": "assistant"}, {"content": "alpha"}, {"content": " beta"}, {}}
				choice := payload.Choices[0]
				if !reflect.DeepEqual(choice.Delta, deltas[i]) ||
					(i < 3 && choice.FinishReason != nil) ||
					(i == 3 && (choice.FinishReason == nil || *choice.FinishReason != "stop")) {
					t.Fatalf("unexpected choice: %s", data)
				}
			}
		})
	}
}

func TestOpenAIChatDisconnect(t *testing.T) {
	registry := acp.NewRegistry()
	closed := make(chan error, 1)
	producerDone := make(chan struct{})
	workspaces := make(chan string, 1)
	registry.MustRegister(&chatTestAdapter{
		name: "coding-agent",
		init: func(opts acp.SessionOptions) (*acp.Session, error) {
			workspaces <- opts.WorkDir
			return &acp.Session{ID: "session"}, nil
		},
		send: func(ctx context.Context, _ *acp.Session, _ acp.Request) (<-chan acp.Event, error) {
			events := make(chan acp.Event)
			go func() {
				defer close(producerDone)
				defer close(events)
				<-ctx.Done()
				events <- acp.Event{Type: acp.EventError}
			}()
			return events, nil
		},
		close: func(ctx context.Context, id string) error {
			select {
			case <-producerDone:
				if id != "session" {
					closed <- errors.New("wrong session closed")
					return nil
				}
				closed <- nil
			case <-ctx.Done():
				closed <- ctx.Err()
			}
			return nil
		},
	})
	modes, err := server.WithOpenAIChatModes(registry, "temporary", nil)
	if err != nil {
		t.Fatal(err)
	}
	var accessLog bytes.Buffer
	ts := httptest.NewServer(server.New(registry, modes, server.WithAccessLogger(slog.New(slog.NewJSONHandler(&accessLog, nil)))))
	defer ts.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+openAIChatPath,
		strings.NewReader(`{"model":"coding-agent","messages":[{"role":"user","content":"hi"}],"stream":true}`))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	first, err := bufio.NewReader(resp.Body).ReadString('\n')
	if err != nil || !strings.Contains(first, `"role":"assistant"`) {
		t.Fatalf("unexpected first chunk: %q (%v)", first, err)
	}
	cancel()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("adapter session was not closed after disconnect")
	}
	ts.Close()
	if entry := readAccessEntry(t, &accessLog); entry.Status != http.StatusOK || entry.Outcome != "canceled" {
		t.Fatalf("wrong access log for closed stream: %s", accessLog.String())
	}
	if _, err := os.Stat(<-workspaces); !os.IsNotExist(err) {
		t.Fatalf("workspace survived disconnect: %v", err)
	}
}
