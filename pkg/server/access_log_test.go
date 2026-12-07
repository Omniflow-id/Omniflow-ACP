package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/server"
)

type accessEntry struct {
	Method           string `json:"method"`
	Route            string `json:"route"`
	Status           int    `json:"status"`
	Model            string `json:"model"`
	Mode             string `json:"mode"`
	Outcome          string `json:"outcome"`
	Duration         *int64 `json:"duration_ms"`
	PromptTokens     *int   `json:"prompt_tokens"`
	CompletionTokens *int   `json:"completion_tokens"`
	TotalTokens      *int   `json:"total_tokens"`
}

func readAccessEntry(t *testing.T, log *bytes.Buffer) accessEntry {
	t.Helper()
	line := strings.TrimSuffix(log.String(), "\n")
	if strings.Count(log.String(), "\n") != 1 {
		t.Fatalf("expected one JSON log entry, got %q", log.String())
	}
	var entry accessEntry
	if err := json.Unmarshal([]byte(line), &entry); err != nil {
		t.Fatal(err)
	}
	if entry.Duration == nil || *entry.Duration < 0 {
		t.Fatalf("missing or invalid duration: %s", line)
	}
	return entry
}

func TestAccessLogUsesRoutePattern(t *testing.T) {
	var log bytes.Buffer
	gateway := server.New(acp.NewRegistry(), server.WithAccessLogger(slog.New(slog.NewJSONHandler(&log, nil))))
	for _, tc := range []struct {
		method, path, route string
		status              int
	}{
		{"GET", "/v1/models?api_key=private-query", "/v1/models", http.StatusOK},
		{"POST", "/v1/sessions/private-session/prompt", "/v1/sessions/{id}/prompt", http.StatusNotFound},
		{"GET", "/private-unmatched-path", "", http.StatusNotFound},
	} {
		log.Reset()
		r := httptest.NewRequest(tc.method, tc.path, nil)
		r.Header.Set("Authorization", "Bearer private-header")
		w := httptest.NewRecorder()
		gateway.ServeHTTP(w, r)
		entry := readAccessEntry(t, &log)
		if w.Code != tc.status || entry.Status != tc.status || entry.Method != tc.method || entry.Route != tc.route {
			t.Fatalf("wrong route or status: %d %s", w.Code, log.String())
		}
		if strings.Contains(log.String(), "private-") {
			t.Fatalf("private request data in log: %s", log.String())
		}
	}
}

func TestAccessLogChatUsageAndOutcome(t *testing.T) {
	for _, tc := range []struct {
		name, model, outcome string
		stream, fail         bool
		status               int
	}{
		{"json usage", "coding-agent", "completed", false, false, http.StatusOK},
		{"stream usage without opt-in", "coding-agent", "completed", true, false, http.StatusOK},
		{"stream fails after headers", "coding-agent", "error", true, true, http.StatusOK},
		{"unknown model", "private-model", "error", false, false, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registry := acp.NewRegistry()
			registry.MustRegister(&chatTestAdapter{
				name: "coding-agent",
				init: func(acp.SessionOptions) (*acp.Session, error) { return &acp.Session{ID: "session"}, nil },
				send: func(context.Context, *acp.Session, acp.Request) (<-chan acp.Event, error) {
					terminal := acp.Event{Type: acp.EventSessionCompleted, Usage: &acp.Usage{InputTokens: 5, OutputTokens: 2}}
					if tc.fail {
						terminal = acp.Event{Type: acp.EventError, Error: acp.NewError(acp.CodeInternal, "private-upstream-error", nil)}
					}
					return chatEvents(acp.Event{Type: acp.EventMessageDelta, Text: "private-response"}, terminal), nil
				},
				close: func(context.Context, string) error { return nil },
			})
			var log bytes.Buffer
			modes, err := server.WithOpenAIChatModes(registry, "temporary", nil)
			if err != nil {
				t.Fatal(err)
			}
			gateway := server.New(registry, modes, server.WithAccessLogger(slog.New(slog.NewJSONHandler(&log, nil))))
			body, err := json.Marshal(map[string]any{
				"model": tc.model, "stream": tc.stream,
				"messages": []acp.ChatMessage{{Role: "user", Content: "private-prompt"}},
			})
			if err != nil {
				t.Fatal(err)
			}
			w := postChat(gateway, string(body))
			entry := readAccessEntry(t, &log)
			if w.Code != tc.status || entry.Status != tc.status || entry.Route != openAIChatPath || entry.Outcome != tc.outcome {
				t.Fatalf("wrong chat status or outcome: %d %s", w.Code, log.String())
			}
			if tc.model == "coding-agent" && (entry.Model != tc.model || entry.Mode != "temporary") {
				t.Fatalf("wrong adapter or mode: %s", log.String())
			}
			if tc.outcome == "completed" {
				if entry.PromptTokens == nil || *entry.PromptTokens != 5 || entry.CompletionTokens == nil ||
					*entry.CompletionTokens != 2 || entry.TotalTokens == nil || *entry.TotalTokens != 7 {
					t.Fatalf("wrong usage: %s", log.String())
				}
			} else if entry.PromptTokens != nil || entry.CompletionTokens != nil || entry.TotalTokens != nil {
				t.Fatalf("unexpected usage on failure: %s", log.String())
			}
			if tc.stream && strings.Contains(w.Body.String(), `"usage"`) {
				t.Fatalf("access logging leaked usage into the stream: %s", w.Body.String())
			}
			if strings.Contains(log.String(), "private-") {
				t.Fatalf("private chat data in log: %s", log.String())
			}
		})
	}
}
