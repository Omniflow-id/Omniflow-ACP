package adapters_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp/acptest"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/adapters"
)

func TestOpenAICompatAdapterStreamingAndConformance(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat/completions" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if r.Header.Get("Authorization") != "Bearer test-key" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var body struct {
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)

		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hi \"}}]}\n\n")
		fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":\"count=%d\"}}],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":5}}\n\n", len(body.Messages))
		fmt.Fprintf(w, "data: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}))
	defer srv.Close()

	acptest.RunAdapterConformance(t, func(t *testing.T) acp.Adapter {
		return adapters.NewOpenAICompatAdapter(
			adapters.WithHTTPBaseURL(srv.URL),
			adapters.WithHTTPAPIKey("test-key"),
		)
	})

	t.Run("multi_turn_history_and_usage", func(t *testing.T) {
		ad := adapters.NewOpenAICompatAdapter(
			adapters.WithHTTPBaseURL(srv.URL),
			adapters.WithHTTPAPIKey("test-key"),
		)
		sess, err := ad.InitSession(context.Background(), acp.SessionOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ad.CloseSession(context.Background(), sess.ID) }()

		// Turn 1: 1 message
		ch1, err := ad.SendPrompt(context.Background(), sess, acp.Request{Prompt: "turn1"})
		if err != nil {
			t.Fatal(err)
		}
		var out1 strings.Builder
		var usage *acp.Usage
		for ev := range ch1 {
			if ev.Type == acp.EventMessageDelta {
				out1.WriteString(ev.Text)
			}
			if ev.Type == acp.EventSessionCompleted {
				usage = ev.Usage
			}
		}
		if out1.String() != "hi count=1" {
			t.Fatalf("turn1 = %q, want 'hi count=1'", out1.String())
		}
		if usage == nil || usage.InputTokens != 10 || usage.OutputTokens != 5 {
			t.Fatalf("unexpected usage: %+v", usage)
		}

		// Turn 2: history (2) + user (1) = 3 messages
		ch2, err := ad.SendPrompt(context.Background(), sess, acp.Request{Prompt: "turn2"})
		if err != nil {
			t.Fatal(err)
		}
		var out2 strings.Builder
		for ev := range ch2 {
			if ev.Type == acp.EventMessageDelta {
				out2.WriteString(ev.Text)
			}
		}
		if out2.String() != "hi count=3" {
			t.Fatalf("turn2 = %q, want 'hi count=3'", out2.String())
		}
	})

	t.Run("unauthorized_maps_to_ErrAuthFailed", func(t *testing.T) {
		ad := adapters.NewOpenAICompatAdapter(
			adapters.WithHTTPBaseURL(srv.URL),
			adapters.WithHTTPAPIKey("wrong-key"),
		)
		sess, _ := ad.InitSession(context.Background(), acp.SessionOptions{})
		ch, err := ad.SendPrompt(context.Background(), sess, acp.Request{Prompt: "hi"})
		if err != nil {
			t.Fatal(err)
		}
		var gotErr *acp.Error
		for ev := range ch {
			if ev.Type == acp.EventError {
				gotErr = ev.Error
			}
		}
		if !errors.Is(gotErr, acp.ErrAuthFailed) {
			t.Fatalf("got %v, want ErrAuthFailed", gotErr)
		}
	})
}

func TestAnthropicCompatAdapterStreamingAndConformance(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/messages" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if r.Header.Get("x-api-key") != "ant-key" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"hello anthropic\"}}\n\n")
		fmt.Fprintf(w, "event: message_delta\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":7}}\n\n")
	}))
	defer srv.Close()

	acptest.RunAdapterConformance(t, func(t *testing.T) acp.Adapter {
		return adapters.NewAnthropicCompatAdapter(
			adapters.WithHTTPBaseURL(srv.URL),
			adapters.WithHTTPAPIKey("ant-key"),
		)
	})
}
