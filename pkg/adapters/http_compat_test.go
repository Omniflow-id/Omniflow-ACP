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
	"time"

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

func TestHTTPCompatConcurrentGuardAndAbandonedConsumer(t *testing.T) {
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		if r.Header.Get("X-Mode") == "flood" || r.URL.Path == "/v1/messages" {
			// Emit > 100 chunks to overflow the 32-element event channel.
			for i := 0; i < 120; i++ {
				if r.Context().Err() != nil {
					return
				}
				if r.URL.Path == "/v1/messages" {
					fmt.Fprintf(w, "data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"c%d\"}}\n\n", i)
				} else {
					fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":\"c%d\"}}]}\n\n", i)
				}
				if flusher != nil {
					flusher.Flush()
				}
			}
			<-r.Context().Done()
			return
		}
		started <- struct{}{}
		select {
		case <-release:
			fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":\"done\"}}]}\n\n")
			fmt.Fprintf(w, "data: [DONE]\n\n")
			if flusher != nil {
				flusher.Flush()
			}
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()

	t.Run("concurrent_send_prompt_rejected", func(t *testing.T) {
		ad := adapters.NewOpenAICompatAdapter(
			adapters.WithHTTPBaseURL(srv.URL),
			adapters.WithHTTPAPIKey("test-key"),
		)
		sess, err := ad.InitSession(context.Background(), acp.SessionOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ad.CloseSession(context.Background(), sess.ID) }()

		ch1, err := ad.SendPrompt(context.Background(), sess, acp.Request{Prompt: "turn1"})
		if err != nil {
			t.Fatal(err)
		}
		<-started

		_, err = ad.SendPrompt(context.Background(), sess, acp.Request{Prompt: "turn2"})
		if !errors.Is(err, acp.ErrInvalidRequest) {
			t.Fatalf("concurrent SendPrompt err = %v, want ErrInvalidRequest", err)
		}

		close(release)
		for range ch1 {
		}

		// Turn after completion succeeds.
		ch2, err := ad.SendPrompt(context.Background(), sess, acp.Request{Prompt: "turn3"})
		if err != nil {
			t.Fatalf("subsequent SendPrompt failed: %v", err)
		}
		for range ch2 {
		}
	})

	t.Run("abandoned_consumer_exits_on_cancel_and_releases_in_flight", func(t *testing.T) {
		ad := adapters.NewAnthropicCompatAdapter(
			adapters.WithHTTPBaseURL(srv.URL),
			adapters.WithHTTPAPIKey("ant-key"),
		)
		sess, err := ad.InitSession(context.Background(), acp.SessionOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ad.CloseSession(context.Background(), sess.ID) }()

		ctx, cancel := context.WithCancel(context.Background())
		// Intentionally do NOT drain ch.
		ch, err := ad.SendPrompt(ctx, sess, acp.Request{Prompt: "flood"})
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(80 * time.Millisecond)
		cancel()

		// Even without draining ch, the goroutine must time out its terminal send
		// and release inFlight so CloseSession/subsequent checks do not hang.
		deadline := time.Now().Add(3 * time.Second)
		for {
			ctx2, cancel2 := context.WithCancel(context.Background())
			ch2, err2 := ad.SendPrompt(ctx2, sess, acp.Request{Prompt: "after-abandon"})
			if err2 == nil {
				cancel2()
				for range ch2 {
				}
				break
			}
			cancel2()
			if time.Now().After(deadline) {
				t.Fatalf("abandoned HTTP SendPrompt goroutine did not release inFlight: %v", err2)
			}
			time.Sleep(25 * time.Millisecond)
		}
		_ = ch
	})
}

// A missing API key means the adapter is not configured on this server, so
// the gateway must answer 503 like any other unavailable adapter, not 502.
func TestHTTPCompatMissingKeyIsUnavailable(t *testing.T) {
	t.Setenv("OPENAI_API_KEY", "")
	ad := adapters.NewOpenAICompatAdapter()
	if got := ad.Doctor(context.Background()).Error; acp.ErrorFromErr(got).Code != acp.CodeAdapterUnavailable {
		t.Fatalf("Doctor error = %v, want %s", got, acp.CodeAdapterUnavailable)
	}
	sess, err := ad.InitSession(context.Background(), acp.SessionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = ad.SendPrompt(context.Background(), sess, acp.Request{Prompt: "hi"})
	if code := acp.ErrorFromErr(err).Code; code != acp.CodeAdapterUnavailable {
		t.Fatalf("SendPrompt error code = %q (%v), want %s", code, err, acp.CodeAdapterUnavailable)
	}
}
