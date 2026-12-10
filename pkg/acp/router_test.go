package acp_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

type failingAdapter struct {
	name         string
	streamErr    *acp.Error
	lastInitOpts acp.SessionOptions
}

func (f *failingAdapter) Name() string { return f.name }
func (f *failingAdapter) Capabilities() acp.Capabilities {
	return acp.Capabilities{SupportsStreaming: true}
}
func (f *failingAdapter) Doctor(ctx context.Context) acp.HealthStatus {
	return acp.HealthStatus{Adapter: f.name, Available: false}
}
func (f *failingAdapter) InitSession(ctx context.Context, opts acp.SessionOptions) (*acp.Session, error) {
	f.lastInitOpts = opts
	return &acp.Session{ID: acp.NewSessionID(f.name), Adapter: f.name, CreatedAt: time.Now().UTC()}, nil
}
func (f *failingAdapter) SendPrompt(ctx context.Context, session *acp.Session, req acp.Request) (<-chan acp.Event, error) {
	ch := make(chan acp.Event, 1)
	ch <- acp.Event{Type: acp.EventError, SessionID: session.ID, Timestamp: time.Now().UTC(), Error: f.streamErr}
	close(ch)
	return ch, nil
}
func (f *failingAdapter) Cancel(ctx context.Context, sessionID string) error       { return nil }
func (f *failingAdapter) CloseSession(ctx context.Context, sessionID string) error { return nil }

func TestFallbackRouter(t *testing.T) {
	reg := acp.NewRegistry()
	primary := &failingAdapter{
		name:      "primary",
		streamErr: acp.NewError(acp.CodeAuthFailed, "token expired", acp.ErrAuthFailed),
	}
	reg.MustRegister(primary)
	reg.MustRegister(&stubAdapter{
		name: "secondary",
		caps: acp.Capabilities{SupportsStreaming: true},
	})

	router := acp.NewFallbackRouter(reg, "missing", "primary", "secondary")
	res, err := router.Execute(context.Background(), acp.SessionOptions{}, acp.Request{Prompt: "hi"})
	if err != nil {
		t.Fatalf("Execute failed: %v", err)
	}
	if !primary.lastInitOpts.Ephemeral {
		t.Errorf("FallbackRouter.Execute did not set Ephemeral=true on InitSession")
	}
	if res.AdapterName != "secondary" {
		t.Errorf("AdapterName = %q, want secondary", res.AdapterName)
	}
	if res.Text != "ok" {
		t.Errorf("Text = %q, want ok", res.Text)
	}
	if len(res.Attempts) != 3 {
		t.Fatalf("Attempts len = %d, want 3", len(res.Attempts))
	}
	if !errors.Is(res.Attempts[0].Error, acp.ErrAdapterUnavailable) {
		t.Errorf("attempt 0 error = %v, want ErrAdapterUnavailable", res.Attempts[0].Error)
	}
	if !errors.Is(res.Attempts[1].Error, acp.ErrAuthFailed) {
		t.Errorf("attempt 1 error = %v, want ErrAuthFailed", res.Attempts[1].Error)
	}
}
