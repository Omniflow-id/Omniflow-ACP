package acp_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

type stubAdapter struct {
	name string
	caps acp.Capabilities
}

func (s *stubAdapter) Name() string                 { return s.name }
func (s *stubAdapter) Capabilities() acp.Capabilities { return s.caps }
func (s *stubAdapter) Doctor(ctx context.Context) acp.HealthStatus {
	return acp.HealthStatus{Adapter: s.name, Available: true}
}
func (s *stubAdapter) InitSession(ctx context.Context, opts acp.SessionOptions) (*acp.Session, error) {
	if err := acp.ValidateSessionOptions(s.caps, opts); err != nil {
		return nil, err
	}
	return &acp.Session{ID: acp.NewSessionID(s.name), Adapter: s.name, CreatedAt: time.Now().UTC()}, nil
}
func (s *stubAdapter) SendPrompt(ctx context.Context, session *acp.Session, req acp.Request) (<-chan acp.Event, error) {
	if err := acp.ValidateRequest(s.caps, session, req); err != nil {
		return nil, err
	}
	ch := make(chan acp.Event, 2)
	ch <- acp.Event{Type: acp.EventMessageDelta, SessionID: session.ID, Timestamp: time.Now().UTC(), Text: "ok"}
	ch <- acp.Event{Type: acp.EventSessionCompleted, SessionID: session.ID, Timestamp: time.Now().UTC()}
	close(ch)
	return ch, nil
}
func (s *stubAdapter) Cancel(ctx context.Context, sessionID string) error       { return nil }
func (s *stubAdapter) CloseSession(ctx context.Context, sessionID string) error { return nil }

func TestErrorMappingAndJSON(t *testing.T) {
	cases := []struct {
		code     acp.ErrorCode
		sentinel error
	}{
		{acp.CodeAdapterUnavailable, acp.ErrAdapterUnavailable},
		{acp.CodeTimeout, acp.ErrTimeout},
		{acp.CodeAuthFailed, acp.ErrAuthFailed},
		{acp.CodeUnsupportedCapability, acp.ErrUnsupportedCapability},
		{acp.CodeSessionNotFound, acp.ErrSessionNotFound},
		{acp.CodeSessionClosed, acp.ErrSessionClosed},
		{acp.CodeInvalidRequest, acp.ErrInvalidRequest},
	}

	for _, tc := range cases {
		err := acp.NewError(tc.code, "boom", nil)
		if !errors.Is(err, tc.sentinel) {
			t.Errorf("code %q: errors.Is(err, %v) = false", tc.code, tc.sentinel)
		}
		raw, marshalErr := json.Marshal(err)
		if marshalErr != nil {
			t.Fatalf("json.Marshal(%v) failed: %v", err, marshalErr)
		}
		var decoded acp.Error
		if err := json.Unmarshal(raw, &decoded); err != nil {
			t.Fatalf("json.Unmarshal failed: %v", err)
		}
		if decoded.Code != tc.code || decoded.Message != "boom" {
			t.Errorf("round-trip mismatch: got %+v", decoded)
		}
	}
}

func TestRegistryConcurrencyAndDeterministicOrder(t *testing.T) {
	reg := acp.NewRegistry()
	names := []string{"zeta", "alpha", "mid", "beta", "gamma"}

	var wg sync.WaitGroup
	for _, n := range names {
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			if err := reg.Register(&stubAdapter{name: name}); err != nil {
				t.Errorf("Register(%q) failed: %v", name, err)
			}
		}(n)
	}
	wg.Wait()

	// Concurrent reads while listing.
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			list := reg.List()
			if len(list) != len(names) {
				t.Errorf("List len = %d, want %d", len(list), len(names))
				return
			}
			want := []string{"alpha", "beta", "gamma", "mid", "zeta"}
			for idx, w := range want {
				if list[idx].Name != w {
					t.Errorf("List[%d] = %q, want %q", idx, list[idx].Name, w)
				}
			}
		}()
	}
	wg.Wait()

	if _, err := reg.Get("missing"); !errors.Is(err, acp.ErrAdapterUnavailable) {
		t.Errorf("Get(missing) = %v, want ErrAdapterUnavailable", err)
	}

	statuses := reg.DoctorAll(context.Background())
	if len(statuses) != len(names) {
		t.Fatalf("DoctorAll len = %d, want %d", len(statuses), len(names))
	}
	if statuses[0].Adapter != "alpha" || statuses[len(statuses)-1].Adapter != "zeta" {
		t.Errorf("DoctorAll not sorted: %+v", statuses)
	}
}

func TestCustomAdapterExtensibility(t *testing.T) {
	reg := acp.NewRegistry()
	custom := &stubAdapter{
		name: fmt.Sprintf("custom-%d", 1),
		caps: acp.Capabilities{SupportsStreaming: true},
	}
	reg.MustRegister(custom)

	got, err := reg.Get("custom-1")
	if err != nil {
		t.Fatalf("Get custom adapter failed: %v", err)
	}
	if got.Name() != "custom-1" {
		t.Errorf("Name = %q, want custom-1", got.Name())
	}
}
