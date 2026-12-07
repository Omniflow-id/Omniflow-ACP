package server_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/adapters"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/server"
)

func TestServerLifecycleAndSSEStreaming(t *testing.T) {
	reg := acp.NewRegistry()
	reg.MustRegister(adapters.NewMockAdapter(1 * time.Millisecond))

	srv := server.New(reg)
	ts := httptest.NewServer(srv)
	defer ts.Close()
	defer srv.CloseAll(context.Background())

	// 1. Health & adapters
	resp, err := http.Get(ts.URL + "/v1/adapters")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/adapters = %d", resp.StatusCode)
	}
	var infos []acp.AdapterInfo
	if err := json.NewDecoder(resp.Body).Decode(&infos); err != nil || len(infos) != 1 {
		t.Fatalf("unexpected adapters: %+v (%v)", infos, err)
	}

	// 2. Create session
	createResp, err := http.Post(ts.URL+"/v1/sessions", "application/json", strings.NewReader(`{"adapter":"mock"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer createResp.Body.Close()
	if createResp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /v1/sessions = %d", createResp.StatusCode)
	}
	var sess acp.Session
	if err := json.NewDecoder(createResp.Body).Decode(&sess); err != nil || sess.ID == "" {
		t.Fatalf("unexpected session: %+v (%v)", sess, err)
	}

	// 3. Stream prompt over SSE
	promptResp, err := http.Post(
		ts.URL+"/v1/sessions/"+sess.ID+"/prompt",
		"application/json",
		bytes.NewBufferString(`{"prompt":"hello sse"}`),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer promptResp.Body.Close()
	if ct := promptResp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("Content-Type = %q, want text/event-stream", ct)
	}

	var (
		text         strings.Builder
		sawCompleted bool
	)
	scanner := bufio.NewScanner(promptResp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var ev acp.Event
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err != nil {
			t.Fatalf("invalid SSE data JSON: %v", err)
		}
		if ev.Type == acp.EventMessageDelta {
			text.WriteString(ev.Text)
		}
		if ev.Type == acp.EventSessionCompleted {
			sawCompleted = true
		}
	}
	if !sawCompleted || !strings.Contains(text.String(), "hello sse") {
		t.Fatalf("SSE stream incomplete: completed=%v text=%q", sawCompleted, text.String())
	}

	// 4. Close session
	delReq, _ := http.NewRequest(http.MethodDelete, ts.URL+"/v1/sessions/"+sess.ID, nil)
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil {
		t.Fatal(err)
	}
	delResp.Body.Close()
	if delResp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE session = %d, want 204", delResp.StatusCode)
	}
}

// approvalAdapter exercises the interactive approval path: it emits a tool
// call, then a tool.approval_required event, then invokes the request's
// ApprovalHandler to obtain the user decision before completing the stream.
type approvalAdapter struct {
	mu       sync.Mutex
	sessions map[string]*acp.Session
}

func newApprovalAdapter() *approvalAdapter {
	return &approvalAdapter{sessions: make(map[string]*acp.Session)}
}

func (a *approvalAdapter) Name() string { return "approval-test" }

func (a *approvalAdapter) Capabilities() acp.Capabilities {
	return acp.Capabilities{
		Transport:            acp.TransportMock,
		SupportsStreaming:    true,
		SupportsToolApproval: true,
		SupportsAutoApprove:  true,
	}
}

func (a *approvalAdapter) Doctor(ctx context.Context) acp.HealthStatus {
	return acp.HealthStatus{Adapter: a.Name(), Available: true}
}

func (a *approvalAdapter) InitSession(ctx context.Context, opts acp.SessionOptions) (*acp.Session, error) {
	sess := &acp.Session{ID: acp.NewSessionID("approval"), Adapter: a.Name(), CreatedAt: time.Now().UTC()}
	a.mu.Lock()
	a.sessions[sess.ID] = sess
	a.mu.Unlock()
	return sess, nil
}

func (a *approvalAdapter) SendPrompt(ctx context.Context, session *acp.Session, req acp.Request) (<-chan acp.Event, error) {
	if err := acp.ValidateRequest(a.Capabilities(), session, req); err != nil {
		return nil, err
	}
	ch := make(chan acp.Event, 4)
	callID := "approval-call-1"
	go func() {
		defer close(ch)
		tool := acp.ToolCallPayload{ID: callID, Name: "run_shell", Reason: "needs approval"}
		ch <- acp.Event{Type: acp.EventToolCall, SessionID: session.ID, Timestamp: time.Now().UTC(), ToolCall: &tool}
		ch <- acp.Event{Type: acp.EventToolApprovalRequired, SessionID: session.ID, Timestamp: time.Now().UTC(), ToolCall: &tool}

		decision := acp.ApprovalDeny
		if req.ApprovalHandler != nil {
			decision = req.ApprovalHandler(ctx, tool)
		}
		ch <- acp.Event{Type: acp.EventMessageDelta, SessionID: session.ID, Timestamp: time.Now().UTC(), Text: "decision=" + string(decision)}
		ch <- acp.Event{Type: acp.EventSessionCompleted, SessionID: session.ID, Timestamp: time.Now().UTC(), Usage: &acp.Usage{OutputTokens: 1}}
	}()
	return ch, nil
}

func (a *approvalAdapter) Cancel(ctx context.Context, sessionID string) error { return nil }

func (a *approvalAdapter) CloseSession(ctx context.Context, sessionID string) error {
	a.mu.Lock()
	delete(a.sessions, sessionID)
	a.mu.Unlock()
	return nil
}

func newApprovalServer(t *testing.T) (*httptest.Server, *server.Server, string) {
	t.Helper()
	reg := acp.NewRegistry()
	reg.MustRegister(newApprovalAdapter())
	srv := server.New(reg, server.WithAccessLogger(slog.New(slog.NewJSONHandler(io.Discard, nil))))
	ts := httptest.NewServer(srv)

	createResp, err := http.Post(ts.URL+"/v1/sessions", "application/json", strings.NewReader(`{"adapter":"approval-test"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer createResp.Body.Close()
	if createResp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /v1/sessions = %d", createResp.StatusCode)
	}
	var sess acp.Session
	if err := json.NewDecoder(createResp.Body).Decode(&sess); err != nil || sess.ID == "" {
		t.Fatalf("decode session: %v", err)
	}
	return ts, srv, sess.ID
}

// postApproval retries briefly to tolerate the adapter registering its pending
// approval slightly after the SSE event reaches the client.
func postApproval(t *testing.T, url, callID, decision string) int {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	body := `{"decision":"` + decision + `"}`
	for {
		resp, err := http.Post(url+"/approvals/"+callID, "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode == http.StatusOK || time.Now().After(deadline) {
			return resp.StatusCode
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func readNextEvent(t *testing.T, scanner *bufio.Scanner) (acp.Event, bool) {
	t.Helper()
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var ev acp.Event
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err != nil {
			t.Fatalf("invalid SSE data JSON: %v", err)
		}
		return ev, true
	}
	return acp.Event{}, false
}

func runApprovalScenario(t *testing.T, decision, wantText string) {
	t.Helper()
	ts, srv, sessID := newApprovalServer(t)
	defer ts.Close()
	defer srv.CloseAll(context.Background())

	promptResp, err := http.Post(
		ts.URL+"/v1/sessions/"+sessID+"/prompt",
		"application/json",
		strings.NewReader(`{"prompt":"do-tool","interactive_approval":true}`),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer promptResp.Body.Close()
	if ct := promptResp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("Content-Type = %q, want text/event-stream", ct)
	}

	scanner := bufio.NewScanner(promptResp.Body)

	var callID string
	for {
		ev, ok := readNextEvent(t, scanner)
		if !ok {
			t.Fatalf("stream ended before tool.approval_required")
		}
		if ev.Type == acp.EventToolApprovalRequired {
			if ev.ToolCall == nil || ev.ToolCall.ID == "" {
				t.Fatalf("approval event missing tool call id: %+v", ev)
			}
			callID = ev.ToolCall.ID
			break
		}
	}

	if status := postApproval(t, ts.URL+"/v1/sessions/"+sessID, callID, decision); status != http.StatusOK {
		t.Fatalf("POST approval = %d, want 200", status)
	}

	var (
		text      strings.Builder
		completed bool
	)
	for {
		ev, ok := readNextEvent(t, scanner)
		if !ok {
			break
		}
		switch ev.Type {
		case acp.EventMessageDelta:
			text.WriteString(ev.Text)
		case acp.EventSessionCompleted:
			completed = true
		}
		if completed {
			break
		}
	}
	if !completed {
		t.Fatalf("stream did not reach session.completed")
	}
	if !strings.Contains(text.String(), wantText) {
		t.Fatalf("stream text = %q, want substring %q", text.String(), wantText)
	}
}

func TestInteractiveApprovalAllowOnce(t *testing.T) {
	runApprovalScenario(t, "allow_once", "decision=allow_once")
}

func TestInteractiveApprovalDeny(t *testing.T) {
	runApprovalScenario(t, "deny", "decision=deny")
}

func TestApprovalEndpointValidation(t *testing.T) {
	ts, srv, sessID := newApprovalServer(t)
	defer ts.Close()
	defer srv.CloseAll(context.Background())

	t.Run("invalid_decision", func(t *testing.T) {
		resp, err := http.Post(ts.URL+"/v1/sessions/"+sessID+"/approvals/whatever", "application/json",
			strings.NewReader(`{"decision":"maybe"}`))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("invalid decision status = %d, want 400", resp.StatusCode)
		}
	})

	t.Run("unknown_call_id", func(t *testing.T) {
		resp, err := http.Post(ts.URL+"/v1/sessions/"+sessID+"/approvals/missing-call", "application/json",
			strings.NewReader(`{"decision":"allow_once"}`))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("unknown call id status = %d, want 404", resp.StatusCode)
		}
	})

	t.Run("unknown_session", func(t *testing.T) {
		resp, err := http.Post(ts.URL+"/v1/sessions/nope/approvals/x", "application/json",
			strings.NewReader(`{"decision":"allow_once"}`))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("unknown session status = %d, want 404", resp.StatusCode)
		}
	})
}

func TestCloseSessionCancelsPendingApproval(t *testing.T) {
	ts, srv, sessID := newApprovalServer(t)
	defer ts.Close()
	defer srv.CloseAll(context.Background())

	promptResp, err := http.Post(
		ts.URL+"/v1/sessions/"+sessID+"/prompt",
		"application/json",
		strings.NewReader(`{"prompt":"do-tool","interactive_approval":true}`),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer promptResp.Body.Close()

	scanner := bufio.NewScanner(promptResp.Body)
	var callID string
	for {
		ev, ok := readNextEvent(t, scanner)
		if !ok {
			t.Fatalf("stream ended before approval event")
		}
		if ev.Type == acp.EventToolApprovalRequired {
			callID = ev.ToolCall.ID
			break
		}
	}
	if callID == "" {
		t.Fatal("no call id")
	}

	// Delete the session while the approval is pending; the stream must still
	// terminate (deny) rather than deadlock.
	delReq, _ := http.NewRequest(http.MethodDelete, ts.URL+"/v1/sessions/"+sessID, nil)
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil {
		t.Fatal(err)
	}
	delResp.Body.Close()

	deadline := time.After(3 * time.Second)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			ev, ok := readNextEvent(t, scanner)
			if !ok {
				return
			}
			if ev.Type == acp.EventSessionCompleted {
				return
			}
		}
	}()
	select {
	case <-done:
	case <-deadline:
		t.Fatal("stream did not terminate after session close")
	}
}
