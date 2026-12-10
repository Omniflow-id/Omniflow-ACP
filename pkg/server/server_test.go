package server_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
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

func TestCORSBehavior(t *testing.T) {
	reg := acp.NewRegistry()
	reg.MustRegister(adapters.NewMockAdapter(1 * time.Millisecond))

	t.Run("disabled_by_default", func(t *testing.T) {
		srv := server.New(reg)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/adapters", nil))
		if w.Code != http.StatusOK {
			t.Fatalf("GET /v1/adapters = %d, want 200", w.Code)
		}
		for _, h := range []string{"Access-Control-Allow-Origin", "Access-Control-Allow-Methods", "Access-Control-Allow-Headers", "Vary"} {
			if got := w.Header().Get(h); got != "" {
				t.Errorf("unexpected default header %s = %q", h, got)
			}
		}

		optW := httptest.NewRecorder()
		srv.ServeHTTP(optW, httptest.NewRequest(http.MethodOptions, "/v1/sessions", nil))
		if optW.Code != http.StatusMethodNotAllowed {
			t.Fatalf("OPTIONS /v1/sessions with CORS disabled = %d, want 405", optW.Code)
		}
		if got := optW.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Errorf("unexpected ACAO on OPTIONS: %q", got)
		}
	})

	t.Run("explicit_origin_sets_vary", func(t *testing.T) {
		srv := server.New(reg, server.WithAllowOrigin("https://app.example.com"))

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/adapters", nil))
		if w.Code != http.StatusOK {
			t.Fatalf("GET /v1/adapters = %d, want 200", w.Code)
		}
		if got := w.Header().Get("Access-Control-Allow-Origin"); got != "https://app.example.com" {
			t.Fatalf("ACAO = %q, want https://app.example.com", got)
		}
		if got := w.Header().Get("Vary"); !strings.Contains(got, "Origin") {
			t.Fatalf("Vary = %q, want Origin", got)
		}

		optW := httptest.NewRecorder()
		srv.ServeHTTP(optW, httptest.NewRequest(http.MethodOptions, "/v1/sessions", nil))
		if optW.Code != http.StatusNoContent {
			t.Fatalf("OPTIONS /v1/sessions = %d, want 204", optW.Code)
		}
		if got := optW.Header().Get("Access-Control-Allow-Origin"); got != "https://app.example.com" {
			t.Fatalf("OPTIONS ACAO = %q, want https://app.example.com", got)
		}
		if got := optW.Header().Get("Vary"); !strings.Contains(got, "Origin") {
			t.Fatalf("OPTIONS Vary = %q, want Origin", got)
		}
	})

	t.Run("explicit_wildcard_omits_vary_origin", func(t *testing.T) {
		srv := server.New(reg, server.WithAllowOrigin("*"))

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/adapters", nil))
		if w.Code != http.StatusOK || w.Header().Get("Access-Control-Allow-Origin") != "*" {
			t.Fatalf("unexpected wildcard response: %d %v", w.Code, w.Header())
		}
		if got := w.Header().Get("Vary"); got != "" {
			t.Fatalf("Vary = %q, want empty for wildcard origin", got)
		}

		optW := httptest.NewRecorder()
		srv.ServeHTTP(optW, httptest.NewRequest(http.MethodOptions, "/v1/sessions", nil))
		if optW.Code != http.StatusNoContent || optW.Header().Get("Access-Control-Allow-Origin") != "*" {
			t.Fatalf("unexpected wildcard OPTIONS: %d %v", optW.Code, optW.Header())
		}
	})
}

func TestBearerAuth(t *testing.T) {
	const token = "top-secret-token"
	reg := acp.NewRegistry()
	reg.MustRegister(adapters.NewMockAdapter(1 * time.Millisecond))

	var logBuf bytes.Buffer
	srv := server.New(
		reg,
		server.WithAuthToken(token),
		server.WithAllowOrigin("https://app.example.com"),
		server.WithAccessLogger(slog.New(slog.NewJSONHandler(&logBuf, nil))),
	)
	defer srv.CloseAll(context.Background())

	// GET /health remains unauthenticated.
	healthW := httptest.NewRecorder()
	srv.ServeHTTP(healthW, httptest.NewRequest(http.MethodGet, "/health", nil))
	if healthW.Code != http.StatusOK {
		t.Fatalf("GET /health = %d, want 200", healthW.Code)
	}

	// OPTIONS preflight remains accessible when CORS is enabled.
	optW := httptest.NewRecorder()
	srv.ServeHTTP(optW, httptest.NewRequest(http.MethodOptions, "/v1/sessions", nil))
	if optW.Code != http.StatusNoContent {
		t.Fatalf("OPTIONS /v1/sessions with CORS enabled = %d, want 204", optW.Code)
	}

	// OPTIONS when CORS is disabled returns standard 405 even with auth configured.
	srvNoCORS := server.New(reg, server.WithAuthToken(token))
	optNoCORS := httptest.NewRecorder()
	srvNoCORS.ServeHTTP(optNoCORS, httptest.NewRequest(http.MethodOptions, "/v1/sessions", nil))
	if optNoCORS.Code != http.StatusMethodNotAllowed {
		t.Fatalf("OPTIONS /v1/sessions without CORS = %d, want 405", optNoCORS.Code)
	}

	// All OpenAI routes return 401 with WWW-Authenticate: Bearer and OpenAI error format.
	openAIRoutes := []struct {
		method, path, body string
	}{
		{http.MethodGet, "/v1/models", ""},
		{http.MethodPost, "/v1/chat/completions", `{"model":"mock","messages":[{"role":"user","content":"hi"}]}`},
	}
	badHeaders := []string{"", "Basic " + token, "Bearer ", "Bearer wrong-token", "Bearer " + token + "x"}
	for _, route := range openAIRoutes {
		for _, auth := range badHeaders {
			req := httptest.NewRequest(route.method, route.path, strings.NewReader(route.body))
			if auth != "" {
				req.Header.Set("Authorization", auth)
			}
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, req)
			if w.Code != http.StatusUnauthorized {
				t.Fatalf("%s %s (auth=%q) = %d, want 401", route.method, route.path, auth, w.Code)
			}
			if got := w.Header().Get("WWW-Authenticate"); got != "Bearer" {
				t.Fatalf("%s %s WWW-Authenticate = %q, want Bearer", route.method, route.path, got)
			}
			var resp struct {
				Error struct {
					Message string `json:"message"`
					Type    string `json:"type"`
					Code    string `json:"code"`
				} `json:"error"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil ||
				resp.Error.Type != "authentication_error" || resp.Error.Code == "" || resp.Error.Message == "" {
				t.Fatalf("%s %s invalid OpenAI 401 envelope: %s (%v)", route.method, route.path, w.Body.String(), err)
			}
		}
	}

	// All ACP routes return 401 with WWW-Authenticate: Bearer and ACP error format.
	acpRoutes := []struct {
		method, path, body string
	}{
		{http.MethodGet, "/v1/adapters", ""},
		{http.MethodGet, "/v1/doctor", ""},
		{http.MethodPost, "/v1/sessions", `{"adapter":"mock"}`},
		{http.MethodPost, "/v1/sessions/s1/prompt", `{"prompt":"hi"}`},
		{http.MethodPost, "/v1/sessions/s1/approvals/c1", `{"decision":"deny"}`},
		{http.MethodPost, "/v1/sessions/s1/cancel", ""},
		{http.MethodDelete, "/v1/sessions/s1", ""},
	}
	for _, route := range acpRoutes {
		for _, auth := range []string{"", "Bearer wrong-token"} {
			req := httptest.NewRequest(route.method, route.path, strings.NewReader(route.body))
			if auth != "" {
				req.Header.Set("Authorization", auth)
			}
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, req)
			if w.Code != http.StatusUnauthorized {
				t.Fatalf("%s %s (auth=%q) = %d, want 401", route.method, route.path, auth, w.Code)
			}
			if got := w.Header().Get("WWW-Authenticate"); got != "Bearer" {
				t.Fatalf("%s %s WWW-Authenticate = %q, want Bearer", route.method, route.path, got)
			}
			var resp struct {
				Error acp.Error `json:"error"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil ||
				resp.Error.Code != acp.CodeAuthFailed || resp.Error.Message == "" {
				t.Fatalf("%s %s invalid ACP 401 envelope: %s (%v)", route.method, route.path, w.Body.String(), err)
			}
		}
	}

	// Authorized requests succeed (including case-insensitive "bearer" scheme).
	authed := func(method, path, body, scheme string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", scheme+" "+token)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		return w
	}
	if w := authed(http.MethodGet, "/v1/models", "", "Bearer"); w.Code != http.StatusOK {
		t.Fatalf("authed GET /v1/models = %d: %s", w.Code, w.Body)
	}
	if w := authed(http.MethodPost, "/v1/chat/completions", `{"model":"mock","messages":[{"role":"user","content":"hi"}]}`, "bearer"); w.Code != http.StatusOK {
		t.Fatalf("authed POST /v1/chat/completions = %d: %s", w.Code, w.Body)
	}
	if w := authed(http.MethodGet, "/v1/adapters", "", "Bearer"); w.Code != http.StatusOK {
		t.Fatalf("authed GET /v1/adapters = %d", w.Code)
	}
	createW := authed(http.MethodPost, "/v1/sessions", `{"adapter":"mock"}`, "Bearer")
	if createW.Code != http.StatusCreated {
		t.Fatalf("authed POST /v1/sessions = %d: %s", createW.Code, createW.Body)
	}
	var sess acp.Session
	if err := json.Unmarshal(createW.Body.Bytes(), &sess); err != nil {
		t.Fatal(err)
	}
	if w := authed(http.MethodPost, "/v1/sessions/"+sess.ID+"/prompt?stream=false", `{"prompt":"hello"}`, "Bearer"); w.Code != http.StatusOK {
		t.Fatalf("authed POST prompt = %d: %s", w.Code, w.Body)
	}
	if w := authed(http.MethodDelete, "/v1/sessions/"+sess.ID, "", "Bearer"); w.Code != http.StatusNoContent {
		t.Fatalf("authed DELETE session = %d", w.Code)
	}

	// Access logs must never contain the token or invalid token values.
	logs := logBuf.String()
	if strings.Contains(logs, token) || strings.Contains(logs, "wrong-token") {
		t.Fatalf("token leaked into access logs: %s", logs)
	}
}

func TestRequestBodyLimitsAndTrailingJSON(t *testing.T) {
	reg := acp.NewRegistry()
	reg.MustRegister(adapters.NewMockAdapter(1 * time.Millisecond))

	srv := server.New(reg)
	defer srv.CloseAll(context.Background())

	createW := httptest.NewRecorder()
	srv.ServeHTTP(createW, httptest.NewRequest(http.MethodPost, "/v1/sessions", strings.NewReader(`{"adapter":"mock"}`)))
	if createW.Code != http.StatusCreated {
		t.Fatalf("setup session = %d", createW.Code)
	}
	var sess acp.Session
	if err := json.Unmarshal(createW.Body.Bytes(), &sess); err != nil {
		t.Fatal(err)
	}

	oversized := strings.Repeat("a", (4<<20)+64)
	endpoints := []struct {
		name      string
		path      string
		oversized string
		trailing  string
		malformed string
	}{
		{
			name:      "create_session",
			path:      "/v1/sessions",
			oversized: `{"adapter":"mock","work_dir":"` + oversized + `"}`,
			trailing:  `{"adapter":"mock"} {}`,
			malformed: `{"adapter":`,
		},
		{
			name:      "prompt",
			path:      "/v1/sessions/" + sess.ID + "/prompt",
			oversized: `{"prompt":"` + oversized + `"}`,
			trailing:  `{"prompt":"hi"} {}`,
			malformed: `{"prompt":`,
		},
		{
			name:      "approval",
			path:      "/v1/sessions/" + sess.ID + "/approvals/call-1",
			oversized: `{"decision":"` + oversized + `"}`,
			trailing:  `{"decision":"deny"} {}`,
			malformed: `{"decision":`,
		},
		{
			name:      "openai_chat",
			path:      "/v1/chat/completions",
			oversized: `{"model":"mock","messages":[{"role":"user","content":"` + oversized + `"}]}`,
			trailing:  `{"model":"mock","messages":[{"role":"user","content":"hi"}]} {}`,
			malformed: `{"model":`,
		},
	}

	for _, ep := range endpoints {
		t.Run(ep.name, func(t *testing.T) {
			wOver := httptest.NewRecorder()
			srv.ServeHTTP(wOver, httptest.NewRequest(http.MethodPost, ep.path, strings.NewReader(ep.oversized)))
			if wOver.Code != http.StatusRequestEntityTooLarge {
				t.Fatalf("oversized status = %d, want 413 (body=%s)", wOver.Code, wOver.Body.String())
			}

			wTrail := httptest.NewRecorder()
			srv.ServeHTTP(wTrail, httptest.NewRequest(http.MethodPost, ep.path, strings.NewReader(ep.trailing)))
			if wTrail.Code != http.StatusBadRequest {
				t.Fatalf("trailing JSON status = %d, want 400 (body=%s)", wTrail.Code, wTrail.Body.String())
			}

			wBad := httptest.NewRecorder()
			srv.ServeHTTP(wBad, httptest.NewRequest(http.MethodPost, ep.path, strings.NewReader(ep.malformed)))
			if wBad.Code != http.StatusBadRequest {
				t.Fatalf("malformed JSON status = %d, want 400 (body=%s)", wBad.Code, wBad.Body.String())
			}
		})
	}
}

// lifecycleAdapter is a flexible test adapter for session lifecycle, SSE,
// approval, and shutdown race tests.
type lifecycleAdapter struct {
	name    string
	initFn  func(context.Context, acp.SessionOptions) (*acp.Session, error)
	sendFn  func(context.Context, *acp.Session, acp.Request) (<-chan acp.Event, error)
	closeFn func(context.Context, string) error
}

func (a *lifecycleAdapter) Name() string { return a.name }
func (a *lifecycleAdapter) Capabilities() acp.Capabilities {
	return acp.Capabilities{
		Transport:             acp.TransportMock,
		SupportsStreaming:     true,
		SupportsSessionResume: true,
		SupportsToolApproval:  true,
		SupportsAutoApprove:   true,
	}
}
func (a *lifecycleAdapter) Doctor(context.Context) acp.HealthStatus {
	return acp.HealthStatus{Adapter: a.name, Available: true}
}
func (a *lifecycleAdapter) InitSession(ctx context.Context, opts acp.SessionOptions) (*acp.Session, error) {
	return a.initFn(ctx, opts)
}
func (a *lifecycleAdapter) SendPrompt(ctx context.Context, sess *acp.Session, req acp.Request) (<-chan acp.Event, error) {
	return a.sendFn(ctx, sess, req)
}
func (a *lifecycleAdapter) Cancel(context.Context, string) error { return nil }
func (a *lifecycleAdapter) CloseSession(ctx context.Context, id string) error {
	if a.closeFn != nil {
		return a.closeFn(ctx, id)
	}
	return nil
}

func TestSessionCreateSetsEphemeralAndOverwriteClosesPreviousApprovals(t *testing.T) {
	var (
		mu             sync.Mutex
		gotEphemeral   []bool
		closedSessions []string
	)
	approvalWaiting := make(chan struct{}, 2)

	ad := &lifecycleAdapter{
		name: "lifecycle-test",
		initFn: func(_ context.Context, opts acp.SessionOptions) (*acp.Session, error) {
			mu.Lock()
			gotEphemeral = append(gotEphemeral, opts.Ephemeral)
			mu.Unlock()
			id := opts.SessionID
			if id == "" {
				id = "fixed-session-1"
			}
			return &acp.Session{ID: id, Adapter: "lifecycle-test", CreatedAt: time.Now().UTC()}, nil
		},
		sendFn: func(ctx context.Context, sess *acp.Session, req acp.Request) (<-chan acp.Event, error) {
			ch := make(chan acp.Event, 4)
			go func() {
				defer close(ch)
				tool := acp.ToolCallPayload{ID: "call-1", Name: "run_shell"}
				ch <- acp.Event{Type: acp.EventToolApprovalRequired, SessionID: sess.ID, ToolCall: &tool}
				approvalWaiting <- struct{}{}
				decision := acp.ApprovalDeny
				if req.ApprovalHandler != nil {
					decision = req.ApprovalHandler(ctx, tool)
				}
				ch <- acp.Event{Type: acp.EventMessageDelta, SessionID: sess.ID, Text: "decision=" + string(decision)}
				ch <- acp.Event{Type: acp.EventSessionCompleted, SessionID: sess.ID}
			}()
			return ch, nil
		},
		closeFn: func(_ context.Context, id string) error {
			mu.Lock()
			closedSessions = append(closedSessions, id)
			mu.Unlock()
			return nil
		},
	}

	reg := acp.NewRegistry()
	reg.MustRegister(ad)
	srv := server.New(reg)
	ts := httptest.NewServer(srv)
	defer ts.Close()
	defer srv.CloseAll(context.Background())

	// Create initial session.
	resp, err := http.Post(ts.URL+"/v1/sessions", "application/json", strings.NewReader(`{"adapter":"lifecycle-test"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("first create = %d, want 201", resp.StatusCode)
	}

	// Start interactive prompt that blocks awaiting approval.
	promptDone := make(chan string, 1)
	go func() {
		pResp, err := http.Post(
			ts.URL+"/v1/sessions/fixed-session-1/prompt?stream=false",
			"application/json",
			strings.NewReader(`{"prompt":"need-approval","interactive_approval":true}`),
		)
		if err != nil {
			promptDone <- "ERR:" + err.Error()
			return
		}
		defer pResp.Body.Close()
		b, _ := io.ReadAll(pResp.Body)
		promptDone <- string(b)
	}()

	select {
	case <-approvalWaiting:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for prompt to enter approval handler")
	}

	// Overwrite the same session ID via resume; the previous pending approval must
	// be closed and denied promptly rather than leaking until timeout.
	resp2, err := http.Post(ts.URL+"/v1/sessions", "application/json", strings.NewReader(`{"adapter":"lifecycle-test","session_id":"fixed-session-1"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusCreated {
		t.Fatalf("second create = %d, want 201", resp2.StatusCode)
	}

	select {
	case body := <-promptDone:
		if !strings.Contains(body, "decision=deny") {
			t.Fatalf("overwritten session prompt did not resolve to deny: %s", body)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("pending approval hung after session ID was overwritten")
	}

	mu.Lock()
	if len(gotEphemeral) != 2 || !gotEphemeral[0] || !gotEphemeral[1] {
		t.Fatalf("expected Ephemeral=true on create session, got %v", gotEphemeral)
	}
	mu.Unlock()

	delReq, _ := http.NewRequest(http.MethodDelete, ts.URL+"/v1/sessions/fixed-session-1", nil)
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil {
		t.Fatal(err)
	}
	delResp.Body.Close()
	if delResp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE = %d, want 204", delResp.StatusCode)
	}

	mu.Lock()
	if len(closedSessions) != 1 || closedSessions[0] != "fixed-session-1" {
		t.Fatalf("closedSessions = %v, want [fixed-session-1]", closedSessions)
	}
	mu.Unlock()
}

func TestEmptyApprovalCallIDDeniesImmediately(t *testing.T) {
	ad := &lifecycleAdapter{
		name: "empty-callid-test",
		initFn: func(_ context.Context, _ acp.SessionOptions) (*acp.Session, error) {
			return &acp.Session{ID: "empty-id-sess", Adapter: "empty-callid-test"}, nil
		},
		sendFn: func(ctx context.Context, sess *acp.Session, req acp.Request) (<-chan acp.Event, error) {
			ch := make(chan acp.Event, 4)
			go func() {
				defer close(ch)
				tool := acp.ToolCallPayload{ID: "   ", Name: "run_shell"}
				ch <- acp.Event{Type: acp.EventToolApprovalRequired, SessionID: sess.ID, ToolCall: &tool}
				decision := req.ApprovalHandler(ctx, tool)
				ch <- acp.Event{Type: acp.EventMessageDelta, SessionID: sess.ID, Text: "decision=" + string(decision)}
				ch <- acp.Event{Type: acp.EventSessionCompleted, SessionID: sess.ID}
			}()
			return ch, nil
		},
	}

	reg := acp.NewRegistry()
	reg.MustRegister(ad)
	srv := server.New(reg)
	defer srv.CloseAll(context.Background())

	wCreate := httptest.NewRecorder()
	srv.ServeHTTP(wCreate, httptest.NewRequest(http.MethodPost, "/v1/sessions", strings.NewReader(`{"adapter":"empty-callid-test"}`)))
	if wCreate.Code != http.StatusCreated {
		t.Fatalf("create = %d", wCreate.Code)
	}

	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, httptest.NewRequest(
			http.MethodPost,
			"/v1/sessions/empty-id-sess/prompt?stream=false",
			strings.NewReader(`{"prompt":"run","interactive_approval":true}`),
		))
		done <- w
	}()

	select {
	case w := <-done:
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "decision=deny") {
			t.Fatalf("expected immediate deny, got %d %s", w.Code, w.Body.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("empty tool call ID hung waiting for an unobservable approval")
	}
}

type failingResponseWriter struct {
	header      http.Header
	failAfter   int
	writes      atomic.Int32
	writeErr    error
	wroteHeader bool
}

func (w *failingResponseWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *failingResponseWriter) WriteHeader(int) { w.wroteHeader = true }

func (w *failingResponseWriter) Write(p []byte) (int, error) {
	n := int(w.writes.Add(1))
	if n > w.failAfter {
		return 0, w.writeErr
	}
	return len(p), nil
}

func TestPromptSSEDisconnectAndWriteError(t *testing.T) {
	t.Run("client_disconnect_cancels_and_drains", func(t *testing.T) {
		producerDone := make(chan struct{})
		ad := &lifecycleAdapter{
			name: "disconnect-test",
			initFn: func(_ context.Context, _ acp.SessionOptions) (*acp.Session, error) {
				return &acp.Session{ID: "disc-1", Adapter: "disconnect-test"}, nil
			},
			sendFn: func(ctx context.Context, sess *acp.Session, _ acp.Request) (<-chan acp.Event, error) {
				ch := make(chan acp.Event) // unbuffered to verify draining prevents deadlock
				go func() {
					defer close(producerDone)
					defer close(ch)
					ch <- acp.Event{Type: acp.EventMessageDelta, SessionID: sess.ID, Text: "first"}
					<-ctx.Done()
					// Blocking send after cancel: handler must drain ch cleanly.
					ch <- acp.Event{Type: acp.EventError, SessionID: sess.ID}
				}()
				return ch, nil
			},
		}

		reg := acp.NewRegistry()
		reg.MustRegister(ad)
		srv := server.New(reg)
		ts := httptest.NewServer(srv)
		defer ts.Close()
		defer srv.CloseAll(context.Background())

		createResp, err := http.Post(ts.URL+"/v1/sessions", "application/json", strings.NewReader(`{"adapter":"disconnect-test"}`))
		if err != nil {
			t.Fatal(err)
		}
		createResp.Body.Close()

		ctx, cancel := context.WithCancel(context.Background())
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/v1/sessions/disc-1/prompt", strings.NewReader(`{"prompt":"stream"}`))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		scanner := bufio.NewScanner(resp.Body)
		ev, ok := readNextEvent(t, scanner)
		if !ok || ev.Text != "first" {
			t.Fatalf("unexpected first SSE event: ok=%v ev=%+v", ok, ev)
		}

		cancel()
		resp.Body.Close()

		select {
		case <-producerDone:
		case <-time.After(2 * time.Second):
			t.Fatal("adapter producer leaked after SSE client disconnect")
		}
	})

	t.Run("write_error_stops_writing_cancels_and_drains", func(t *testing.T) {
		producerDone := make(chan struct{})
		canceled := make(chan struct{})
		ad := &lifecycleAdapter{
			name: "write-err-test",
			initFn: func(_ context.Context, _ acp.SessionOptions) (*acp.Session, error) {
				return &acp.Session{ID: "werr-1", Adapter: "write-err-test"}, nil
			},
			sendFn: func(ctx context.Context, sess *acp.Session, _ acp.Request) (<-chan acp.Event, error) {
				ch := make(chan acp.Event)
				go func() {
					defer close(producerDone)
					defer close(ch)
					for _, chunk := range []string{"one", "two", "three", "four"} {
						select {
						case <-ctx.Done():
							close(canceled)
							ch <- acp.Event{Type: acp.EventError, SessionID: sess.ID}
							return
						case ch <- acp.Event{Type: acp.EventMessageDelta, SessionID: sess.ID, Text: chunk}:
						}
					}
					<-ctx.Done()
					close(canceled)
				}()
				return ch, nil
			},
		}

		reg := acp.NewRegistry()
		reg.MustRegister(ad)
		srv := server.New(reg)
		defer srv.CloseAll(context.Background())

		wCreate := httptest.NewRecorder()
		srv.ServeHTTP(wCreate, httptest.NewRequest(http.MethodPost, "/v1/sessions", strings.NewReader(`{"adapter":"write-err-test"}`)))

		fw := &failingResponseWriter{failAfter: 1, writeErr: errors.New("broken pipe")}
		srv.ServeHTTP(fw, httptest.NewRequest(http.MethodPost, "/v1/sessions/werr-1/prompt", strings.NewReader(`{"prompt":"hi"}`)))

		if got := fw.writes.Load(); got != 2 {
			t.Fatalf("writes = %d, want 2 (1 success + 1 failed write then stop)", got)
		}
		select {
		case <-canceled:
		case <-time.After(2 * time.Second):
			t.Fatal("write error did not cancel adapter prompt context")
		}
		select {
		case <-producerDone:
		case <-time.After(2 * time.Second):
			t.Fatal("adapter producer leaked after SSE write error")
		}
	})
}

func TestShutdownRejectsNewSessions(t *testing.T) {
	t.Run("after_close_all", func(t *testing.T) {
		reg := acp.NewRegistry()
		reg.MustRegister(adapters.NewMockAdapter(1 * time.Millisecond))
		srv := server.New(reg)
		srv.CloseAll(context.Background())

		wSess := httptest.NewRecorder()
		srv.ServeHTTP(wSess, httptest.NewRequest(http.MethodPost, "/v1/sessions", strings.NewReader(`{"adapter":"mock"}`)))
		if wSess.Code != http.StatusServiceUnavailable {
			t.Fatalf("POST /v1/sessions after CloseAll = %d, want 503", wSess.Code)
		}

		wChat := httptest.NewRecorder()
		srv.ServeHTTP(wChat, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"mock","messages":[{"role":"user","content":"hi"}]}`)))
		if wChat.Code != http.StatusServiceUnavailable {
			t.Fatalf("POST /v1/chat/completions after CloseAll = %d, want 503", wChat.Code)
		}
	})

	t.Run("in_flight_create_cleaned_up_when_close_all_races", func(t *testing.T) {
		initStarted := make(chan struct{})
		releaseInit := make(chan struct{})
		closed := make(chan string, 1)

		ad := &lifecycleAdapter{
			name: "race-test",
			initFn: func(_ context.Context, _ acp.SessionOptions) (*acp.Session, error) {
				close(initStarted)
				<-releaseInit
				return &acp.Session{ID: "raced-sess", Adapter: "race-test"}, nil
			},
			closeFn: func(_ context.Context, id string) error {
				closed <- id
				return nil
			},
		}

		reg := acp.NewRegistry()
		reg.MustRegister(ad)
		srv := server.New(reg)

		respCh := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/v1/sessions", strings.NewReader(`{"adapter":"race-test"}`)))
			respCh <- w
		}()

		<-initStarted
		srv.CloseAll(context.Background())
		close(releaseInit)

		w := <-respCh
		if w.Code != http.StatusServiceUnavailable {
			t.Fatalf("raced POST /v1/sessions = %d, want 503", w.Code)
		}
		select {
		case id := <-closed:
			if id != "raced-sess" {
				t.Fatalf("closed id = %q, want raced-sess", id)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("raced session was not closed after CloseAll")
		}
	})
}

func TestCrossOriginProtection(t *testing.T) {
	newCountingRegistry := func() (*acp.Registry, *atomic.Int32, *atomic.Int32) {
		var inits, sends atomic.Int32
		ad := &lifecycleAdapter{
			name: "csrf-test",
			initFn: func(_ context.Context, _ acp.SessionOptions) (*acp.Session, error) {
				inits.Add(1)
				return &acp.Session{ID: acp.NewSessionID("csrf"), Adapter: "csrf-test"}, nil
			},
			sendFn: func(_ context.Context, sess *acp.Session, _ acp.Request) (<-chan acp.Event, error) {
				sends.Add(1)
				ch := make(chan acp.Event, 2)
				ch <- acp.Event{Type: acp.EventMessageDelta, SessionID: sess.ID, Text: "ok"}
				ch <- acp.Event{Type: acp.EventSessionCompleted, SessionID: sess.ID}
				close(ch)
				return ch, nil
			},
		}
		reg := acp.NewRegistry()
		reg.MustRegister(ad)
		return reg, &inits, &sends
	}

	makeSimplePost := func(path, body, origin, fetchSite string) *http.Request {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8787"+path, strings.NewReader(body))
		req.Header.Set("Content-Type", "text/plain")
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		if fetchSite != "" {
			req.Header.Set("Sec-Fetch-Site", fetchSite)
		}
		return req
	}

	assertOpenAIForbidden := func(t *testing.T, w *httptest.ResponseRecorder) {
		t.Helper()
		if w.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want 403 (body=%s)", w.Code, w.Body.String())
		}
		var resp struct {
			Error struct {
				Message string `json:"message"`
				Type    string `json:"type"`
				Code    string `json:"code"`
			} `json:"error"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil ||
			resp.Error.Type != "invalid_request_error" || resp.Error.Code != "cross_origin_forbidden" || resp.Error.Message == "" {
			t.Fatalf("invalid OpenAI 403 envelope: %s (%v)", w.Body.String(), err)
		}
	}

	assertACPForbidden := func(t *testing.T, w *httptest.ResponseRecorder) {
		t.Helper()
		if w.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want 403 (body=%s)", w.Code, w.Body.String())
		}
		var resp struct {
			Error acp.Error `json:"error"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil ||
			resp.Error.Code != acp.CodeInvalidRequest || resp.Error.Message == "" {
			t.Fatalf("invalid ACP 403 envelope: %s (%v)", w.Body.String(), err)
		}
	}

	chatBody := `{"model":"csrf-test","messages":[{"role":"user","content":"run command"}]}`
	sessBody := `{"adapter":"csrf-test"}`

	t.Run("disabled_cors_blocks_cross_origin_simple_posts", func(t *testing.T) {
		reg, inits, sends := newCountingRegistry()
		srv := server.New(reg)
		defer srv.CloseAll(context.Background())

		// Cross-origin simple POST /v1/chat/completions (Sec-Fetch-Site: cross-site).
		wChat := httptest.NewRecorder()
		srv.ServeHTTP(wChat, makeSimplePost("/v1/chat/completions", chatBody, "https://evil.example", "cross-site"))
		assertOpenAIForbidden(t, wChat)

		// Cross-origin simple POST /v1/sessions (Sec-Fetch-Site: cross-site).
		wSess := httptest.NewRecorder()
		srv.ServeHTTP(wSess, makeSimplePost("/v1/sessions", sessBody, "https://evil.example", "cross-site"))
		assertACPForbidden(t, wSess)

		// Older browser without Sec-Fetch-Site, mismatched Origin vs Host.
		wOld := httptest.NewRecorder()
		srv.ServeHTTP(wOld, makeSimplePost("/v1/sessions", sessBody, "https://evil.example", ""))
		assertACPForbidden(t, wOld)

		if inits.Load() != 0 || sends.Load() != 0 {
			t.Fatalf("blocked cross-origin requests invoked adapter: inits=%d sends=%d", inits.Load(), sends.Load())
		}

		// Safe methods remain allowed.
		wGet := httptest.NewRecorder()
		getReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8787/v1/models", nil)
		getReq.Header.Set("Origin", "https://evil.example")
		getReq.Header.Set("Sec-Fetch-Site", "cross-site")
		srv.ServeHTTP(wGet, getReq)
		if wGet.Code != http.StatusOK {
			t.Fatalf("GET /v1/models = %d, want 200", wGet.Code)
		}

		// Non-browser client (no Origin or Sec-Fetch-Site) is allowed.
		wNonBrowser := httptest.NewRecorder()
		srv.ServeHTTP(wNonBrowser, makeSimplePost("/v1/sessions", sessBody, "", ""))
		if wNonBrowser.Code != http.StatusCreated {
			t.Fatalf("non-browser POST /v1/sessions = %d, want 201", wNonBrowser.Code)
		}

		// Same-origin browser request is allowed.
		wSame := httptest.NewRecorder()
		srv.ServeHTTP(wSame, makeSimplePost("/v1/sessions", sessBody, "http://127.0.0.1:8787", "same-origin"))
		if wSame.Code != http.StatusCreated {
			t.Fatalf("same-origin POST /v1/sessions = %d, want 201", wSame.Code)
		}
	})

	t.Run("locked_to_trusted_origin", func(t *testing.T) {
		reg, inits, sends := newCountingRegistry()
		srv := server.New(reg, server.WithAllowOrigin("https://app.example.com"))
		defer srv.CloseAll(context.Background())

		// Untrusted origin is rejected with zero adapter invocations.
		wEvilChat := httptest.NewRecorder()
		srv.ServeHTTP(wEvilChat, makeSimplePost("/v1/chat/completions", chatBody, "https://evil.example", "cross-site"))
		assertOpenAIForbidden(t, wEvilChat)

		wEvilSess := httptest.NewRecorder()
		srv.ServeHTTP(wEvilSess, makeSimplePost("/v1/sessions", sessBody, "https://evil.example", "cross-site"))
		assertACPForbidden(t, wEvilSess)

		if inits.Load() != 0 || sends.Load() != 0 {
			t.Fatalf("untrusted origin invoked adapter: inits=%d sends=%d", inits.Load(), sends.Load())
		}

		// Explicitly trusted origin succeeds on both endpoints.
		wTrustedChat := httptest.NewRecorder()
		srv.ServeHTTP(wTrustedChat, makeSimplePost("/v1/chat/completions", chatBody, "https://app.example.com", "cross-site"))
		if wTrustedChat.Code != http.StatusOK {
			t.Fatalf("trusted origin POST /v1/chat/completions = %d, want 200 (%s)", wTrustedChat.Code, wTrustedChat.Body.String())
		}

		wTrustedSess := httptest.NewRecorder()
		srv.ServeHTTP(wTrustedSess, makeSimplePost("/v1/sessions", sessBody, "https://app.example.com", "cross-site"))
		if wTrustedSess.Code != http.StatusCreated {
			t.Fatalf("trusted origin POST /v1/sessions = %d, want 201 (%s)", wTrustedSess.Code, wTrustedSess.Body.String())
		}

		if inits.Load() != 2 || sends.Load() != 1 {
			t.Fatalf("unexpected adapter call counts for trusted origin: inits=%d sends=%d", inits.Load(), sends.Load())
		}
	})

	t.Run("explicit_wildcard_allows_cross_origin", func(t *testing.T) {
		reg, inits, _ := newCountingRegistry()
		srv := server.New(reg, server.WithAllowOrigin("*"))
		defer srv.CloseAll(context.Background())

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, makeSimplePost("/v1/sessions", sessBody, "https://any.example", "cross-site"))
		if w.Code != http.StatusCreated || inits.Load() != 1 {
			t.Fatalf("wildcard POST /v1/sessions = %d (inits=%d), want 201 (inits=1)", w.Code, inits.Load())
		}
	})

	t.Run("invalid_allow_origin_fails_closed_without_panic", func(t *testing.T) {
		reg, inits, _ := newCountingRegistry()
		srv := server.New(reg, server.WithAllowOrigin("not-a-valid-origin/with-path"))
		defer srv.CloseAll(context.Background())

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, makeSimplePost("/v1/sessions", sessBody, "not-a-valid-origin/with-path", "cross-site"))
		assertACPForbidden(t, w)
		if inits.Load() != 0 {
			t.Fatalf("invalid allow-origin should fail closed, got inits=%d", inits.Load())
		}
	})
}
