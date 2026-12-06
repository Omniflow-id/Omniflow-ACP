package server_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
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
