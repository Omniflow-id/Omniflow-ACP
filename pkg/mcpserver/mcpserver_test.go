package mcpserver_test

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/adapters"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/mcpserver"
)

type rpcErr struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type rpcReply struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcErr         `json:"error,omitempty"`
}

// harness wires an MCP Server to in-memory pipes and drives requests/responses.
type harness struct {
	t     *testing.T
	srv   *mcpserver.Server
	inW   *io.PipeWriter
	outR  *bufio.Reader
	next  int
	close func()
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	reg := acp.NewRegistry()
	reg.MustRegister(adapters.NewMockAdapter(1 * time.Millisecond))

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()

	srv := mcpserver.New(reg,
		mcpserver.WithInput(inR),
		mcpserver.WithOutput(outW),
		mcpserver.WithErrorOutput(io.Discard),
	)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ctx)
		_ = outW.Close()
	}()

	h := &harness{
		t:    t,
		srv:  srv,
		inW:  inW,
		outR: bufio.NewReader(outR),
	}
	h.close = func() {
		cancel()
		_ = inW.Close()
		<-done
	}
	t.Cleanup(h.close)
	return h
}

func (h *harness) send(t *testing.T, method string, params any) json.RawMessage {
	t.Helper()
	reply := h.call(t, method, params)
	if reply.Error != nil {
		return reply.raw(t)
	}
	return reply.Result
}

// call sends a request and returns the decoded reply envelope.
func (h *harness) call(t *testing.T, method string, params any) *rpcReply {
	t.Helper()
	h.next++
	id := h.next
	msg := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
	}
	if params != nil {
		msg["params"] = params
	}
	b, err := json.Marshal(msg)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	if _, err := h.inW.Write(append(b, '\n')); err != nil {
		t.Fatalf("write request: %v", err)
	}
	return h.readReply(t, id)
}

func (r *rpcReply) raw(t *testing.T) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatalf("re-marshal reply: %v", err)
	}
	return b
}

func (h *harness) readReply(t *testing.T, wantID int) *rpcReply {
	t.Helper()
	for {
		line, err := h.outR.ReadString('\n')
		if err != nil {
			t.Fatalf("read reply: %v", err)
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var reply rpcReply
		if err := json.Unmarshal([]byte(line), &reply); err != nil {
			t.Fatalf("invalid JSON-RPC reply %q: %v", line, err)
		}
		if reply.JSONRPC != "2.0" {
			t.Fatalf("reply jsonrpc = %q, want 2.0", reply.JSONRPC)
		}
		var gotID int
		if err := json.Unmarshal(reply.ID, &gotID); err != nil || gotID != wantID {
			t.Fatalf("reply id = %s, want %d (err=%v)", string(reply.ID), wantID, err)
		}
		return &reply
	}
}

func TestInitializeAndPing(t *testing.T) {
	h := newHarness(t)

	var init struct {
		ProtocolVersion string `json:"protocolVersion"`
		Capabilities    struct {
			Tools struct {
				ListChanged bool `json:"listChanged"`
			} `json:"tools"`
		} `json:"capabilities"`
		ServerInfo struct {
			Name    string `json:"name"`
			Version string `json:"version"`
		} `json:"serverInfo"`
	}
	if err := json.Unmarshal(h.send(t, "initialize", map[string]any{}), &init); err != nil {
		t.Fatalf("decode initialize: %v", err)
	}
	if init.ProtocolVersion != mcpserver.ProtocolVersion {
		t.Fatalf("protocolVersion = %q, want %q", init.ProtocolVersion, mcpserver.ProtocolVersion)
	}
	if init.ServerInfo.Name != "omniflow-acp" || init.ServerInfo.Version == "" {
		t.Fatalf("unexpected serverInfo: %+v", init.ServerInfo)
	}

	// ping must return an empty result object.
	res := h.send(t, "ping", nil)
	var ping map[string]any
	if err := json.Unmarshal(res, &ping); err != nil {
		t.Fatalf("decode ping: %v", err)
	}
	if len(ping) != 0 {
		t.Fatalf("ping result = %v, want empty object", ping)
	}
}

func TestInitializedNotificationIsSilent(t *testing.T) {
	h := newHarness(t)

	// Send initialized notification (no id). It must not produce a reply;
	// a follow-up ping must be the next message on the wire.
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": "notifications/initialized"})
	if _, err := h.inW.Write(append(b, '\n')); err != nil {
		t.Fatalf("write notification: %v", err)
	}
	res := h.send(t, "ping", nil)
	var ping map[string]any
	if err := json.Unmarshal(res, &ping); err != nil {
		t.Fatalf("decode ping after notification: %v", err)
	}
}

func TestToolsList(t *testing.T) {
	h := newHarness(t)

	var list struct {
		Tools []struct {
			Name        string          `json:"name"`
			Description string          `json:"description"`
			InputSchema json.RawMessage `json:"inputSchema"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(h.send(t, "tools/list", nil), &list); err != nil {
		t.Fatalf("decode tools/list: %v", err)
	}

	got := map[string]bool{}
	for _, tool := range list.Tools {
		got[tool.Name] = true
		if tool.Description == "" {
			t.Errorf("tool %q has empty description", tool.Name)
		}
		if len(tool.InputSchema) == 0 {
			t.Errorf("tool %q has empty inputSchema", tool.Name)
		}
	}
	for _, want := range []string{"acp_adapters", "acp_doctor", "acp_run", "acp_compare"} {
		if !got[want] {
			t.Errorf("missing tool %q", want)
		}
	}
}

func callTool(t *testing.T, h *harness, name string, args any) (text string, isErr bool) {
	t.Helper()
	res := h.send(t, "tools/call", map[string]any{"name": name, "arguments": args})
	var out struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		IsError bool `json:"isError"`
	}
	if err := json.Unmarshal(res, &out); err != nil {
		t.Fatalf("decode tools/call %q result: %v\n%s", name, err, string(res))
	}
	if len(out.Content) == 0 {
		t.Fatalf("tool %q returned no content", name)
	}
	return out.Content[0].Text, out.IsError
}

func TestToolsCallAdapters(t *testing.T) {
	h := newHarness(t)
	text, isErr := callTool(t, h, "acp_adapters", map[string]any{})
	if isErr {
		t.Fatalf("acp_adapters reported error: %s", text)
	}
	var infos []acp.AdapterInfo
	if err := json.Unmarshal([]byte(text), &infos); err != nil {
		t.Fatalf("decode adapters: %v", err)
	}
	if len(infos) != 1 || infos[0].Name != "mock" {
		t.Fatalf("unexpected adapters: %+v", infos)
	}
}

func TestToolsCallDoctor(t *testing.T) {
	h := newHarness(t)
	text, isErr := callTool(t, h, "acp_doctor", map[string]any{"available_only": true})
	if isErr {
		t.Fatalf("acp_doctor reported error: %s", text)
	}
	var statuses []acp.HealthStatus
	if err := json.Unmarshal([]byte(text), &statuses); err != nil {
		t.Fatalf("decode doctor: %v", err)
	}
	if len(statuses) != 1 || !statuses[0].Available {
		t.Fatalf("unexpected doctor statuses: %+v", statuses)
	}
}

func TestToolsCallRun(t *testing.T) {
	h := newHarness(t)
	text, isErr := callTool(t, h, "acp_run", map[string]any{
		"adapter": "mock",
		"prompt":  "hello mcp",
	})
	if isErr {
		t.Fatalf("acp_run reported error: %s", text)
	}
	var res struct {
		Adapter   string     `json:"adapter"`
		OK        bool       `json:"ok"`
		SessionID string     `json:"session_id"`
		Text      string     `json:"text"`
		Usage     *acp.Usage `json:"usage"`
	}
	if err := json.Unmarshal([]byte(text), &res); err != nil {
		t.Fatalf("decode run: %v", err)
	}
	if !res.OK || res.SessionID == "" {
		t.Fatalf("unexpected run result: %s", text)
	}
	if !strings.Contains(res.Text, "hello mcp") {
		t.Fatalf("run text = %q, want echo of prompt", res.Text)
	}
	if res.Usage == nil {
		t.Fatalf("expected usage in run result: %s", text)
	}
}

func TestToolsCallRunUnknownAdapter(t *testing.T) {
	h := newHarness(t)
	text, isErr := callTool(t, h, "acp_run", map[string]any{
		"adapter": "does-not-exist",
		"prompt":  "hi",
	})
	if !isErr {
		t.Fatalf("expected isError for unknown adapter, got: %s", text)
	}
	var res struct {
		OK    bool       `json:"ok"`
		Error *acp.Error `json:"error"`
	}
	if err := json.Unmarshal([]byte(text), &res); err != nil {
		t.Fatalf("decode run error: %v", err)
	}
	if res.OK || res.Error == nil || res.Error.Code != acp.CodeAdapterUnavailable {
		t.Fatalf("unexpected error result: %s", text)
	}
}

func TestToolsCallCompare(t *testing.T) {
	h := newHarness(t)
	text, isErr := callTool(t, h, "acp_compare", map[string]any{
		"adapters": []string{"mock", "mock-missing"},
		"prompt":   "compare me",
	})
	var results []struct {
		Adapter    string `json:"adapter"`
		OK         bool   `json:"ok"`
		DurationMS int64  `json:"duration_ms"`
		Text       string `json:"text"`
	}
	if err := json.Unmarshal([]byte(text), &results); err != nil {
		t.Fatalf("decode compare: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("expected 2 compare results, got %d: %s", len(results), text)
	}
	if !results[0].OK || results[1].OK {
		t.Fatalf("unexpected compare OK flags: %+v", results)
	}
	if !strings.Contains(results[0].Text, "compare me") {
		t.Fatalf("compare text = %q", results[0].Text)
	}
	if isErr != true {
		// One adapter failed, so the aggregate tool result should be an error.
		t.Fatalf("expected aggregate isError=true when one adapter fails")
	}
}

func TestToolsCallUnknownTool(t *testing.T) {
	h := newHarness(t)
	// Unknown tool names are protocol-level invalid params errors.
	raw := h.send(t, "tools/call", map[string]any{"name": "nope", "arguments": map[string]any{}})
	var errEnv struct {
		Error *struct {
			Code int `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &errEnv); err != nil {
		t.Fatalf("decode error envelope: %v", err)
	}
	if errEnv.Error == nil {
		t.Fatalf("expected JSON-RPC error for unknown tool, got: %s", string(raw))
	}
}

func TestUnknownMethod(t *testing.T) {
	h := newHarness(t)
	raw := h.send(t, "does/not/exist", nil)
	var errEnv struct {
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &errEnv); err != nil {
		t.Fatalf("decode error envelope: %v", err)
	}
	if errEnv.Error == nil || errEnv.Error.Code != -32601 {
		t.Fatalf("want method-not-found (-32601), got: %s", string(raw))
	}
}
