package adapters_test

import (
	"testing"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/adapters"
)

func TestParseGoldenStreamFixtures(t *testing.T) {
	cases := []struct {
		name      string
		lines     []string
		wantTypes []acp.EventType
		wantText  string
		wantTool  string
	}{
		{
			name: "claude_stream_json",
			lines: []string{
				`{"type":"system","subtype":"init","session_id":"abc"}`,
				`{"type":"assistant","message":{"content":[{"type":"tool_use","id":"tu_1","name":"Bash","input":{"command":"go test ./..."}},{"type":"text","text":"All tests passed."}]}}`,
				`{"type":"result","subtype":"success","is_error":false,"result":""}`,
			},
			wantTypes: []acp.EventType{acp.EventToolCall, acp.EventMessageDelta},
			wantText:  "All tests passed.",
			wantTool:  "Bash",
		},
		{
			name: "codex_exec_json",
			lines: []string{
				`{"type":"thread.started","thread_id":"th_1"}`,
				`{"type":"item.completed","item":{"id":"it_1","type":"command_execution","command":"git status"}}`,
				`{"type":"item.completed","item":{"id":"it_2","type":"agent_message","text":"Working tree is clean."}}`,
				`{"type":"turn.completed","usage":{"input_tokens":100,"output_tokens":20}}`,
			},
			wantTypes: []acp.EventType{acp.EventToolCall, acp.EventMessageDelta},
			wantText:  "Working tree is clean.",
			wantTool:  "git status",
		},
		{
			name: "opencode_run_json",
			lines: []string{
				`{"type":"part","part":{"type":"tool","id":"call_1","tool":"read_file"}}`,
				`{"type":"part","part":{"type":"text","text":"Done reading."}}`,
			},
			wantTypes: []acp.EventType{acp.EventToolCall, acp.EventMessageDelta},
			wantText:  "Done reading.",
			wantTool:  "read_file",
		},
		{
			name: "error_auth_json",
			lines: []string{
				`{"type":"error","message":"401 Unauthorized: invalid API key"}`,
			},
			wantTypes: []acp.EventType{acp.EventError},
		},
		{
			name: "plain_text_fallback",
			lines: []string{
				`plain response line`,
			},
			wantTypes: []acp.EventType{acp.EventMessageDelta},
			wantText:  "plain response line\n",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got []acp.Event
			for _, line := range tc.lines {
				got = append(got, adapters.ParseGenericStreamLine("sess-golden", []byte(line))...)
			}
			if len(got) != len(tc.wantTypes) {
				t.Fatalf("event count = %d, want %d (%+v)", len(got), len(tc.wantTypes), got)
			}
			for i, wantType := range tc.wantTypes {
				if got[i].Type != wantType {
					t.Errorf("event[%d].Type = %q, want %q", i, got[i].Type, wantType)
				}
				if got[i].SessionID != "sess-golden" {
					t.Errorf("event[%d].SessionID = %q, want sess-golden", i, got[i].SessionID)
				}
			}
			if tc.wantText != "" {
				var text string
				for _, ev := range got {
					if ev.Type == acp.EventMessageDelta {
						text += ev.Text
					}
				}
				if text != tc.wantText {
					t.Errorf("text = %q, want %q", text, tc.wantText)
				}
			}
			if tc.wantTool != "" {
				var tool string
				for _, ev := range got {
					if ev.Type == acp.EventToolCall && ev.ToolCall != nil {
						tool = ev.ToolCall.Name
					}
				}
				if tool != tc.wantTool {
					t.Errorf("tool = %q, want %q", tool, tc.wantTool)
				}
			}
		})
	}
}
