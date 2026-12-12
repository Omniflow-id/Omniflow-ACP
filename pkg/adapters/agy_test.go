package adapters

import (
	"strings"
	"testing"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

// Lines captured from agy 1.5.30 `--output-format stream-json`.
func TestParseAgyStreamLine(t *testing.T) {
	lines := []string{
		`{"event":"init","conversation_id":"c1","init":{"cwd":"/tmp","tools":["run_command"]}}`,
		`{"event":"step_update","step_update":{"conversation_id":"c1","step_index":0,"state":"DONE","step_type":"user_input"}}`,
		`{"event":"step_update","step_update":{"conversation_id":"c1","step_index":2,"state":"ACTIVE","step_type":"agent_response","text_delta":"pong"}}`,
		`{"event":"step_update","step_update":{"conversation_id":"c1","step_index":2,"state":"DONE","step_type":"agent_response","text_delta":"\n"}}`,
		`{"event":"result","result":{"conversation_id":"c1","status":"SUCCESS","response":"pong\n"}}`,
	}
	var text strings.Builder
	for _, line := range lines {
		for _, ev := range parseAgyStreamLine("s", []byte(line)) {
			if ev.Type != acp.EventMessageDelta {
				t.Fatalf("unexpected event %s for %s", ev.Type, line)
			}
			text.WriteString(ev.Text)
		}
	}
	if text.String() != "pong\n" {
		t.Fatalf("text = %q, want %q", text.String(), "pong\n")
	}

	failed := parseAgyStreamLine("s", []byte(`{"event":"result","result":{"status":"FAILED","response":"quota exceeded"}}`))
	if len(failed) != 1 || failed[0].Type != acp.EventError || !strings.Contains(failed[0].Error.Message, "quota exceeded") {
		t.Fatalf("failed result = %+v, want one error event", failed)
	}

	legacy := parseAgyStreamLine("s", []byte(`{"type":"assistant","message":{"content":[{"type":"text","text":"hi"}]}}`))
	if len(legacy) != 1 || legacy[0].Text != "hi" {
		t.Fatalf("legacy line = %+v, want generic parser output", legacy)
	}
}
