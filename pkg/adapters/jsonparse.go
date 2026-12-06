package adapters

import (
	"bytes"
	"encoding/json"
	"strings"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

// ParseGenericStreamLine normalizes common NDJSON/JSON-stream events emitted by
// AI coding CLIs into unified acp.Event values. Non-JSON lines are emitted as
// plain text message.delta events.
func ParseGenericStreamLine(sessionID string, line []byte) []acp.Event {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		return nil
	}

	now := time.Now().UTC()
	if trimmed[0] != '{' {
		return []acp.Event{{
			Type:      acp.EventMessageDelta,
			SessionID: sessionID,
			Timestamp: now,
			Text:      string(line) + "\n",
		}}
	}

	var obj map[string]any
	if err := json.Unmarshal(trimmed, &obj); err != nil {
		return []acp.Event{{
			Type:      acp.EventMessageDelta,
			SessionID: sessionID,
			Timestamp: now,
			Text:      string(line) + "\n",
		}}
	}

	rawCopy := make(json.RawMessage, len(trimmed))
	copy(rawCopy, trimmed)

	evType, _ := obj["type"].(string)
	evTypeLower := strings.ToLower(evType)

	// Error events
	if evTypeLower == "error" || evTypeLower == "turn.failed" || evTypeLower == "failed" {
		msg := extractString(obj, "message", "error", "detail")
		if msg == "" {
			if errObj, ok := obj["error"].(map[string]any); ok {
				msg = extractString(errObj, "message", "detail", "type")
			}
		}
		if msg == "" {
			msg = string(trimmed)
		}
		code := acp.CodeInternal
		var cause error
		if looksLikeAuthError(msg) {
			code = acp.CodeAuthFailed
			cause = acp.ErrAuthFailed
		}
		return []acp.Event{{
			Type:      acp.EventError,
			SessionID: sessionID,
			Timestamp: now,
			Error:     acp.NewError(code, msg, cause),
			Raw:       rawCopy,
		}}
	}

	// Tool approval events
	if strings.Contains(evTypeLower, "approval") || strings.Contains(evTypeLower, "permission") {
		name := extractString(obj, "tool", "name", "tool_name")
		if name == "" {
			name = "unknown_tool"
		}
		return []acp.Event{{
			Type:      acp.EventToolApprovalRequired,
			SessionID: sessionID,
			Timestamp: now,
			ToolCall: &acp.ToolCallPayload{
				ID:     extractString(obj, "id", "call_id"),
				Name:   name,
				Reason: extractString(obj, "reason", "message"),
			},
			Raw: rawCopy,
		}}
	}

	// Tool call events
	if evTypeLower == "tool_use" || evTypeLower == "tool_call" || evTypeLower == "tool.call" || evTypeLower == "command_execution" {
		name := extractString(obj, "name", "tool", "tool_name")
		if name == "" {
			name = evType
		}
		var argsRaw json.RawMessage
		if input, ok := obj["input"]; ok {
			if b, err := json.Marshal(input); err == nil {
				argsRaw = b
			}
		} else if args, ok := obj["arguments"]; ok {
			if b, err := json.Marshal(args); err == nil {
				argsRaw = b
			}
		}
		return []acp.Event{{
			Type:      acp.EventToolCall,
			SessionID: sessionID,
			Timestamp: now,
			ToolCall: &acp.ToolCallPayload{
				ID:        extractString(obj, "id", "call_id"),
				Name:      name,
				Arguments: argsRaw,
			},
			Raw: rawCopy,
		}}
	}

	// Nested item events (e.g., Codex exec --json: {"type":"item.completed","item":{...}})
	if item, ok := obj["item"].(map[string]any); ok {
		itemType, _ := item["type"].(string)
		switch strings.ToLower(itemType) {
		case "agent_message", "message", "text":
			if text := extractNestedText(item); text != "" {
				return []acp.Event{{
					Type:      acp.EventMessageDelta,
					SessionID: sessionID,
					Timestamp: now,
					Text:      text,
					Raw:       rawCopy,
				}}
			}
		case "command_execution", "tool_call", "function_call", "mcp_tool_call":
			name := extractString(item, "name", "command", "tool")
			if name == "" {
				name = itemType
			}
			var argsRaw json.RawMessage
			if b, err := json.Marshal(item); err == nil {
				argsRaw = b
			}
			return []acp.Event{{
				Type:      acp.EventToolCall,
				SessionID: sessionID,
				Timestamp: now,
				ToolCall: &acp.ToolCallPayload{
					ID:        extractString(item, "id"),
					Name:      name,
					Arguments: argsRaw,
				},
				Raw: rawCopy,
			}}
		}
	}

	// Claude / Agy stream-json assistant message with content blocks
	if msgObj, ok := obj["message"].(map[string]any); ok {
		if events := extractContentBlocks(sessionID, now, msgObj, rawCopy); len(events) > 0 {
			return events
		}
	}

	// Streaming delta objects (Claude content_block_delta, OpenCode part, Pi/OMP message_update)
	if deltaObj, ok := obj["delta"].(map[string]any); ok {
		if text := extractString(deltaObj, "text", "delta", "content"); text != "" {
			return []acp.Event{{
				Type:      acp.EventMessageDelta,
				SessionID: sessionID,
				Timestamp: now,
				Text:      text,
				Raw:       rawCopy,
			}}
		}
	}
	if partObj, ok := obj["part"].(map[string]any); ok {
		partType, _ := partObj["type"].(string)
		if partType == "tool" || partType == "tool-invocation" {
			return []acp.Event{{
				Type:      acp.EventToolCall,
				SessionID: sessionID,
				Timestamp: now,
				ToolCall: &acp.ToolCallPayload{
					ID:   extractString(partObj, "id", "callID"),
					Name: extractString(partObj, "tool", "name"),
				},
				Raw: rawCopy,
			}}
		}
		if text := extractString(partObj, "text", "content"); text != "" {
			return []acp.Event{{
				Type:      acp.EventMessageDelta,
				SessionID: sessionID,
				Timestamp: now,
				Text:      text,
				Raw:       rawCopy,
			}}
		}
	}

	// Result / completion summary with optional final text (do not emit terminal here;
	// CLIAdapter guarantees exactly one terminal event on process exit).
	if evTypeLower == "result" || evTypeLower == "turn.completed" || evTypeLower == "done" {
		if isErr, _ := obj["is_error"].(bool); isErr {
			msg := extractString(obj, "result", "error", "message")
			if msg == "" {
				msg = "agent reported error result"
			}
			return []acp.Event{{
				Type:      acp.EventError,
				SessionID: sessionID,
				Timestamp: now,
				Error:     acp.NewError(acp.CodeInternal, msg, nil),
				Raw:       rawCopy,
			}}
		}
		if text := extractString(obj, "result", "text", "output"); text != "" {
			return []acp.Event{{
				Type:      acp.EventMessageDelta,
				SessionID: sessionID,
				Timestamp: now,
				Text:      text,
				Raw:       rawCopy,
			}}
		}
		return nil
	}

	// Direct text fields on top-level event
	if text := extractString(obj, "text", "content", "delta", "output"); text != "" {
		return []acp.Event{{
			Type:      acp.EventMessageDelta,
			SessionID: sessionID,
			Timestamp: now,
			Text:      text,
			Raw:       rawCopy,
		}}
	}

	return nil
}

func extractContentBlocks(sessionID string, now time.Time, msgObj map[string]any, raw json.RawMessage) []acp.Event {
	blocks, ok := msgObj["content"].([]any)
	if !ok {
		if s, ok := msgObj["content"].(string); ok && s != "" {
			return []acp.Event{{
				Type:      acp.EventMessageDelta,
				SessionID: sessionID,
				Timestamp: now,
				Text:      s,
				Raw:       raw,
			}}
		}
		return nil
	}
	var out []acp.Event
	for _, b := range blocks {
		bm, ok := b.(map[string]any)
		if !ok {
			continue
		}
		bType, _ := bm["type"].(string)
		switch bType {
		case "text":
			if text, _ := bm["text"].(string); text != "" {
				out = append(out, acp.Event{
					Type:      acp.EventMessageDelta,
					SessionID: sessionID,
					Timestamp: now,
					Text:      text,
					Raw:       raw,
				})
			}
		case "tool_use":
			var argsRaw json.RawMessage
			if inp, ok := bm["input"]; ok {
				if encoded, err := json.Marshal(inp); err == nil {
					argsRaw = encoded
				}
			}
			out = append(out, acp.Event{
				Type:      acp.EventToolCall,
				SessionID: sessionID,
				Timestamp: now,
				ToolCall: &acp.ToolCallPayload{
					ID:        extractString(bm, "id"),
					Name:      extractString(bm, "name"),
					Arguments: argsRaw,
				},
				Raw: raw,
			})
		}
	}
	return out
}

func extractNestedText(m map[string]any) string {
	if s := extractString(m, "text", "content", "message"); s != "" {
		return s
	}
	if blocks, ok := m["content"].([]any); ok {
		var sb strings.Builder
		for _, b := range blocks {
			if bm, ok := b.(map[string]any); ok {
				if t := extractString(bm, "text"); t != "" {
					sb.WriteString(t)
				}
			}
		}
		return sb.String()
	}
	return ""
}

func extractString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k].(string); ok && v != "" {
			return v
		}
	}
	return ""
}

func looksLikeAuthError(s string) bool {
	lower := strings.ToLower(s)
	patterns := []string{
		"unauthorized",
		"authentication failed",
		"auth failed",
		"invalid api key",
		"missing api key",
		"api key not set",
		"not logged in",
		"please login",
		"run /login",
		"401",
		"forbidden",
	}
	for _, p := range patterns {
		if strings.Contains(lower, p) {
			return true
		}
	}
	return false
}
