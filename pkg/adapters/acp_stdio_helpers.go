package adapters

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
)

func serializeMCPServers(servers []acp.MCPServer) []any {
	if len(servers) == 0 {
		return []any{}
	}
	out := make([]any, 0, len(servers))
	for _, s := range servers {
		if strings.TrimSpace(s.URL) != "" {
			out = append(out, map[string]any{
				"type": "http",
				"name": s.Name,
				"url":  s.URL,
			})
			continue
		}
		envList := make([]map[string]string, 0, len(s.Env))
		for k, v := range s.Env {
			envList = append(envList, map[string]string{"name": k, "value": v})
		}
		args := s.Args
		if args == nil {
			args = []string{}
		}
		out = append(out, map[string]any{
			"name":    s.Name,
			"command": s.Command,
			"args":    args,
			"env":     envList,
		})
	}
	return out
}

func buildACPPromptBlocks(req acp.Request) ([]map[string]any, error) {
	text := req.Prompt
	if sys := strings.TrimSpace(req.SystemPrompt); sys != "" {
		text = sys + "\n\n" + text
	}
	blocks := []map[string]any{
		{
			"type": "text",
			"text": text,
		},
	}
	for _, imgPath := range req.Images {
		data, err := os.ReadFile(imgPath)
		if err != nil {
			return nil, fmt.Errorf("read image %q: %w", imgPath, err)
		}
		mimeType := http.DetectContentType(data)
		blocks = append(blocks, map[string]any{
			"type":     "image",
			"data":     base64.StdEncoding.EncodeToString(data),
			"mimeType": mimeType,
		})
	}
	return blocks, nil
}

func parseSessionModels(raw json.RawMessage) ([]acp.ModelInfo, string, map[string]bool) {
	if len(raw) == 0 {
		return nil, "", nil
	}
	var payload struct {
		Models struct {
			CurrentModelID  string `json:"currentModelId"`
			AvailableModels []struct {
				ModelID     string `json:"modelId"`
				ID          string `json:"id"`
				Name        string `json:"name"`
				Description string `json:"description"`
			} `json:"availableModels"`
		} `json:"models"`
		ConfigOptions []struct {
			ID           string `json:"id"`
			Category     string `json:"category"`
			CurrentValue string `json:"currentValue"`
			Options      []struct {
				Value       string `json:"value"`
				Name        string `json:"name"`
				Description string `json:"description"`
			} `json:"options"`
		} `json:"configOptions"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, "", nil
	}

	seen := make(map[string]bool)
	var models []acp.ModelInfo

	for _, m := range payload.Models.AvailableModels {
		id := strings.TrimSpace(m.ModelID)
		if id == "" {
			id = strings.TrimSpace(m.ID)
		}
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		models = append(models, acp.ModelInfo{
			ID:          id,
			Name:        m.Name,
			Description: m.Description,
			Current:     id == payload.Models.CurrentModelID,
		})
	}

	var cfgOptID string
	cfgValues := make(map[string]bool)
	for _, opt := range payload.ConfigOptions {
		if strings.EqualFold(opt.Category, "model") || strings.EqualFold(opt.ID, "model") {
			cfgOptID = opt.ID
			for _, v := range opt.Options {
				id := strings.TrimSpace(v.Value)
				if id == "" {
					continue
				}
				cfgValues[id] = true
				if !seen[id] {
					seen[id] = true
					models = append(models, acp.ModelInfo{
						ID:          id,
						Name:        v.Name,
						Description: v.Description,
						Current:     id == opt.CurrentValue,
					})
				}
			}
		}
	}

	return models, cfgOptID, cfgValues
}

func parsePromptUsage(raw json.RawMessage) *acp.Usage {
	if len(raw) == 0 {
		return nil
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil
	}
	if uObj, ok := obj["usage"].(map[string]any); ok {
		return parseUsageObject(uObj)
	}
	return nil
}

func parseUsageObject(m map[string]any) *acp.Usage {
	in := extractInt(m, "inputTokens", "input_tokens")
	out := extractInt(m, "outputTokens", "output_tokens")
	cacheR := extractInt(m, "cachedReadTokens", "cache_read_tokens", "cacheReadTokens")
	cacheW := extractInt(m, "cachedWriteTokens", "cache_write_tokens", "cacheWriteTokens")
	cost := extractFloat(m, "costUsd", "cost_usd", "cost")
	if costObj, ok := m["cost"].(map[string]any); ok {
		if amt := extractFloat(costObj, "amount", "usd"); amt > 0 {
			cost = amt
		}
	}
	if in == 0 && out == 0 && cacheR == 0 && cacheW == 0 && cost == 0 {
		return nil
	}
	return &acp.Usage{
		InputTokens:      in,
		OutputTokens:     out,
		CacheReadTokens:  cacheR,
		CacheWriteTokens: cacheW,
		CostUSD:          cost,
	}
}

func extractInt(m map[string]any, keys ...string) int {
	for _, k := range keys {
		if v, ok := m[k].(float64); ok {
			return int(v)
		}
	}
	return 0
}

func extractFloat(m map[string]any, keys ...string) float64 {
	for _, k := range keys {
		if v, ok := m[k].(float64); ok {
			return v
		}
	}
	return 0
}
