// Package anthropic converts context and tools for the Claude Messages API.
package anthropic

import (
	"encoding/base64"
	"encoding/json"
	"strings"

	"github.com/rohitdas13595/llmpipe/aggregate"
	"github.com/rohitdas13595/llmpipe/processors/tools"
)

// Messages is the Claude adapter.
type Messages struct{}

// Prompt is the system string plus the messages array.
type Prompt struct {
	System   string           `json:"system,omitempty"`
	Messages []map[string]any `json:"messages"`
}

// Messages splits system text out and groups tool results into one user turn.
func (Messages) Messages(msgs []aggregate.Message) (any, error) {
	var sys strings.Builder
	var out []map[string]any
	var pending []any
	flush := func() {
		if len(pending) == 0 {
			return
		}
		out = append(out, map[string]any{"role": "user", "content": pending})
		pending = nil
	}
	for _, m := range msgs {
		switch m.Role {
		case aggregate.RoleSystem:
			if sys.Len() > 0 {
				sys.WriteByte('\n')
			}
			sys.WriteString(m.TextContent())
		case aggregate.RoleTool:
			pending = append(pending, map[string]any{
				"type":        "tool_result",
				"tool_use_id": m.ToolCallID,
				"content":     m.TextContent(),
			})
		case aggregate.RoleAssistant:
			flush()
			out = append(out, assistantWire(m))
		default:
			flush()
			out = append(out, map[string]any{"role": "user", "content": userContent(m)})
		}
	}
	flush()
	if out == nil {
		out = []map[string]any{}
	}
	return Prompt{System: sys.String(), Messages: out}, nil
}

func userContent(m aggregate.Message) any {
	if len(m.Parts) == 0 {
		return m.Content
	}
	onlyText := true
	for _, p := range m.Parts {
		if p.Type != aggregate.PartText {
			onlyText = false
			break
		}
	}
	if onlyText {
		return m.TextContent()
	}
	blocks := make([]any, 0, len(m.Parts))
	for _, p := range m.Parts {
		switch p.Type {
		case aggregate.PartText:
			blocks = append(blocks, map[string]any{"type": "text", "text": p.Text})
		case aggregate.PartImage:
			src := map[string]any{"media_type": p.MIMEType}
			if p.MIMEType == "" {
				src["media_type"] = "image/png"
			}
			if p.URL != "" {
				src["type"] = "url"
				src["url"] = p.URL
			} else {
				src["type"] = "base64"
				src["data"] = base64.StdEncoding.EncodeToString(p.Data)
			}
			blocks = append(blocks, map[string]any{"type": "image", "source": src})
		case aggregate.PartAudio:
			blocks = append(blocks, map[string]any{
				"type": "text",
				"text": "[audio content omitted]",
			})
		}
	}
	return blocks
}

func assistantWire(m aggregate.Message) map[string]any {
	if len(m.ToolCalls) == 0 {
		return map[string]any{"role": "assistant", "content": m.TextContent()}
	}
	blocks := make([]any, 0, 1+len(m.ToolCalls))
	if text := m.TextContent(); text != "" {
		blocks = append(blocks, map[string]any{"type": "text", "text": text})
	}
	for _, tc := range m.ToolCalls {
		blocks = append(blocks, map[string]any{
			"type":  "tool_use",
			"id":    tc.ID,
			"name":  tc.Name,
			"input": object(tc.Args),
		})
	}
	return map[string]any{"role": "assistant", "content": blocks}
}

func object(raw json.RawMessage) any {
	if len(raw) == 0 {
		return map[string]any{}
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil || v == nil {
		return map[string]any{}
	}
	if _, ok := v.(map[string]any); !ok {
		return map[string]any{"value": v}
	}
	return v
}

// Tools returns tools[{name,description,input_schema}].
func (Messages) Tools(s tools.Schema) (any, error) {
	out := make([]map[string]any, len(s.Functions))
	for i, fn := range s.Functions {
		out[i] = map[string]any{
			"name":         fn.Name,
			"description":  fn.Description,
			"input_schema": tools.NormalizeParameters(fn.Parameters),
		}
	}
	return out, nil
}
