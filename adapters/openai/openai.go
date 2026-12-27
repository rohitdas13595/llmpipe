// Package openai converts context and tools for the Chat Completions API
// (OpenAI, Groq, Azure, and the other compatible backends).
package openai

import (
	"encoding/base64"

	"github.com/rohitdas13595/llmpipe/aggregate"
	"github.com/rohitdas13595/llmpipe/processors/tools"
)

// Chat is the Chat Completions adapter.
type Chat struct{}

// Messages returns the OpenAI messages array, including tool_calls, tool
// results, and multimodal content parts.
func (Chat) Messages(msgs []aggregate.Message) (any, error) {
	out := make([]map[string]any, len(msgs))
	for i, m := range msgs {
		out[i] = wireMessage(m)
	}
	return out, nil
}

func wireMessage(m aggregate.Message) map[string]any {
	out := map[string]any{"role": string(m.Role)}
	if m.Role == aggregate.RoleAssistant && len(m.ToolCalls) > 0 {
		out["content"] = contentField(m)
		calls := make([]any, len(m.ToolCalls))
		for i, tc := range m.ToolCalls {
			args := string(tc.Args)
			if args == "" {
				args = "{}"
			}
			calls[i] = map[string]any{
				"id":   tc.ID,
				"type": "function",
				"function": map[string]any{
					"name":      tc.Name,
					"arguments": args,
				},
			}
		}
		out["tool_calls"] = calls
		return out
	}
	if content := multimodalContent(m); content != nil {
		out["content"] = content
	} else {
		out["content"] = m.TextContent()
	}
	if m.ToolCallID != "" {
		out["tool_call_id"] = m.ToolCallID
	}
	if m.Name != "" {
		out["name"] = m.Name
	}
	return out
}

func contentField(m aggregate.Message) any {
	text := m.TextContent()
	if text == "" {
		return nil
	}
	return text
}

func multimodalContent(m aggregate.Message) any {
	if len(m.Parts) == 0 {
		return nil
	}
	onlyText := true
	for _, p := range m.Parts {
		if p.Type != aggregate.PartText {
			onlyText = false
			break
		}
	}
	if onlyText {
		return nil
	}
	parts := make([]any, 0, len(m.Parts))
	for _, p := range m.Parts {
		switch p.Type {
		case aggregate.PartText:
			parts = append(parts, map[string]any{"type": "text", "text": p.Text})
		case aggregate.PartImage:
			url := p.URL
			if url == "" && len(p.Data) > 0 {
				mime := p.MIMEType
				if mime == "" {
					mime = "image/png"
				}
				url = "data:" + mime + ";base64," + base64.StdEncoding.EncodeToString(p.Data)
			}
			parts = append(parts, map[string]any{
				"type": "image_url",
				"image_url": map[string]any{"url": url},
			})
		case aggregate.PartAudio:
			mime := p.MIMEType
			if mime == "" {
				mime = "audio/wav"
			}
			parts = append(parts, map[string]any{
				"type": "input_audio",
				"input_audio": map[string]any{
					"data":   base64.StdEncoding.EncodeToString(p.Data),
					"format": mime,
				},
			})
		}
	}
	if len(parts) == 0 {
		return nil
	}
	return parts
}

// Tools returns tools[{type:function, function:{name,description,parameters}}].
func (Chat) Tools(s tools.Schema) (any, error) {
	out := make([]map[string]any, len(s.Functions))
	for i, fn := range s.Functions {
		out[i] = map[string]any{
			"type": "function",
			"function": map[string]any{
				"name":        fn.Name,
				"description": fn.Description,
				"parameters":  tools.NormalizeParameters(fn.Parameters),
			},
		}
	}
	return out, nil
}
