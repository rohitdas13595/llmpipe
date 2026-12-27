package aggregate

import "encoding/json"

// Role is the author of a context message.
type Role string

const (
	RoleSystem    Role = "system"
	RoleUser      Role = "user"
	RoleAssistant Role = "assistant"
	RoleTool      Role = "tool"
)

// ToolCall is one function call attached to an assistant message.
type ToolCall struct {
	ID   string
	Name string
	Args json.RawMessage
}

// Message is one turn of LLM context. Tool fields are set only for the roles
// that use them: ToolCalls on an assistant message, ToolCallID and Name on a
// tool result. Parts carries multimodal content; Content is the plain-text
// convenience field (and the fallback when Parts is empty).
type Message struct {
	Role       Role
	Content    string
	Parts      []Part
	ToolCalls  []ToolCall
	ToolCallID string
	Name       string
}

func cloneRaw(b json.RawMessage) json.RawMessage {
	if b == nil {
		return nil
	}
	out := make(json.RawMessage, len(b))
	copy(out, b)
	return out
}

func cloneCalls(in []ToolCall) []ToolCall {
	if len(in) == 0 {
		return nil
	}
	out := make([]ToolCall, len(in))
	for i, tc := range in {
		out[i] = ToolCall{ID: tc.ID, Name: tc.Name, Args: cloneRaw(tc.Args)}
	}
	return out
}

func cloneMessage(m Message) Message {
	m.ToolCalls = cloneCalls(m.ToolCalls)
	m.Parts = cloneParts(m.Parts)
	return m
}
