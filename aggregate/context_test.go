package aggregate

import (
	"encoding/json"
	"testing"
)

func TestNewLLMContextSystemPrompt(t *testing.T) {
	c := NewLLMContext("be nice")
	msgs := c.Messages()
	if len(msgs) != 1 {
		t.Fatalf("len = %d", len(msgs))
	}
	if msgs[0].Role != RoleSystem || msgs[0].Content != "be nice" {
		t.Fatalf("msg = %#v", msgs[0])
	}
}

func TestNewLLMContextEmptySystem(t *testing.T) {
	c := NewLLMContext("")
	if len(c.Messages()) != 0 {
		t.Fatalf("expected no messages, got %d", len(c.Messages()))
	}
}

func TestToolRound(t *testing.T) {
	c := NewLLMContext("sys")
	c.AppendToolRound("", []ToolCall{{
		ID: "call_1", Name: "get_weather", Args: json.RawMessage(`{"location":"Paris"}`),
	}})
	if !c.SetToolResult("call_1", "sun") {
		t.Fatal("missing placeholder")
	}
	msgs := c.Messages()
	if len(msgs) != 3 || msgs[1].Role != RoleAssistant || len(msgs[1].ToolCalls) != 1 {
		t.Fatalf("messages = %#v", msgs)
	}
	if msgs[2].Role != RoleTool || msgs[2].Content != "sun" || msgs[2].ToolCallID != "call_1" {
		t.Fatalf("tool message = %#v", msgs[2])
	}
	// Mutating a returned slice must not change the stored transcript.
	msgs[2].Content = "mutated"
	if c.Messages()[2].Content != "sun" {
		t.Fatal("messages alias")
	}
}

func TestLLMContextMessagesIsPointInTime(t *testing.T) {
	c := NewLLMContext("")
	c.AppendUser("u1")
	s1 := c.Messages()
	c.AppendUser("u2")
	if len(s1) != 1 {
		t.Fatalf("earlier snapshot len = %d, want 1", len(s1))
	}
	s2 := c.Messages()
	if len(s2) != 2 {
		t.Fatalf("later snapshot len = %d, want 2", len(s2))
	}
}

func TestPartsAndStrategy(t *testing.T) {
	store := NewMemoryStore("sys")
	store.Append(Message{
		Role: RoleUser,
		Parts: []Part{
			TextPart("look"),
			ImagePart("image/png", []byte{1, 2, 3}),
		},
	})
	store.AppendUser("two")
	store.AppendUser("three")
	store.SetStrategy(MaxMessages(2)) // system + last 1 non-system? n=2 total with sys
	msgs := store.Messages()
	// MaxMessages(2): keep sys + 1 recent non-system
	if len(msgs) != 2 || msgs[0].Role != RoleSystem || msgs[1].Content != "three" {
		t.Fatalf("truncated = %#v", msgs)
	}
	raw := store.RawMessages()
	if len(raw) != 4 {
		t.Fatalf("raw len = %d", len(raw))
	}
	if len(raw[1].Parts) != 2 || raw[1].Parts[1].Type != PartImage {
		t.Fatalf("parts = %#v", raw[1].Parts)
	}
}

func TestSummarizeOlder(t *testing.T) {
	store := NewMemoryStore("sys")
	store.AppendUser("a")
	store.AppendUser("b")
	store.AppendUser("c")
	store.SetStrategy(SummarizeOlder(1, func(older []Message) string {
		return "summary of " + older[0].Content
	}))
	msgs := store.Messages()
	if len(msgs) != 3 { // sys + summary + c
		t.Fatalf("len = %d %#v", len(msgs), msgs)
	}
	if msgs[1].Content != "summary of a" || msgs[2].Content != "c" {
		t.Fatalf("%#v", msgs)
	}
}
