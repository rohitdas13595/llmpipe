package aggregate

import "sync"

// Strategy rewrites a transcript before it is sent to a model.
// Implementations may truncate, summarize, or drop old turns.
type Strategy func(msgs []Message) []Message

// ContextStore owns a conversation transcript and optional rewrite hooks.
type ContextStore interface {
	Append(m Message)
	AppendUser(text string)
	AppendAssistant(text string)
	AppendToolRound(content string, calls []ToolCall)
	SetToolResult(id, content string) bool
	// Messages returns the transcript after applying registered strategies.
	Messages() []Message
	// RawMessages returns the stored transcript without strategies.
	RawMessages() []Message
	SetStrategy(s Strategy)
}

// MemoryStore is an in-memory ContextStore.
type MemoryStore struct {
	mu       sync.Mutex
	msgs     []Message
	strategy Strategy
}

// NewMemoryStore returns an empty in-memory store. systemPrompt, when non-empty,
// is stored as the first system message.
func NewMemoryStore(systemPrompt string) *MemoryStore {
	s := &MemoryStore{}
	if systemPrompt != "" {
		s.msgs = append(s.msgs, Message{Role: RoleSystem, Content: systemPrompt})
	}
	return s
}

// SetStrategy installs a truncation / summarization hook.
func (s *MemoryStore) SetStrategy(st Strategy) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.strategy = st
	s.mu.Unlock()
}

// Append adds one message.
func (s *MemoryStore) Append(m Message) {
	if s == nil {
		return
	}
	m = cloneMessage(m)
	s.mu.Lock()
	s.msgs = append(s.msgs, m)
	s.mu.Unlock()
}

// AppendUser appends a user text turn.
func (s *MemoryStore) AppendUser(text string) {
	s.Append(Message{Role: RoleUser, Content: text, Parts: []Part{TextPart(text)}})
}

// AppendAssistant appends an assistant text turn.
func (s *MemoryStore) AppendAssistant(text string) {
	s.Append(Message{Role: RoleAssistant, Content: text, Parts: []Part{TextPart(text)}})
}

// AppendToolRound records an assistant tool-call message plus empty tool results.
func (s *MemoryStore) AppendToolRound(content string, calls []ToolCall) {
	if s == nil {
		return
	}
	copied := cloneCalls(calls)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.msgs = append(s.msgs, Message{Role: RoleAssistant, Content: content, ToolCalls: copied})
	for _, tc := range copied {
		s.msgs = append(s.msgs, Message{
			Role: RoleTool, ToolCallID: tc.ID, Name: tc.Name, Content: "",
		})
	}
}

// SetToolResult fills a tool-result placeholder by call id.
func (s *MemoryStore) SetToolResult(id, content string) bool {
	if s == nil || id == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.msgs {
		if s.msgs[i].Role == RoleTool && s.msgs[i].ToolCallID == id {
			s.msgs[i].Content = content
			return true
		}
	}
	return false
}

// RawMessages returns a copy of the stored transcript.
func (s *MemoryStore) RawMessages() []Message {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return cloneMessages(s.msgs)
}

// Messages returns the transcript after the strategy hook (if any).
func (s *MemoryStore) Messages() []Message {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	msgs := cloneMessages(s.msgs)
	st := s.strategy
	s.mu.Unlock()
	if st != nil {
		return st(msgs)
	}
	return msgs
}

func cloneMessages(in []Message) []Message {
	out := make([]Message, len(in))
	for i, m := range in {
		out[i] = cloneMessage(m)
	}
	return out
}

// MaxMessages keeps the leading system messages (if any) plus the last n
// non-system turns. n <= 0 disables the limit.
func MaxMessages(n int) Strategy {
	return func(msgs []Message) []Message {
		if n <= 0 || len(msgs) <= n {
			return msgs
		}
		var sys []Message
		var rest []Message
		for _, m := range msgs {
			if m.Role == RoleSystem && len(rest) == 0 {
				sys = append(sys, m)
				continue
			}
			rest = append(rest, m)
		}
		keep := n - len(sys)
		if keep < 0 {
			keep = 0
		}
		if len(rest) > keep {
			rest = rest[len(rest)-keep:]
		}
		return append(sys, rest...)
	}
}

// SummarizeOlder replaces turns before the last keepRecent with a single
// system note produced by summarize. keepRecent counts non-system messages.
func SummarizeOlder(keepRecent int, summarize func(older []Message) string) Strategy {
	return func(msgs []Message) []Message {
		if summarize == nil || keepRecent < 0 {
			return msgs
		}
		var sys []Message
		var rest []Message
		for _, m := range msgs {
			if m.Role == RoleSystem && len(rest) == 0 {
				sys = append(sys, m)
				continue
			}
			rest = append(rest, m)
		}
		if len(rest) <= keepRecent {
			return msgs
		}
		older := rest[:len(rest)-keepRecent]
		recent := rest[len(rest)-keepRecent:]
		note := summarize(older)
		out := append([]Message{}, sys...)
		if note != "" {
			out = append(out, Message{Role: RoleSystem, Content: note})
		}
		return append(out, recent...)
	}
}
