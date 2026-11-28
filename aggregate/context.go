// Package aggregate implements LLM context and user/assistant aggregators.
package aggregate

// LLMContext holds the chat transcript for the LLM stage.
// It embeds MemoryStore so callers can use ContextStore methods directly.
type LLMContext struct {
	*MemoryStore
}

// NewLLMContext returns a context with an optional system prompt.
func NewLLMContext(systemPrompt string) *LLMContext {
	return &LLMContext{MemoryStore: NewMemoryStore(systemPrompt)}
}

// Store returns the underlying ContextStore (always non-nil for a live context).
func (c *LLMContext) Store() ContextStore {
	if c == nil || c.MemoryStore == nil {
		return nil
	}
	return c.MemoryStore
}
