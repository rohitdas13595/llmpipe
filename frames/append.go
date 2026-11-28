package frames

// AppendMessage is a typed context message carried by LLMMessagesAppendFrame.
// It replaces the legacy map[string]any shape.
type AppendMessage struct {
	Role    string
	Content string
	// PartType/PartText carry a single extra multimodal part when needed.
	// Full multimodal history belongs on aggregate.Message via Append.
	PartType string
	PartMIME string
	PartURL  string
	PartData []byte
}

// LLMMessagesAppendFrame extends chat context without a full LLM run.
type LLMMessagesAppendFrame struct {
	Messages []AppendMessage
	// RunLLM requests an LLMRunFrame after the messages are appended.
	RunLLM bool
	// Uninterruptible so send-text / append-to-context survive a self-interrupt
	// queued in the same turn (RTVI run_immediately).
	Uninterruptible
	Meta
}

func (f *LLMMessagesAppendFrame) FrameKind() string { return KindLLMMessagesAppend }
