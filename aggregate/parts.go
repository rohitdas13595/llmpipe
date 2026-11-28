package aggregate

import "encoding/json"

// PartType identifies a multimodal content part.
type PartType string

const (
	PartText       PartType = "text"
	PartImage      PartType = "image"
	PartAudio      PartType = "audio"
	PartToolCall   PartType = "tool_call"
	PartToolResult PartType = "tool_result"
)

// Part is one piece of multimodal message content.
type Part struct {
	Type PartType

	// Text is set for PartText.
	Text string

	// MIMEType and Data are set for PartImage / PartAudio (raw bytes).
	MIMEType string
	Data     []byte
	// URL is an alternative to Data for remote media.
	URL string

	// Tool call / result fields.
	ToolCallID string
	Name       string
	Args       json.RawMessage
	Result     string
}

// TextPart returns a text content part.
func TextPart(text string) Part { return Part{Type: PartText, Text: text} }

// ImagePart returns an inline image part.
func ImagePart(mime string, data []byte) Part {
	return Part{Type: PartImage, MIMEType: mime, Data: append([]byte(nil), data...)}
}

// AudioPart returns an inline audio part.
func AudioPart(mime string, data []byte) Part {
	return Part{Type: PartAudio, MIMEType: mime, Data: append([]byte(nil), data...)}
}

// TextContent returns the concatenated text of text parts, or Content if Parts
// is empty.
func (m Message) TextContent() string {
	if len(m.Parts) == 0 {
		return m.Content
	}
	var out string
	for _, p := range m.Parts {
		if p.Type == PartText {
			out += p.Text
		}
	}
	if out == "" {
		return m.Content
	}
	return out
}

func cloneParts(in []Part) []Part {
	if len(in) == 0 {
		return nil
	}
	out := make([]Part, len(in))
	for i, p := range in {
		out[i] = p
		if p.Data != nil {
			out[i].Data = append([]byte(nil), p.Data...)
		}
		out[i].Args = cloneRaw(p.Args)
	}
	return out
}
