package frames

// KindInputDTMF is a telephony keypad press from the carrier media stream.
const KindInputDTMF = "InputDTMF"

// KindStreamEvent covers provider start/stop/mark control events that are not
// audio but still useful to the pipeline (logging, hang-up, playback marks).
const KindStreamEvent = "StreamEvent"

// InputDTMFFrame is one DTMF digit from Twilio / Telnyx / Plivo.
type InputDTMFFrame struct {
	Digit string
	System
	Meta
}

func (f *InputDTMFFrame) FrameKind() string { return KindInputDTMF }

// StreamEventFrame carries a telephony control event (start, stop, mark).
type StreamEventFrame struct {
	Event    string // start, stop, mark
	StreamID string
	MarkName string
	Raw      string // original JSON, for debugging
	System
	Meta
}

func (f *StreamEventFrame) FrameKind() string { return KindStreamEvent }
