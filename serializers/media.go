package serializers

import "github.com/rohitdas13595/llmpipe/frames"

// MediaSerializer is a telephony FrameSerializer that also knows how to turn
// paced PCM into provider media messages and how to clear the carrier buffer.
type MediaSerializer interface {
	Serializer
	// ClearPayload is the websocket text message that empties the provider's
	// playback buffer (Twilio/Telnyx "clear", Plivo "clearAudio").
	ClearPayload() []byte
	// ProviderSampleRate is the rate the carrier uses on the wire (usually 8000).
	ProviderSampleRate() int
	// PipelineSampleRate is the PCM rate InputAudioRawFrame carries after decode.
	PipelineSampleRate() int
}

// IsClearFrame reports whether f is the barge-in signal that should become a
// provider clear message.
func IsClearFrame(f frames.Frame) bool {
	switch fr := f.(type) {
	case *frames.InterruptionFrame:
		return true
	case *frames.OutputTransportMessageUrgentFrame:
		return fr.Data == frames.TransportClearPayload
	default:
		return false
	}
}
