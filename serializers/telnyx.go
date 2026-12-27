// Portions derived from Pipecat (https://github.com/pipecat-ai/pipecat),
// src/pipecat/serializers/telnyx.py
// Copyright (c) 2024–2026, Daily. BSD 2-Clause (see THIRD_PARTY_NOTICES.md).
// Modifications Copyright (c) 2026 Rohit Kumar Das, AGPL-3.0.

package serializers

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/rohitdas13595/llmpipe/frames"
	"github.com/rohitdas13595/llmpipe/internal/g711"
	"github.com/rohitdas13595/llmpipe/internal/resample"
)

// Encoding names for Telnyx media streams.
const (
	EncodingPCMU = "PCMU"
	EncodingPCMA = "PCMA"
)

// Telnyx encodes and decodes Telnyx Media Streams WebSocket JSON.
type Telnyx struct {
	StreamID     string
	ProviderRate int
	PipelineRate int
	// InboundEncoding is what we send to Telnyx (their "inbound" from caller's view).
	InboundEncoding string
	// OutboundEncoding is what Telnyx sends us.
	OutboundEncoding string
}

// NewTelnyx returns a Telnyx serializer. encoding is PCMU or PCMA.
func NewTelnyx(streamID, encoding string, pipelineRate int) *Telnyx {
	if pipelineRate <= 0 {
		pipelineRate = 16000
	}
	encoding = strings.ToUpper(encoding)
	if encoding == "" {
		encoding = EncodingPCMU
	}
	return &Telnyx{
		StreamID:         streamID,
		ProviderRate:     8000,
		PipelineRate:     pipelineRate,
		InboundEncoding:  encoding,
		OutboundEncoding: encoding,
	}
}

func (t *Telnyx) rates() (prov, pipe int) {
	prov, pipe = t.ProviderRate, t.PipelineRate
	if prov <= 0 {
		prov = 8000
	}
	if pipe <= 0 {
		pipe = 16000
	}
	return prov, pipe
}

// ProviderSampleRate implements MediaSerializer.
func (t *Telnyx) ProviderSampleRate() int { p, _ := t.rates(); return p }

// PipelineSampleRate implements MediaSerializer.
func (t *Telnyx) PipelineSampleRate() int { _, p := t.rates(); return p }

// ClearPayload implements MediaSerializer.
func (t *Telnyx) ClearPayload() []byte {
	b, _ := json.Marshal(map[string]any{"event": "clear"})
	return b
}

// Serialize converts frames to Telnyx Media Streams messages.
func (t *Telnyx) Serialize(f frames.Frame) ([]byte, error) {
	if IsClearFrame(f) {
		return t.ClearPayload(), nil
	}
	switch fr := f.(type) {
	case *frames.TTSAudioRawFrame:
		return t.serializeAudio(fr.Audio, fr.SampleRate)
	case *frames.OutputTransportMessageFrame:
		return []byte(fr.Data), nil
	case *frames.OutputTransportMessageUrgentFrame:
		return []byte(fr.Data), nil
	}
	return nil, unsupportedType(f)
}

func (t *Telnyx) serializeAudio(pcm []byte, sampleRate int) ([]byte, error) {
	prov, _ := t.rates()
	if sampleRate <= 0 {
		sampleRate = t.PipelineSampleRate()
	}
	if sampleRate != prov {
		pcm = resample.SincS16LE(pcm, sampleRate, prov)
	}
	if len(pcm) == 0 {
		return nil, nil
	}
	var coded []byte
	switch strings.ToUpper(t.InboundEncoding) {
	case EncodingPCMA:
		coded = g711.PCMToAlaw(pcm)
	default:
		coded = g711.PCMToUlaw(pcm)
	}
	payload := base64.StdEncoding.EncodeToString(coded)
	return json.Marshal(map[string]any{
		"event": "media",
		"media": map[string]any{"payload": payload},
	})
}

// Deserialize converts a Telnyx Media Streams message into a frame.
func (t *Telnyx) Deserialize(b []byte) (frames.Frame, error) {
	var msg map[string]any
	if err := json.Unmarshal(b, &msg); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrDecode, err)
	}
	event, _ := msg["event"].(string)
	switch event {
	case "connected", "start":
		if sid, _ := msg["stream_id"].(string); sid != "" {
			t.StreamID = sid
		}
		if sid, _ := msg["streamId"].(string); sid != "" {
			t.StreamID = sid
		}
		return &frames.StreamEventFrame{Event: event, StreamID: t.StreamID, Raw: string(b)}, nil
	case "media":
		return t.decodeMedia(msg)
	case "dtmf":
		digit := ""
		if d, ok := msg["dtmf"].(map[string]any); ok {
			digit, _ = d["digit"].(string)
		}
		if digit == "" {
			return nil, nil
		}
		return &frames.InputDTMFFrame{Digit: digit}, nil
	case "stop":
		return &frames.StreamEventFrame{Event: "stop", StreamID: t.StreamID, Raw: string(b)}, nil
	case "clear":
		return nil, nil
	default:
		return nil, nil
	}
}

func (t *Telnyx) decodeMedia(msg map[string]any) (frames.Frame, error) {
	media, _ := msg["media"].(map[string]any)
	payloadB64, _ := media["payload"].(string)
	if payloadB64 == "" {
		return nil, nil
	}
	raw, err := base64.StdEncoding.DecodeString(payloadB64)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrDecode, err)
	}
	var pcm []byte
	switch strings.ToUpper(t.OutboundEncoding) {
	case EncodingPCMA:
		pcm = g711.AlawToPCM(raw)
	default:
		pcm = g711.UlawToPCM(raw)
	}
	prov, pipe := t.rates()
	if prov != pipe {
		pcm = resample.SincS16LE(pcm, prov, pipe)
	}
	return &frames.InputAudioRawFrame{Audio: pcm, SampleRate: pipe, NumChannels: 1}, nil
}
