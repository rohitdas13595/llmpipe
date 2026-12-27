// Portions derived from Pipecat (https://github.com/pipecat-ai/pipecat),
// src/pipecat/serializers/twilio.py
// Copyright (c) 2024–2026, Daily. BSD 2-Clause (see THIRD_PARTY_NOTICES.md).
// Modifications Copyright (c) 2026 Rohit Kumar Das, AGPL-3.0.

package serializers

import (
	"encoding/base64"
	"encoding/json"
	"fmt"

	"github.com/rohitdas13595/llmpipe/frames"
	"github.com/rohitdas13595/llmpipe/internal/g711"
	"github.com/rohitdas13595/llmpipe/internal/resample"
)

// Twilio encodes and decodes Twilio Media Streams WebSocket JSON.
// Audio on the wire is μ-law at ProviderRate (default 8000). Pipeline PCM is
// at PipelineRate (default 16000).
type Twilio struct {
	StreamSID     string
	ProviderRate  int // Twilio μ-law rate, usually 8000
	PipelineRate  int // PCM rate after decode / before encode
	SendMarks     bool
	markSeq       int
}

// NewTwilio returns a Twilio serializer. streamSID may be empty until the
// first "start" event arrives.
func NewTwilio(streamSID string, pipelineRate int) *Twilio {
	if pipelineRate <= 0 {
		pipelineRate = 16000
	}
	return &Twilio{StreamSID: streamSID, ProviderRate: 8000, PipelineRate: pipelineRate}
}

func (t *Twilio) rates() (prov, pipe int) {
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
func (t *Twilio) ProviderSampleRate() int { p, _ := t.rates(); return p }

// PipelineSampleRate implements MediaSerializer.
func (t *Twilio) PipelineSampleRate() int { _, p := t.rates(); return p }

// ClearPayload implements MediaSerializer.
func (t *Twilio) ClearPayload() []byte {
	m := map[string]any{"event": "clear"}
	if t.StreamSID != "" {
		m["streamSid"] = t.StreamSID
	}
	b, _ := json.Marshal(m)
	return b
}

// Serialize converts frames to Twilio Media Streams messages.
func (t *Twilio) Serialize(f frames.Frame) ([]byte, error) {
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
	case *frames.StreamEventFrame:
		if fr.Event == "mark" {
			return t.markMessage(fr.MarkName)
		}
	}
	return nil, unsupportedType(f)
}

func (t *Twilio) serializeAudio(pcm []byte, sampleRate int) ([]byte, error) {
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
	payload := base64.StdEncoding.EncodeToString(g711.PCMToUlaw(pcm))
	msg := map[string]any{
		"event": "media",
		"media": map[string]any{"payload": payload},
	}
	if t.StreamSID != "" {
		msg["streamSid"] = t.StreamSID
	}
	return json.Marshal(msg)
}

func (t *Twilio) markMessage(name string) ([]byte, error) {
	if name == "" {
		t.markSeq++
		name = fmt.Sprintf("mark_%d", t.markSeq)
	}
	msg := map[string]any{
		"event": "mark",
		"mark":  map[string]any{"name": name},
	}
	if t.StreamSID != "" {
		msg["streamSid"] = t.StreamSID
	}
	return json.Marshal(msg)
}

// Deserialize converts a Twilio Media Streams message into a frame.
func (t *Twilio) Deserialize(b []byte) (frames.Frame, error) {
	var msg map[string]any
	if err := json.Unmarshal(b, &msg); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrDecode, err)
	}
	event, _ := msg["event"].(string)
	switch event {
	case "connected":
		return &frames.StreamEventFrame{Event: "connected", Raw: string(b)}, nil
	case "start":
		if sid, _ := msg["streamSid"].(string); sid != "" {
			t.StreamSID = sid
		}
		if start, ok := msg["start"].(map[string]any); ok {
			if sid, _ := start["streamSid"].(string); sid != "" {
				t.StreamSID = sid
			}
		}
		return &frames.StreamEventFrame{Event: "start", StreamID: t.StreamSID, Raw: string(b)}, nil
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
	case "mark":
		name := ""
		if m, ok := msg["mark"].(map[string]any); ok {
			name, _ = m["name"].(string)
		}
		return &frames.StreamEventFrame{Event: "mark", StreamID: t.StreamSID, MarkName: name, Raw: string(b)}, nil
	case "stop":
		return &frames.StreamEventFrame{Event: "stop", StreamID: t.StreamSID, Raw: string(b)}, nil
	case "clear":
		return nil, nil
	default:
		return nil, nil
	}
}

func (t *Twilio) decodeMedia(msg map[string]any) (frames.Frame, error) {
	media, _ := msg["media"].(map[string]any)
	payloadB64, _ := media["payload"].(string)
	if payloadB64 == "" {
		return nil, nil
	}
	raw, err := base64.StdEncoding.DecodeString(payloadB64)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrDecode, err)
	}
	prov, pipe := t.rates()
	pcm := g711.UlawToPCM(raw)
	if prov != pipe {
		pcm = resample.SincS16LE(pcm, prov, pipe)
	}
	return &frames.InputAudioRawFrame{Audio: pcm, SampleRate: pipe, NumChannels: 1}, nil
}
