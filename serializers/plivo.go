// Portions derived from Pipecat (https://github.com/pipecat-ai/pipecat),
// src/pipecat/serializers/plivo.py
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

// Plivo encodes and decodes Plivo Audio Streaming WebSocket JSON.
// Outbound audio uses playAudio; clear uses clearAudio.
type Plivo struct {
	StreamID     string
	ProviderRate int
	PipelineRate int
}

// NewPlivo returns a Plivo serializer.
func NewPlivo(streamID string, pipelineRate int) *Plivo {
	if pipelineRate <= 0 {
		pipelineRate = 16000
	}
	return &Plivo{StreamID: streamID, ProviderRate: 8000, PipelineRate: pipelineRate}
}

func (p *Plivo) rates() (prov, pipe int) {
	prov, pipe = p.ProviderRate, p.PipelineRate
	if prov <= 0 {
		prov = 8000
	}
	if pipe <= 0 {
		pipe = 16000
	}
	return prov, pipe
}

// ProviderSampleRate implements MediaSerializer.
func (p *Plivo) ProviderSampleRate() int { r, _ := p.rates(); return r }

// PipelineSampleRate implements MediaSerializer.
func (p *Plivo) PipelineSampleRate() int { _, r := p.rates(); return r }

// ClearPayload implements MediaSerializer.
func (p *Plivo) ClearPayload() []byte {
	m := map[string]any{"event": "clearAudio"}
	if p.StreamID != "" {
		m["streamId"] = p.StreamID
	}
	b, _ := json.Marshal(m)
	return b
}

// Serialize converts frames to Plivo Audio Streaming messages.
func (p *Plivo) Serialize(f frames.Frame) ([]byte, error) {
	if IsClearFrame(f) {
		return p.ClearPayload(), nil
	}
	switch fr := f.(type) {
	case *frames.TTSAudioRawFrame:
		return p.serializeAudio(fr.Audio, fr.SampleRate)
	case *frames.OutputTransportMessageFrame:
		return []byte(fr.Data), nil
	case *frames.OutputTransportMessageUrgentFrame:
		return []byte(fr.Data), nil
	}
	return nil, unsupportedType(f)
}

func (p *Plivo) serializeAudio(pcm []byte, sampleRate int) ([]byte, error) {
	prov, _ := p.rates()
	if sampleRate <= 0 {
		sampleRate = p.PipelineSampleRate()
	}
	if sampleRate != prov {
		pcm = resample.SincS16LE(pcm, sampleRate, prov)
	}
	if len(pcm) == 0 {
		return nil, nil
	}
	payload := base64.StdEncoding.EncodeToString(g711.PCMToUlaw(pcm))
	msg := map[string]any{
		"event": "playAudio",
		"media": map[string]any{
			"contentType": "audio/x-mulaw",
			"sampleRate":  prov,
			"payload":     payload,
		},
	}
	if p.StreamID != "" {
		msg["streamId"] = p.StreamID
	}
	return json.Marshal(msg)
}

// Deserialize converts a Plivo Audio Streaming message into a frame.
func (p *Plivo) Deserialize(b []byte) (frames.Frame, error) {
	var msg map[string]any
	if err := json.Unmarshal(b, &msg); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrDecode, err)
	}
	event, _ := msg["event"].(string)
	switch event {
	case "startConnected", "connected", "start":
		if sid, _ := msg["streamId"].(string); sid != "" {
			p.StreamID = sid
		}
		return &frames.StreamEventFrame{Event: event, StreamID: p.StreamID, Raw: string(b)}, nil
	case "media":
		return p.decodeMedia(msg)
	case "dtmf":
		digit := ""
		if d, ok := msg["dtmf"].(map[string]any); ok {
			digit, _ = d["digit"].(string)
		}
		if digit == "" {
			return nil, nil
		}
		return &frames.InputDTMFFrame{Digit: digit}, nil
	case "stop", "clearedAudio":
		return &frames.StreamEventFrame{Event: event, StreamID: p.StreamID, Raw: string(b)}, nil
	default:
		return nil, nil
	}
}

func (p *Plivo) decodeMedia(msg map[string]any) (frames.Frame, error) {
	media, _ := msg["media"].(map[string]any)
	payloadB64, _ := media["payload"].(string)
	if payloadB64 == "" {
		return nil, nil
	}
	raw, err := base64.StdEncoding.DecodeString(payloadB64)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrDecode, err)
	}
	pcm := g711.UlawToPCM(raw)
	prov, pipe := p.rates()
	if prov != pipe {
		pcm = resample.SincS16LE(pcm, prov, pipe)
	}
	return &frames.InputAudioRawFrame{Audio: pcm, SampleRate: pipe, NumChannels: 1}, nil
}
