// Package rtvi implements the RTVI protocol (label rtvi-ai) for Pipecat clients.
//
// Portions derived from Pipecat (https://github.com/pipecat-ai/pipecat),
// src/pipecat/processors/frameworks/rtvi/models.py
// Copyright (c) 2024–2026, Daily. BSD 2-Clause (see THIRD_PARTY_NOTICES.md).
// Modifications Copyright (c) 2026 Rohit Kumar Das, AGPL-3.0.
package rtvi

import "encoding/json"

// PROTOCOL_VERSION is the RTVI protocol version this package speaks.
// Current Pipecat ships 2.4.0; we advertise 2.3.0 (plan) with 2.x compatibility.
const PROTOCOL_VERSION = "2.3.0"

// MESSAGE_LABEL is the required RTVI envelope label.
const MESSAGE_LABEL = "rtvi-ai"

// Message is the standard RTVI envelope.
type Message struct {
	Label string          `json:"label"`
	Type  string          `json:"type"`
	ID    string          `json:"id,omitempty"`
	Data  json.RawMessage `json:"data,omitempty"`
}

// AboutClient describes the connecting client library.
type AboutClient struct {
	Library         string `json:"library"`
	LibraryVersion  string `json:"library_version,omitempty"`
	Platform        string `json:"platform,omitempty"`
	PlatformVersion string `json:"platform_version,omitempty"`
	PlatformDetails any    `json:"platform_details,omitempty"`
}

// ClientReadyData is the client-ready payload.
type ClientReadyData struct {
	Version string      `json:"version"`
	About   AboutClient `json:"about"`
}

// BotCapabilities tells the client what the bot supports (protocol 2.2+).
type BotCapabilities struct {
	SendAudio    bool `json:"send_audio,omitempty"`
	SendText     bool `json:"send_text,omitempty"`
	ReceiveAudio bool `json:"receive_audio,omitempty"`
	ReceiveText  bool `json:"receive_text,omitempty"`
	Metrics      bool `json:"metrics,omitempty"`
}

// BotReadyData is the bot-ready payload.
type BotReadyData struct {
	Version      string           `json:"version"`
	About        map[string]any   `json:"about,omitempty"`
	Capabilities *BotCapabilities `json:"capabilities,omitempty"`
}

// SendTextOptions controls send-text handling.
type SendTextOptions struct {
	RunImmediately bool `json:"run_immediately"`
	AudioResponse  bool `json:"audio_response"`
}

// SendTextData is the send-text payload.
type SendTextData struct {
	Content string           `json:"content"`
	Options *SendTextOptions `json:"options,omitempty"`
}

// AppendToContextData is the deprecated append-to-context payload.
type AppendToContextData struct {
	Role           string `json:"role"`
	Content        any    `json:"content"`
	RunImmediately bool   `json:"run_immediately"`
}

// LLMFunctionCallResultData is a client-supplied tool result.
type LLMFunctionCallResultData struct {
	FunctionName string         `json:"function_name"`
	ToolCallID   string         `json:"tool_call_id"`
	Arguments    map[string]any `json:"arguments"`
	Result       any            `json:"result"`
}

// TextData is a simple {text} payload.
type TextData struct {
	Text string `json:"text"`
}

// UserTranscriptionData is the user-transcription / stt-raw-text payload.
type UserTranscriptionData struct {
	Text      string `json:"text"`
	UserID    string `json:"user_id"`
	Timestamp string `json:"timestamp"`
	Final     bool   `json:"final"`
}

// ErrorData is an unsolicited error event.
type ErrorData struct {
	Error string `json:"error"`
	Fatal bool   `json:"fatal"`
}

// ErrorResponseData answers a client request that failed.
type ErrorResponseData struct {
	Error string `json:"error"`
}

// MetricsPayload is the metrics message data object.
type MetricsPayload map[string]any

// EncodeMessage builds a labeled RTVI JSON message.
func EncodeMessage(typ, id string, data any) ([]byte, error) {
	var raw json.RawMessage
	if data != nil {
		b, err := json.Marshal(data)
		if err != nil {
			return nil, err
		}
		raw = b
	}
	return json.Marshal(Message{Label: MESSAGE_LABEL, Type: typ, ID: id, Data: raw})
}

// ParseMessage decodes an RTVI envelope. Non-rtvi-ai labels return ok=false.
func ParseMessage(b []byte) (msg Message, ok bool, err error) {
	if err = json.Unmarshal(b, &msg); err != nil {
		return msg, false, err
	}
	if msg.Label != MESSAGE_LABEL {
		return msg, false, nil
	}
	return msg, true, nil
}
