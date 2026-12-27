package rtvi

import (
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/rohitdas13595/llmpipe/frames"
	"github.com/rohitdas13595/llmpipe/observe"
	"github.com/rohitdas13595/llmpipe/processor"
)

// Observer translates pipeline frames into outbound RTVI messages.
// It pushes OutputTransportMessageUrgentFrame at the sink via Push, or
// records into Out when Push is nil (tests). Frames are deduped by Meta.ID.
type Observer struct {
	// Push delivers an RTVI JSON payload to the client. When nil, messages
	// are appended to Out.
	Push func(payload string)
	// UserID is reported in transcription messages.
	UserID string

	mu   sync.Mutex
	Out  []string
	once *idOnce
}

type idOnce struct {
	mu    sync.Mutex
	seen  map[uint64]struct{}
	order []uint64
}

func (s *idOnce) first(id uint64) bool {
	if id == 0 || s == nil {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seen == nil {
		s.seen = map[uint64]struct{}{}
	}
	if _, ok := s.seen[id]; ok {
		return false
	}
	s.seen[id] = struct{}{}
	s.order = append(s.order, id)
	if len(s.order) > 8192 {
		old := s.order[0]
		s.order = s.order[1:]
		delete(s.seen, old)
	}
	return true
}

// NewObserver builds an RTVI observer.
func NewObserver(push func(string)) *Observer {
	return &Observer{Push: push, UserID: "user", once: &idOnce{}}
}

// OnFrame implements observe.FrameObserver.
func (o *Observer) OnFrame(p observe.FramePushed) {
	if p.Direction != processor.Downstream {
		return
	}
	if o.once != nil && !o.once.first(frames.MetaID(p.Frame)) {
		return
	}
	switch fr := p.Frame.(type) {
	case *frames.UserStartedSpeakingFrame:
		o.emit("user-started-speaking", "", nil)
	case *frames.UserStoppedSpeakingFrame:
		o.emit("user-stopped-speaking", "", nil)
	case *frames.VADUserStartedSpeakingFrame:
		o.emit("vad-user-started-speaking", "", nil)
	case *frames.VADUserStoppedSpeakingFrame:
		o.emit("vad-user-stopped-speaking", "", nil)
	case *frames.BotStartedSpeakingFrame:
		o.emit("bot-started-speaking", "", nil)
	case *frames.BotStoppedSpeakingFrame:
		o.emit("bot-stopped-speaking", "", nil)
		if fr.Interrupted {
			o.emit("bot-interrupted", "", nil)
		}
	case *frames.InterruptionFrame:
		o.emit("bot-interrupted", "", nil)
	case *frames.TranscriptionFrame:
		ts := fr.Timestamp
		if ts.IsZero() {
			ts = time.Now()
		}
		o.emit("user-transcription", "", UserTranscriptionData{
			Text: fr.Text, UserID: o.UserID, Timestamp: ts.UTC().Format(time.RFC3339Nano), Final: fr.Final,
		})
		o.emit("stt-raw-text", "", UserTranscriptionData{
			Text: fr.Text, UserID: o.UserID, Timestamp: ts.UTC().Format(time.RFC3339Nano), Final: fr.Final,
		})
	case *frames.InterimTranscriptionFrame:
		o.emit("user-transcription", "", UserTranscriptionData{
			Text: fr.Text, UserID: o.UserID, Timestamp: time.Now().UTC().Format(time.RFC3339Nano), Final: false,
		})
		o.emit("stt-raw-text", "", UserTranscriptionData{
			Text: fr.Text, UserID: o.UserID, Timestamp: time.Now().UTC().Format(time.RFC3339Nano), Final: false,
		})
	case *frames.LLMFullResponseStartFrame:
		o.emit("bot-llm-started", "", nil)
	case *frames.LLMFullResponseEndFrame:
		o.emit("bot-llm-stopped", "", nil)
	case *frames.LLMTextFrame:
		o.emit("bot-llm-text", "", TextData{Text: fr.Text})
		o.emit("llm-raw-text", "", TextData{Text: fr.Text})
	case *frames.TTSStartedFrame:
		o.emit("bot-tts-started", "", nil)
	case *frames.TTSStoppedFrame:
		o.emit("bot-tts-stopped", "", nil)
	case *frames.TTSTextFrame:
		o.emit("bot-tts-text", "", TextData{Text: fr.Text})
		o.emit("tts-raw-text", "", TextData{Text: fr.Text})
	case *frames.FunctionCallsStartedFrame:
		for _, c := range fr.Batch {
			o.emit("llm-function-call-started", "", map[string]any{"function_name": c.Name})
		}
	case *frames.FunctionCallInProgressFrame:
		var args any
		if len(fr.Args) > 0 {
			_ = json.Unmarshal(fr.Args, &args)
		}
		o.emit("llm-function-call-in-progress", "", map[string]any{
			"tool_call_id":  fr.CallID,
			"function_name": fr.Name,
			"arguments":     args,
		})
	case *frames.FunctionCallResultFrame:
		var result any = fr.Result
		o.emit("llm-function-call-stopped", "", map[string]any{
			"tool_call_id":  fr.CallID,
			"cancelled":     fr.Cancelled,
			"function_name": fr.Name,
			"result":        result,
		})
	case *frames.MetricsFrame:
		o.emit("metrics", "", metricsPayload(fr))
	case *frames.ErrorFrame:
		msg := "error"
		if fr.Err != nil {
			msg = fr.Err.Error()
		}
		o.emit("error", "", ErrorData{Error: msg, Fatal: false})
	case *frames.FatalErrorFrame:
		msg := "fatal error"
		if fr.Err != nil {
			msg = fr.Err.Error()
		}
		o.emit("error", "", ErrorData{Error: msg, Fatal: true})
	}
}

func (o *Observer) emit(typ, id string, data any) {
	b, err := EncodeMessage(typ, id, data)
	if err != nil {
		return
	}
	payload := string(b)
	if o.Push != nil {
		o.Push(payload)
		return
	}
	o.mu.Lock()
	o.Out = append(o.Out, payload)
	o.mu.Unlock()
}

// Messages returns a copy of buffered outbound messages (when Push is nil).
func (o *Observer) Messages() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.Out...)
}

func metricsPayload(fr *frames.MetricsFrame) MetricsPayload {
	out := MetricsPayload{}
	var ttfb, processing, tokens, chars, stt []map[string]any
	for _, d := range fr.Data {
		switch m := d.(type) {
		case frames.TTFBMetrics:
			ttfb = append(ttfb, map[string]any{"processor": m.Processor, "model": m.Model, "value": m.Value})
		case frames.ProcessingMetrics:
			processing = append(processing, map[string]any{"processor": m.Processor, "model": m.Model, "value": m.Value})
		case frames.LLMUsageMetrics:
			tokens = append(tokens, map[string]any{
				"processor": m.Processor, "model": m.Model,
				"value": m.Value,
			})
		case frames.TTSUsageMetrics:
			chars = append(chars, map[string]any{"processor": m.Processor, "model": m.Model, "value": m.Value})
		case frames.STTUsageMetrics:
			stt = append(stt, map[string]any{"processor": m.Processor, "model": m.Model, "value": map[string]any{"audio_seconds": m.Value}})
		case frames.SmartTurnMetrics:
			out["smart_turn"] = appendMetric(out["smart_turn"], map[string]any{
				"processor": m.Processor, "is_complete": m.IsComplete,
				"probability": m.Probability, "e2e_processing_time_ms": m.E2EProcessingTimeMS,
			})
		default:
			_ = fmt.Sprintf("%T", m)
		}
	}
	if len(ttfb) > 0 {
		out["ttfb"] = ttfb
	}
	if len(processing) > 0 {
		out["processing"] = processing
	}
	if len(tokens) > 0 {
		out["tokens"] = tokens
	}
	if len(chars) > 0 {
		out["characters"] = chars
	}
	if len(stt) > 0 {
		out["stt_usage"] = stt
	}
	return out
}

func appendMetric(prev any, item map[string]any) []map[string]any {
	var list []map[string]any
	if prev != nil {
		if existing, ok := prev.([]map[string]any); ok {
			list = existing
		}
	}
	return append(list, item)
}

var _ observe.FrameObserver = (*Observer)(nil)
