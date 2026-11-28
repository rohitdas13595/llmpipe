package observe

import (
	"encoding/json"
	"io"
	"os"
	"sync"
	"time"

	"github.com/rohitdas13595/llmpipe/frames"
	"github.com/rohitdas13595/llmpipe/processor"
)

// TurnLatency is one user→bot turn's stage timestamps (Unix nano) and derived
// durations in milliseconds. Emitted as one JSON line per completed turn.
type TurnLatency struct {
	Turn              int    `json:"turn"`
	VADStopNS         int64  `json:"vad_stop_ns,omitempty"`
	UserStoppedNS     int64  `json:"user_stopped_ns,omitempty"`
	FinalTranscriptNS int64  `json:"final_transcript_ns,omitempty"`
	LLMRunNS          int64  `json:"llm_run_ns,omitempty"`
	FirstTokenNS      int64  `json:"first_token_ns,omitempty"`
	FirstTTSAudioNS   int64  `json:"first_tts_audio_ns,omitempty"`
	BotStartedNS      int64  `json:"bot_started_ns,omitempty"`
	VADStopToFinalMS  float64 `json:"vad_stop_to_final_ms,omitempty"`
	FinalToLLMRunMS   float64 `json:"final_to_llm_run_ms,omitempty"`
	LLMRunToTokenMS   float64 `json:"llm_run_to_token_ms,omitempty"`
	TokenToTTSMS      float64 `json:"token_to_tts_ms,omitempty"`
	TTSToBotMS        float64 `json:"tts_to_bot_ms,omitempty"`
	UserStopToBotMS   float64 `json:"user_stop_to_bot_ms,omitempty"`
}

// LatencyHistograms accumulates millisecond samples per stage across turns.
type LatencyHistograms struct {
	mu sync.Mutex
	// Samples keyed by stage name.
	ByStage map[string][]float64
}

// Observe records one millisecond sample.
func (h *LatencyHistograms) Observe(stage string, ms float64) {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.ByStage == nil {
		h.ByStage = map[string][]float64{}
	}
	h.ByStage[stage] = append(h.ByStage[stage], ms)
}

// Snapshot returns a copy of all samples.
func (h *LatencyHistograms) Snapshot() map[string][]float64 {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make(map[string][]float64, len(h.ByStage))
	for k, v := range h.ByStage {
		out[k] = append([]float64(nil), v...)
	}
	return out
}

// UserBotLatencyObserver records per-turn stage timestamps and emits one JSON
// line per turn plus histogram samples. Frames are deduped by Meta.ID so each
// stage is recorded once even though OnFrame runs at every processor.
type UserBotLatencyObserver struct {
	Out  io.Writer // defaults to os.Stdout
	Hist *LatencyHistograms

	mu     sync.Mutex
	turn   int
	cur    TurnLatency
	active bool
	once   *onceSet
}

// NewUserBotLatencyObserver builds an observer that writes JSON lines to out
// (or stdout) and records histograms when hist is non-nil.
func NewUserBotLatencyObserver(out io.Writer, hist *LatencyHistograms) *UserBotLatencyObserver {
	if out == nil {
		out = os.Stdout
	}
	if hist == nil {
		hist = &LatencyHistograms{}
	}
	return &UserBotLatencyObserver{Out: out, Hist: hist, once: newOnceSet(8192)}
}

// OnFrame implements FrameObserver.
func (o *UserBotLatencyObserver) OnFrame(p FramePushed) {
	if p.Direction != processor.Downstream {
		return
	}
	if o.once != nil && !o.once.FirstFrame(p.Frame) {
		return
	}
	now := time.Now().UnixNano()
	o.mu.Lock()
	defer o.mu.Unlock()
	switch p.Frame.(type) {
	case *frames.VADUserStoppedSpeakingFrame:
		o.ensureTurn()
		if o.cur.VADStopNS == 0 {
			o.cur.VADStopNS = now
		}
	case *frames.UserStoppedSpeakingFrame:
		o.ensureTurn()
		if o.cur.UserStoppedNS == 0 {
			o.cur.UserStoppedNS = now
		}
	case *frames.TranscriptionFrame:
		tf := p.Frame.(*frames.TranscriptionFrame)
		if !tf.Final && tf.Text == "" {
			return
		}
		o.ensureTurn()
		if o.cur.FinalTranscriptNS == 0 {
			o.cur.FinalTranscriptNS = now
		}
	case *frames.LLMRunFrame:
		o.ensureTurn()
		if o.cur.LLMRunNS == 0 {
			o.cur.LLMRunNS = now
		}
	case *frames.LLMTextFrame:
		o.ensureTurn()
		if o.cur.FirstTokenNS == 0 {
			o.cur.FirstTokenNS = now
		}
	case *frames.TTSAudioRawFrame:
		o.ensureTurn()
		if o.cur.FirstTTSAudioNS == 0 {
			o.cur.FirstTTSAudioNS = now
		}
	case *frames.BotStartedSpeakingFrame:
		o.ensureTurn()
		if o.cur.BotStartedNS == 0 {
			o.cur.BotStartedNS = now
		}
		o.finishLocked()
	case *frames.InterruptionFrame, *frames.BotStoppedSpeakingFrame:
		if o.active && o.cur.BotStartedNS == 0 {
			// Interrupted before bot started; still emit partial.
			o.finishLocked()
		}
	case *frames.TurnStartedFrame:
		// Prefer turn processor boundaries when present.
		o.flushIfActive()
		o.turn++
		o.cur = TurnLatency{Turn: o.turn}
		o.active = true
	case *frames.TurnEndedFrame:
		if o.active {
			o.finishLocked()
		}
	}
}

func (o *UserBotLatencyObserver) ensureTurn() {
	if o.active {
		return
	}
	o.turn++
	o.cur = TurnLatency{Turn: o.turn}
	o.active = true
}

func (o *UserBotLatencyObserver) flushIfActive() {
	if o.active {
		o.finishLocked()
	}
}

func (o *UserBotLatencyObserver) finishLocked() {
	if !o.active {
		return
	}
	t := o.cur
	t.VADStopToFinalMS = msBetween(t.VADStopNS, t.FinalTranscriptNS)
	t.FinalToLLMRunMS = msBetween(t.FinalTranscriptNS, t.LLMRunNS)
	t.LLMRunToTokenMS = msBetween(t.LLMRunNS, t.FirstTokenNS)
	t.TokenToTTSMS = msBetween(t.FirstTokenNS, t.FirstTTSAudioNS)
	t.TTSToBotMS = msBetween(t.FirstTTSAudioNS, t.BotStartedNS)
	t.UserStopToBotMS = msBetween(t.UserStoppedNS, t.BotStartedNS)
	o.active = false
	o.cur = TurnLatency{}

	if o.Hist != nil {
		o.Hist.Observe("vad_stop_to_final_ms", t.VADStopToFinalMS)
		o.Hist.Observe("final_to_llm_run_ms", t.FinalToLLMRunMS)
		o.Hist.Observe("llm_run_to_token_ms", t.LLMRunToTokenMS)
		o.Hist.Observe("token_to_tts_ms", t.TokenToTTSMS)
		o.Hist.Observe("tts_to_bot_ms", t.TTSToBotMS)
		o.Hist.Observe("user_stop_to_bot_ms", t.UserStopToBotMS)
	}
	if o.Out != nil {
		enc := json.NewEncoder(o.Out)
		_ = enc.Encode(t)
	}
}

func msBetween(a, b int64) float64 {
	if a == 0 || b == 0 || b < a {
		return 0
	}
	return float64(b-a) / 1e6
}

// Turns returns how many turns have been opened.
func (o *UserBotLatencyObserver) Turns() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.turn
}
