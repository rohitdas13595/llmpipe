package llmpipetest

import (
	"context"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/rohitdas13595/llmpipe/frames"
	"github.com/rohitdas13595/llmpipe/processor"
	"github.com/rohitdas13595/llmpipe/services"
)

// FakeTTS turns LLM text into PCM and TTSTextFrame values.
type FakeTTS struct {
	services.Slot
	name       string
	sampleRate int
	bytesPerMS int // PCM bytes per millisecond (s16le mono @ sampleRate)
	clk        Clock

	mu      sync.Mutex
	buf     string
	started bool

	// CharMS is milliseconds of audio per character (default 50).
	CharMS int
	// FixedAudio, when set, is emitted instead of silence sized to text.
	FixedAudio []byte

	OnAudio func(n int)
}

// NewFakeTTS builds a TTS that emits silence sized to character count.
func NewFakeTTS(name string, sampleRate int) *FakeTTS {
	if name == "" {
		name = "fake.tts"
	}
	if sampleRate <= 0 {
		sampleRate = 16000
	}
	return &FakeTTS{
		name:       name,
		sampleRate: sampleRate,
		bytesPerMS: sampleRate * 2 / 1000,
		CharMS:     50,
		clk:        RealClock(),
	}
}

// SetClock installs a virtual clock.
func (t *FakeTTS) SetClock(clk Clock) {
	if clk == nil {
		clk = RealClock()
	}
	t.mu.Lock()
	t.clk = clk
	t.mu.Unlock()
}

func (t *FakeTTS) Name() string { return t.name }

func (t *FakeTTS) Process(ctx context.Context, f frames.Frame, dir processor.Direction, emit processor.Emit) error {
	if dir == processor.Upstream {
		processor.Forward(dir, f, emit)
		return nil
	}
	switch fr := f.(type) {
	case *frames.InterruptionFrame:
		t.mu.Lock()
		t.buf = ""
		t.started = false
		t.mu.Unlock()
		emit.Down(f)
	case *frames.LLMFullResponseStartFrame:
		t.mu.Lock()
		t.buf = ""
		t.started = false
		t.mu.Unlock()
		emit.Down(f)
	case *frames.LLMTextFrame:
		t.mu.Lock()
		t.buf += fr.Text
		t.mu.Unlock()
		emit.Down(f)
	case *frames.LLMFullResponseEndFrame:
		t.flush(emit)
		emit.Down(f)
	default:
		emit.Down(f)
	}
	return nil
}

func (t *FakeTTS) flush(emit processor.Emit) {
	t.mu.Lock()
	text := t.buf
	t.buf = ""
	started := t.started
	t.mu.Unlock()
	if text == "" {
		return
	}
	h := t.H()
	push := func(ff frames.Frame) {
		if h != nil {
			_ = h.PushFrameCtx(t.TurnContext(), ff, processor.Downstream)
			return
		}
		emit.Down(ff)
	}
	if !started {
		push(&frames.TTSStartedFrame{})
	}
	chars := utf8.RuneCountInString(text)
	ms := chars * t.CharMS
	if ms <= 0 {
		ms = t.CharMS
	}
	var audio []byte
	if len(t.FixedAudio) > 0 {
		audio = append([]byte(nil), t.FixedAudio...)
	} else {
		n := ms * t.bytesPerMS
		if n%2 == 1 {
			n++
		}
		audio = make([]byte, n)
		for i := 0; i < len(audio); i += 2 {
			audio[i] = 1
		}
	}
	push(&frames.TTSTextFrame{Text: text, Meta: frames.Meta{PTS: time.Duration(ms) * time.Millisecond}})
	push(&frames.TTSAudioRawFrame{Audio: audio, SampleRate: t.sampleRate, NumChannels: 1})
	push(&frames.MetricsFrame{Data: []frames.MetricsData{
		frames.TTSUsageMetrics{Processor: t.name, Value: chars},
		frames.TTFBMetrics{Processor: t.name, Value: 0.001},
	}})
	push(&frames.TTSStoppedFrame{})
	if t.OnAudio != nil {
		t.OnAudio(len(audio))
	}
}
