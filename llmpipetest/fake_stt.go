package llmpipetest

import (
	"context"
	"sync"
	"time"

	"github.com/rohitdas13595/llmpipe/frames"
	"github.com/rohitdas13595/llmpipe/processor"
	"github.com/rohitdas13595/llmpipe/services"
)

// ScriptedTranscript is one STT result emitted after UserStoppedSpeaking
// (or immediately when EmitOnAudio is set).
type ScriptedTranscript struct {
	Text     string
	Final    bool
	Interim  string
	Delay    time.Duration
	Language string
}

// FakeSTT maps user utterances to scripted transcripts.
type FakeSTT struct {
	services.Slot
	name string

	mu      sync.Mutex
	scripts []ScriptedTranscript
	idx     int
	clk     Clock

	// OnEmit is called after each transcript push (for assertions).
	OnEmit func(ScriptedTranscript)
}

// NewFakeSTT builds a fake STT named name with the given scripts.
func NewFakeSTT(name string, scripts []ScriptedTranscript) *FakeSTT {
	if name == "" {
		name = "fake.stt"
	}
	return &FakeSTT{name: name, scripts: append([]ScriptedTranscript(nil), scripts...), clk: RealClock()}
}

// SetClock installs a virtual clock for Delay waits.
func (s *FakeSTT) SetClock(clk Clock) {
	if clk == nil {
		clk = RealClock()
	}
	s.mu.Lock()
	s.clk = clk
	s.mu.Unlock()
}

func (s *FakeSTT) Name() string { return s.name }

func (s *FakeSTT) Process(ctx context.Context, f frames.Frame, dir processor.Direction, emit processor.Emit) error {
	if dir == processor.Upstream {
		processor.Forward(dir, f, emit)
		return nil
	}
	switch f.(type) {
	case *frames.UserStoppedSpeakingFrame:
		s.emitNext(emit)
		emit.Down(f)
	default:
		emit.Down(f)
	}
	return nil
}

func (s *FakeSTT) emitNext(emit processor.Emit) {
	s.mu.Lock()
	if s.idx >= len(s.scripts) {
		s.mu.Unlock()
		return
	}
	sc := s.scripts[s.idx]
	s.idx++
	clk := s.clk
	h := s.H()
	s.mu.Unlock()

	push := func(ff frames.Frame) {
		if h != nil {
			_ = h.PushFrameCtx(s.ProcContext(), ff, processor.Downstream)
			return
		}
		emit.Down(ff)
	}
	go func() {
		if sc.Delay > 0 {
			if m, ok := clk.(*FakeClock); ok {
				deadline := m.Now().Add(sc.Delay)
				for m.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
			} else {
				clk.Sleep(sc.Delay)
			}
		}
		if sc.Interim != "" {
			push(&frames.InterimTranscriptionFrame{Text: sc.Interim})
		}
		push(&frames.TranscriptionFrame{
			Text:     sc.Text,
			Final:    sc.Final || sc.Text != "",
			Language: sc.Language,
			Timestamp: time.Now(),
		})
		if s.OnEmit != nil {
			s.OnEmit(sc)
		}
	}()
}

// Remaining reports how many scripted transcripts have not been emitted.
func (s *FakeSTT) Remaining() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := len(s.scripts) - s.idx
	if n < 0 {
		return 0
	}
	return n
}
