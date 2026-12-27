package llmpipetest

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rohitdas13595/llmpipe/frames"
	"github.com/rohitdas13595/llmpipe/processor"
	"github.com/rohitdas13595/llmpipe/transport/base"
)

// FakeTransport captures outbound audio and text, and injects inbound frames
// via Queue. It mirrors the Input/Output split of transport/ws.
type FakeTransport struct {
	SampleRate int
	queue      func(context.Context, []frames.Frame) error

	mu       sync.Mutex
	audio    [][]byte
	texts    []string
	clears   atomic.Int32
	bytesOut atomic.Int64

	ao *base.AudioOutput
}

// NewFakeTransport builds a transport. queue is typically task.QueueFrames.
func NewFakeTransport(sampleRate int, queue func(context.Context, []frames.Frame) error) *FakeTransport {
	if sampleRate <= 0 {
		sampleRate = 16000
	}
	t := &FakeTransport{SampleRate: sampleRate, queue: queue}
	t.ao = &base.AudioOutput{
		SampleRate:  sampleRate,
		ChunkMS:     20,
		Lead:        40 * time.Millisecond,
		StopSilence: 30 * time.Millisecond,
		Write: func(b []byte) error {
			t.mu.Lock()
			cp := append([]byte(nil), b...)
			t.audio = append(t.audio, cp)
			t.mu.Unlock()
			t.bytesOut.Add(int64(len(b)))
			return nil
		},
		Clear: func() error {
			t.clears.Add(1)
			return nil
		},
	}
	return t
}

// SetBaseClock wires a transport/base.Clock into the audio pacer.
func (t *FakeTransport) SetBaseClock(clk base.Clock) {
	t.ao.Clock = clk
}

// Input is a passthrough (inbound audio arrives via PushAudio / Queue).
func (t *FakeTransport) Input() processor.Processor {
	return processor.Func{
		N: "fake.input",
		F: func(ctx context.Context, f frames.Frame, dir processor.Direction, emit processor.Emit) error {
			emit.Down(f)
			return nil
		},
	}
}

type fakeOut struct {
	t *FakeTransport
}

func (o *fakeOut) Name() string { return "fake.output" }
func (o *fakeOut) Setup(ctx context.Context, h processor.Handle) error {
	o.t.ao.Start(ctx, h)
	return nil
}
func (o *fakeOut) Cleanup(context.Context) error {
	o.t.ao.Stop()
	return nil
}
func (o *fakeOut) Process(ctx context.Context, f frames.Frame, dir processor.Direction, emit processor.Emit) error {
	if dir == processor.Downstream {
		switch fr := f.(type) {
		case *frames.OutputTransportMessageFrame:
			o.t.mu.Lock()
			o.t.texts = append(o.t.texts, fr.Data)
			o.t.mu.Unlock()
		case *frames.OutputTransportMessageUrgentFrame:
			o.t.mu.Lock()
			o.t.texts = append(o.t.texts, fr.Data)
			o.t.mu.Unlock()
		}
	}
	return o.t.ao.Handle(f, dir, emit)
}

// Output paces TTS audio and records clear/text messages.
func (t *FakeTransport) Output() processor.Processor { return &fakeOut{t: t} }

// PushAudio queues one input audio frame.
func (t *FakeTransport) PushAudio(ctx context.Context, pcm []byte) error {
	if t.queue == nil {
		return nil
	}
	return t.queue(ctx, []frames.Frame{&frames.InputAudioRawFrame{
		Audio: pcm, SampleRate: t.SampleRate, NumChannels: 1,
	}})
}

// PushFrames queues arbitrary frames at the pipeline head.
func (t *FakeTransport) PushFrames(ctx context.Context, fs ...frames.Frame) error {
	if t.queue == nil {
		return nil
	}
	return t.queue(ctx, fs)
}

// AudioChunks returns a copy of written PCM chunks.
func (t *FakeTransport) AudioChunks() [][]byte {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([][]byte, len(t.audio))
	for i, a := range t.audio {
		out[i] = append([]byte(nil), a...)
	}
	return out
}

// TextMessages returns outbound transport text payloads (RTVI JSON, clear, …).
func (t *FakeTransport) TextMessages() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]string(nil), t.texts...)
}

// Clears is how many times Clear was called.
func (t *FakeTransport) Clears() int { return int(t.clears.Load()) }

// BytesOut is total PCM bytes written.
func (t *FakeTransport) BytesOut() int64 { return t.bytesOut.Load() }

// Speaking reports whether the pacer is in playback.
func (t *FakeTransport) Speaking() bool { return t.ao.Speaking() }

// AudioOutput exposes the pacer for tests that need BytesSent / Interrupt.
func (t *FakeTransport) AudioOutput() *base.AudioOutput { return t.ao }
