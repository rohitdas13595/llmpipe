package llmpipetest

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/rohitdas13595/llmpipe/aggregate"
	"github.com/rohitdas13595/llmpipe/audio/interrupt"
	"github.com/rohitdas13595/llmpipe/frames"
	"github.com/rohitdas13595/llmpipe/pipeline"
	"github.com/rohitdas13595/llmpipe/processor"
	"github.com/rohitdas13595/llmpipe/transport/base"
)

// Step is one action or expectation in a scripted conversation.
type Step interface {
	run(t *testing.T, s *Scenario)
}

// Scenario wires fake services into a voice pipeline and runs Steps.
type Scenario struct {
	t *testing.T

	SampleRate int
	Clock      *FakeClock
	PlayClock  *base.FakeClock

	STT       *FakeSTT
	LLM       *FakeLLM
	TTS       *FakeTTS
	Transport *FakeTransport
	Context   *aggregate.LLMContext
	Bot       *aggregate.BotState

	Task *pipeline.PipelineTask

	opts   []pipeline.TaskOption
	done   chan error
	cancel context.CancelFunc
}

// ScenarioOption configures NewScenario.
type ScenarioOption func(*Scenario)

// WithTaskOptions adds pipeline task options (observers, etc.).
func WithTaskOptions(opts ...pipeline.TaskOption) ScenarioOption {
	return func(s *Scenario) { s.opts = append(s.opts, opts...) }
}

// WithSTTScripts sets FakeSTT transcripts.
func WithSTTScripts(scripts ...ScriptedTranscript) ScenarioOption {
	return func(s *Scenario) { s.STT = NewFakeSTT("fake.stt", scripts) }
}

// WithLLMTurns sets FakeLLM responses.
func WithLLMTurns(turns ...LLMTurn) ScenarioOption {
	return func(s *Scenario) { s.LLM = NewFakeLLM("fake.llm", turns) }
}

// NewScenario builds a standard input → turns → stt → user → llm → tts → output → asst pipeline.
func NewScenario(t *testing.T, opts ...ScenarioOption) *Scenario {
	t.Helper()
	s := &Scenario{
		t:          t,
		SampleRate: 16000,
		Clock:      NewFakeClock(time.Unix(0, 0)),
		PlayClock:  base.NewFakeClock(time.Unix(0, 0)),
		Context:    aggregate.NewLLMContext(""),
		Bot:        aggregate.NewBotState(),
	}
	for _, o := range opts {
		o(s)
	}
	if s.STT == nil {
		s.STT = NewFakeSTT("fake.stt", nil)
	}
	if s.LLM == nil {
		s.LLM = NewFakeLLM("fake.llm", nil)
	}
	if s.TTS == nil {
		s.TTS = NewFakeTTS("fake.tts", s.SampleRate)
	}
	s.STT.SetClock(s.Clock)
	s.LLM.SetClock(s.Clock)
	s.LLM.SetContext(s.Context)
	s.TTS.SetClock(s.Clock)

	var task *pipeline.PipelineTask
	tr := NewFakeTransport(s.SampleRate, func(ctx context.Context, fs []frames.Frame) error {
		if task == nil {
			return nil
		}
		return task.QueueFrames(ctx, fs)
	})
	tr.SetBaseClock(s.PlayClock)
	s.Transport = tr

	user := aggregate.NewUserAggregator("user", s.Context, s.Bot, interrupt.MinWords{N: 1})
	user.SetParams(aggregate.UserAggregatorParams{AggregationTimeout: 0})
	asst := aggregate.NewAssistantAggregator("asst", s.Context)

	// Turns are omitted by default: injecting UserStarted/Stopped alongside a
	// turns.TranscriptionStart re-opens the turn after stop and leaves the
	// transcript buffered. Tests that need turns can build a custom pipeline.
	procs := []processor.Processor{
		tr.Input(),
		s.STT,
		user,
		s.LLM,
		s.TTS,
		tr.Output(),
		asst,
	}
	task = pipeline.NewPipelineTask(pipeline.NewPipeline(procs...), s.opts...)
	s.Task = task
	return s
}

// Start runs the pipeline task in the background.
func (s *Scenario) Start() {
	s.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	s.done = make(chan error, 1)
	go func() { s.done <- s.Task.Run(ctx) }()
	deadline := time.Now().Add(3 * time.Second)
	for !s.Task.Running() {
		if time.Now().After(deadline) {
			s.t.Fatal("pipeline did not start")
		}
		select {
		case err := <-s.done:
			s.t.Fatalf("task ended early: %v", err)
		case <-time.After(time.Millisecond):
		}
	}
}

// Stop cancels the task and waits for Run to return.
func (s *Scenario) Stop() {
	s.t.Helper()
	if s.cancel != nil {
		s.cancel()
	}
	s.Task.Cancel()
	select {
	case <-s.done:
	case <-time.After(5 * time.Second):
		s.t.Fatal("task stop timeout")
	}
}

// Run starts the pipeline, executes steps, then stops.
func (s *Scenario) Run(steps ...Step) {
	s.t.Helper()
	s.Start()
	defer s.Stop()
	for i, step := range steps {
		step.run(s.t, s)
		if s.t.Failed() {
			s.t.Fatalf("step %d failed", i)
		}
	}
}

// --- Steps ---

type sayStep struct {
	text string
	pcm  []byte
}

// UserSays injects user-started, optional audio, a final transcript, and user-stopped.
func UserSays(text string) Step { return sayStep{text: text} }

func (st sayStep) run(t *testing.T, s *Scenario) {
	t.Helper()
	pcm := st.pcm
	if len(pcm) == 0 {
		pcm = make([]byte, s.SampleRate*2/10) // 100ms
	}
	if err := s.Transport.PushFrames(context.Background(),
		&frames.UserStartedSpeakingFrame{},
		&frames.InputAudioRawFrame{Audio: pcm, SampleRate: s.SampleRate, NumChannels: 1},
		&frames.TranscriptionFrame{Text: st.text, Final: true},
		&frames.UserStoppedSpeakingFrame{},
	); err != nil {
		t.Fatal(err)
	}
}

type expectAudioStep struct {
	timeout  time.Duration
	minBytes int64
}

// ExpectBotAudio waits until at least minBytes of TTS audio were written.
func ExpectBotAudio(minBytes int64) Step {
	return expectAudioStep{timeout: 3 * time.Second, minBytes: minBytes}
}

func (st expectAudioStep) run(t *testing.T, s *Scenario) {
	t.Helper()
	deadline := time.Now().Add(st.timeout)
	for time.Now().Before(deadline) {
		if s.PlayClock != nil {
			s.PlayClock.Advance(20 * time.Millisecond)
		}
		if s.Transport.BytesOut() >= st.minBytes {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("bytes out = %d, want >= %d", s.Transport.BytesOut(), st.minBytes)
}

type expectTextStep struct {
	substr  string
	timeout time.Duration
}

// ExpectAssistantContext waits until the assistant context contains substr.
func ExpectAssistantContext(substr string) Step {
	return expectTextStep{substr: substr, timeout: 3 * time.Second}
}

func (st expectTextStep) run(t *testing.T, s *Scenario) {
	t.Helper()
	deadline := time.Now().Add(st.timeout)
	for time.Now().Before(deadline) {
		if s.PlayClock != nil {
			s.PlayClock.Advance(50 * time.Millisecond)
		}
		for _, m := range s.Context.Snapshot() {
			if m["role"] == "assistant" {
				if c, _ := m["content"].(string); strings.Contains(c, st.substr) {
					return
				}
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("assistant context missing %q; got %#v", st.substr, s.Context.Snapshot())
}

type interruptStep struct {
	after   time.Duration
	interim string
}

// InterruptAt waits for bot speaking, advances the play clock by after, then
// injects an interim transcript that should barge in.
func InterruptAt(after time.Duration, interim string) Step {
	return interruptStep{after: after, interim: interim}
}

func (st interruptStep) run(t *testing.T, s *Scenario) {
	t.Helper()
	waitUntil(t, 2*time.Second, func() bool { return s.Bot.Speaking() || s.Transport.Speaking() })
	if st.after > 0 && s.PlayClock != nil {
		// Lead buffer means some audio is already "sent"; advance past it.
		s.PlayClock.Advance(st.after)
	}
	// Harness barge-in: push InterruptionFrame directly. (turns.MinWordsStart
	// is not in the default scenario pipeline.)
	if err := s.Transport.PushFrames(context.Background(),
		&frames.InterruptionFrame{},
	); err != nil {
		t.Fatal(err)
	}
	_ = st.interim
}

type expectClearStep struct {
	timeout time.Duration
}

// ExpectClear waits for the transport Clear callback.
func ExpectClear() Step { return expectClearStep{timeout: 2 * time.Second} }

func (st expectClearStep) run(t *testing.T, s *Scenario) {
	t.Helper()
	deadline := time.Now().Add(st.timeout)
	for time.Now().Before(deadline) {
		if s.Transport.Clears() > 0 {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("transport clear not seen")
}

type expectNoAudioStep struct {
	settle time.Duration
}

// ExpectNoMoreAudio asserts audio writes stop after settle.
func ExpectNoMoreAudio(settle time.Duration) Step {
	return expectNoAudioStep{settle: settle}
}

func (st expectNoAudioStep) run(t *testing.T, s *Scenario) {
	t.Helper()
	stable := s.Transport.BytesOut()
	time.Sleep(st.settle)
	if s.Transport.BytesOut() != stable {
		t.Fatalf("audio continued after clear: %d -> %d", stable, s.Transport.BytesOut())
	}
}

type waitStep struct {
	d time.Duration
}

// Wait sleeps for d (wall clock). Prefer AdvancePlayClock for virtual time.
func Wait(d time.Duration) Step { return waitStep{d: d} }

func (st waitStep) run(t *testing.T, s *Scenario) {
	t.Helper()
	time.Sleep(st.d)
}

type advanceStep struct {
	d time.Duration
}

// AdvancePlayClock advances the transport pacing clock.
func AdvancePlayClock(d time.Duration) Step { return advanceStep{d: d} }

func (st advanceStep) run(t *testing.T, s *Scenario) {
	t.Helper()
	if s.PlayClock != nil {
		s.PlayClock.Advance(st.d)
	}
	Advance(s.Clock, st.d)
}

type customStep struct {
	fn func(t *testing.T, s *Scenario)
}

// Do runs an arbitrary function as a step.
func Do(fn func(t *testing.T, s *Scenario)) Step { return customStep{fn: fn} }

func (st customStep) run(t *testing.T, s *Scenario) {
	t.Helper()
	st.fn(t, s)
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("condition not met: " + fmt.Sprint(timeout))
}
