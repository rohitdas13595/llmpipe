package llmpipetest

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/rohitdas13595/llmpipe/aggregate"
	"github.com/rohitdas13595/llmpipe/frames"
	"github.com/rohitdas13595/llmpipe/processor"
	"github.com/rohitdas13595/llmpipe/processors/tools"
	"github.com/rohitdas13595/llmpipe/services"
	"github.com/rohitdas13595/llmpipe/services/llmbase"
)

// ToolCallScript describes one model-issued tool call.
type ToolCallScript struct {
	ID   string
	Name string
	Args json.RawMessage
}

// LLMTurn is one scripted LLM response. When ToolCalls is set, the fake
// emits function-call frames and runs handlers from Bag; text is used for
// the follow-up turn (or the same turn when FollowUpText is set).
type LLMTurn struct {
	Text         string
	Tokens       []string // streamed token chunks; overrides Text when set
	ToolCalls    []ToolCallScript
	FollowUpText string
	Delay        time.Duration
	TTFT         time.Duration // delay before first token
	Usage        frames.LLMTokenUsage
}

// FakeLLM responds to LLMRunFrame with scripted turns.
type FakeLLM struct {
	services.Slot
	name string
	bag  *llmbase.Bag
	ctx  *aggregate.LLMContext

	mu    sync.Mutex
	turns []LLMTurn
	idx   int
	clk   Clock

	// Runs counts how many LLMRunFrame values were handled.
	Runs int

	OnStart func(LLMTurn)
}

// NewFakeLLM builds a fake LLM. ctx may be nil when tools are unused.
func NewFakeLLM(name string, turns []LLMTurn) *FakeLLM {
	if name == "" {
		name = "fake.llm"
	}
	return &FakeLLM{
		name:  name,
		turns: append([]LLMTurn(nil), turns...),
		clk:   RealClock(),
		bag:   &llmbase.Bag{},
	}
}

// SetContext attaches the conversation context (for tool rounds).
func (l *FakeLLM) SetContext(c *aggregate.LLMContext) { l.ctx = c }

// SetRegistry installs tool handlers used for scripted ToolCalls.
func (l *FakeLLM) SetRegistry(r *tools.Registry) {
	if l.bag == nil {
		l.bag = &llmbase.Bag{}
	}
	l.bag.SetRegistry(r)
}

// SetClock installs a virtual clock.
func (l *FakeLLM) SetClock(clk Clock) {
	if clk == nil {
		clk = RealClock()
	}
	l.mu.Lock()
	l.clk = clk
	l.mu.Unlock()
}

func (l *FakeLLM) Name() string { return l.name }

func (l *FakeLLM) Process(ctx context.Context, f frames.Frame, dir processor.Direction, emit processor.Emit) error {
	if dir == processor.Upstream {
		processor.Forward(dir, f, emit)
		return nil
	}
	switch fr := f.(type) {
	case *frames.LLMSetToolsFrame:
		if l.bag != nil {
			l.bag.SetSchema(fr.Tools)
		}
		emit.Down(f)
	case *frames.LLMRunFrame:
		l.mu.Lock()
		l.Runs++
		l.mu.Unlock()
		l.runTurn(emit)
	case *frames.LLMMessagesAppendFrame:
		if l.ctx != nil {
			for _, m := range fr.Messages {
				role, _ := m["role"].(string)
				content, _ := m["content"].(string)
				l.ctx.Append(aggregate.Message{Role: aggregate.Role(role), Content: content})
			}
		}
		emit.Down(f)
		if fr.RunLLM {
			l.mu.Lock()
			l.Runs++
			l.mu.Unlock()
			l.runTurn(emit)
		}
	default:
		emit.Down(f)
	}
	return nil
}

func (l *FakeLLM) runTurn(emit processor.Emit) {
	l.mu.Lock()
	if l.idx >= len(l.turns) {
		l.mu.Unlock()
		return
	}
	turn := l.turns[l.idx]
	l.idx++
	clk := l.clk
	h := l.H()
	l.mu.Unlock()

	if l.OnStart != nil {
		l.OnStart(turn)
	}

	push := func(ctx context.Context, ff frames.Frame) {
		if h != nil {
			_ = h.PushFrameCtx(ctx, ff, processor.Downstream)
			return
		}
		emit.Down(ff)
	}

	turnCtx := l.TurnContext()
	go func() {
		if turn.Delay > 0 {
			sleepClock(clk, turn.Delay)
		}
		if len(turn.ToolCalls) > 0 {
			l.emitTools(turnCtx, push, turn)
			return
		}
		l.emitText(turnCtx, push, turn)
	}()
}

func (l *FakeLLM) emitText(ctx context.Context, push func(context.Context, frames.Frame), turn LLMTurn) {
	push(ctx, &frames.LLMFullResponseStartFrame{})
	if turn.TTFT > 0 {
		sleepClock(l.clk, turn.TTFT)
	}
	tokens := turn.Tokens
	if len(tokens) == 0 && turn.Text != "" {
		tokens = []string{turn.Text}
	}
	for _, tok := range tokens {
		if ctx.Err() != nil {
			return
		}
		push(ctx, &frames.LLMTextFrame{Text: tok})
	}
	if turn.Usage.TotalTokens > 0 || turn.Usage.PromptTokens > 0 {
		push(ctx, &frames.MetricsFrame{Data: []frames.MetricsData{
			frames.LLMUsageMetrics{Processor: l.name, Value: turn.Usage},
			frames.TTFBMetrics{Processor: l.name, Value: turn.TTFT.Seconds()},
		}})
	}
	push(ctx, &frames.LLMFullResponseEndFrame{})
}

func (l *FakeLLM) emitTools(ctx context.Context, push func(context.Context, frames.Frame), turn LLMTurn) {
	calls := make([]aggregate.ToolCall, len(turn.ToolCalls))
	batch := make([]tools.Call, len(turn.ToolCalls))
	for i, tc := range turn.ToolCalls {
		id := tc.ID
		if id == "" {
			id = "call_" + tc.Name
		}
		args := tc.Args
		if len(args) == 0 {
			args = json.RawMessage(`{}`)
		}
		calls[i] = aggregate.ToolCall{ID: id, Name: tc.Name, Args: args}
		batch[i] = tools.Call{ID: id, Name: tc.Name, Args: args, Context: l.ctx}
	}
	push(ctx, &frames.LLMFullResponseStartFrame{})
	push(ctx, &frames.FunctionCallsStartedFrame{Batch: batch})
	for _, c := range calls {
		push(ctx, &frames.FunctionCallInProgressFrame{CallID: c.ID, Name: c.Name, Args: c.Args})
	}
	push(ctx, &frames.LLMFullResponseEndFrame{})

	llmbase.Run(ctx, l.ProcContext(), l.bag, l.ctx, "", calls, llmbase.Hooks{
		Down: func(c context.Context, f frames.Frame) error {
			push(c, f)
			return nil
		},
	})

	follow := turn.FollowUpText
	if follow == "" {
		follow = turn.Text
	}
	if follow != "" && ctx.Err() == nil {
		l.emitText(ctx, push, LLMTurn{Text: follow, Usage: turn.Usage})
	}
}

func sleepClock(clk Clock, d time.Duration) {
	if d <= 0 {
		return
	}
	if m, ok := clk.(*FakeClock); ok {
		deadline := m.Now().Add(d)
		for m.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		return
	}
	clk.Sleep(d)
}
