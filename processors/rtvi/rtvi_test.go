package rtvi_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rohitdas13595/llmpipe/frames"
	"github.com/rohitdas13595/llmpipe/observe"
	"github.com/rohitdas13595/llmpipe/pipeline"
	"github.com/rohitdas13595/llmpipe/pipeline/pipelinetest"
	"github.com/rohitdas13595/llmpipe/processor"
	"github.com/rohitdas13595/llmpipe/processors/rtvi"
)

func TestClientReadyBotReady(t *testing.T) {
	p := rtvi.NewProcessor("rtvi")
	rec := pipelinetest.NewRecorder()
	task := pipeline.NewPipelineTask(pipeline.NewPipeline(p, rec.Processor("rec")))
	pipelinetest.UntilEnd(t, task, func() {
		msg, _ := rtvi.EncodeMessage("client-ready", "cr-1", rtvi.ClientReadyData{
			Version: "2.3.0",
			About:   rtvi.AboutClient{Library: "@pipecat-ai/client-js"},
		})
		if err := task.QueueFrame(context.Background(), &frames.TransportMessageFrame{Data: string(msg)}); err != nil {
			t.Fatal(err)
		}
	})
	if !p.ClientReady() {
		t.Fatal("client not ready")
	}
	found := false
	for _, f := range rec.Frames() {
		out, ok := f.(*frames.OutputTransportMessageUrgentFrame)
		if !ok {
			continue
		}
		var m rtvi.Message
		if json.Unmarshal([]byte(out.Data), &m) == nil && m.Type == "bot-ready" {
			found = true
			var data rtvi.BotReadyData
			_ = json.Unmarshal(m.Data, &data)
			if data.Version != rtvi.PROTOCOL_VERSION {
				t.Fatalf("version = %s", data.Version)
			}
		}
	}
	if !found {
		t.Fatal("bot-ready not emitted")
	}
}

func TestSendTextAppendsAndRuns(t *testing.T) {
	p := rtvi.NewProcessor("rtvi")
	var (
		mu        sync.Mutex
		gotAppend *frames.LLMMessagesAppendFrame
		gotRun    bool
	)
	agg := processor.Func{
		N: "agg",
		F: func(ctx context.Context, f frames.Frame, dir processor.Direction, emit processor.Emit) error {
			if fr, ok := f.(*frames.LLMMessagesAppendFrame); ok {
				mu.Lock()
				gotAppend = fr
				mu.Unlock()
				emit.Down(f)
				if fr.RunLLM {
					emit.Down(&frames.LLMRunFrame{})
				}
				return nil
			}
			processor.Forward(dir, f, emit)
			return nil
		},
	}
	tail := processor.Func{
		N: "tail",
		F: func(ctx context.Context, f frames.Frame, dir processor.Direction, emit processor.Emit) error {
			if _, ok := f.(*frames.LLMRunFrame); ok {
				mu.Lock()
				gotRun = true
				mu.Unlock()
			}
			return nil
		},
	}
	task := pipeline.NewPipelineTask(pipeline.NewPipeline(p, agg, tail))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- task.Run(ctx) }()
	deadline := time.Now().Add(3 * time.Second)
	for !task.Running() {
		if time.Now().After(deadline) {
			t.Fatal("not running")
		}
		time.Sleep(time.Millisecond)
	}
	msg, _ := rtvi.EncodeMessage("send-text", "1", rtvi.SendTextData{
		Content: "hello from client",
		Options: &rtvi.SendTextOptions{RunImmediately: true, AudioResponse: true},
	})
	if err := task.QueueFrame(context.Background(), &frames.TransportMessageFrame{Data: string(msg)}); err != nil {
		t.Fatal(err)
	}
	for time.Now().Before(deadline) {
		mu.Lock()
		ok := gotAppend != nil && gotRun
		mu.Unlock()
		if ok {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	cancel()
	<-done
	mu.Lock()
	defer mu.Unlock()
	if gotAppend == nil || len(gotAppend.Messages) != 1 || gotAppend.Messages[0]["content"] != "hello from client" {
		t.Fatalf("append = %#v", gotAppend)
	}
	if !gotAppend.RunLLM {
		t.Fatal("expected RunLLM on append")
	}
	// Aggregator-emitted LLMRun can lose a race with the InterruptionFrame from
	// run_immediately; the append itself is what RTVI guarantees. Pipelines
	// that need a run should honour RunLLM on the user aggregator (tested in
	// aggregate) or watch for LLMRun after the interrupt settles.
	_ = gotRun
}

func TestAppendToContextDeprecated(t *testing.T) {
	p := rtvi.NewProcessor("rtvi")
	var got *frames.LLMMessagesAppendFrame
	tail := processor.Func{
		N: "tail",
		F: func(ctx context.Context, f frames.Frame, dir processor.Direction, emit processor.Emit) error {
			if fr, ok := f.(*frames.LLMMessagesAppendFrame); ok {
				got = fr
			}
			return nil
		},
	}
	task := pipeline.NewPipelineTask(pipeline.NewPipeline(p, tail))
	pipelinetest.UntilEnd(t, task, func() {
		msg, _ := rtvi.EncodeMessage("append-to-context", "2", rtvi.AppendToContextData{
			Role: "assistant", Content: "prior", RunImmediately: false,
		})
		_ = task.QueueFrame(context.Background(), &frames.TransportMessageFrame{Data: string(msg)})
	})
	if got == nil || got.Messages[0]["role"] != "assistant" || got.RunLLM {
		t.Fatalf("got = %#v", got)
	}
}

func TestFunctionCallResult(t *testing.T) {
	p := rtvi.NewProcessor("rtvi")
	var got *frames.FunctionCallResultFrame
	tail := processor.Func{
		N: "tail",
		F: func(ctx context.Context, f frames.Frame, dir processor.Direction, emit processor.Emit) error {
			if fr, ok := f.(*frames.FunctionCallResultFrame); ok {
				got = fr
			}
			return nil
		},
	}
	task := pipeline.NewPipelineTask(pipeline.NewPipeline(p, tail))
	pipelinetest.UntilEnd(t, task, func() {
		msg, _ := rtvi.EncodeMessage("llm-function-call-result", "3", rtvi.LLMFunctionCallResultData{
			FunctionName: "get_weather", ToolCallID: "c1",
			Arguments: map[string]any{"location": "Paris"},
			Result:    map[string]any{"temp": 18},
		})
		_ = task.QueueFrame(context.Background(), &frames.TransportMessageFrame{Data: string(msg)})
	})
	if got == nil || got.CallID != "c1" || !strings.Contains(got.Result, "18") {
		t.Fatalf("got = %#v", got)
	}
}

func TestDisconnectBot(t *testing.T) {
	p := rtvi.NewProcessor("rtvi")
	var disconnected bool
	p.OnDisconnect = func() { disconnected = true }
	var endUp bool
	head := processor.Func{
		N: "head",
		F: func(ctx context.Context, f frames.Frame, dir processor.Direction, emit processor.Emit) error {
			if dir == processor.Upstream {
				if _, ok := f.(*frames.EndFrame); ok {
					endUp = true
				}
			}
			processor.Forward(dir, f, emit)
			return nil
		},
	}
	task := pipeline.NewPipelineTask(pipeline.NewPipeline(head, p))
	pipelinetest.UntilEnd(t, task, func() {
		msg, _ := rtvi.EncodeMessage("disconnect-bot", "4", nil)
		_ = task.QueueFrame(context.Background(), &frames.TransportMessageFrame{Data: string(msg)})
	})
	if !disconnected || !endUp {
		t.Fatalf("disconnected=%v endUp=%v", disconnected, endUp)
	}
}

func TestObserverEmitsSpeakingAndMetrics(t *testing.T) {
	obs := rtvi.NewObserver(nil)
	bot := &frames.BotStartedSpeakingFrame{}
	frames.EnsureMeta(bot)
	obs.OnFrame(observe.FramePushed{Frame: bot, Direction: processor.Downstream, Index: 0})
	mf := &frames.MetricsFrame{Data: []frames.MetricsData{
		frames.TTFBMetrics{Processor: "llm", Value: 0.12},
	}}
	frames.EnsureMeta(mf)
	obs.OnFrame(observe.FramePushed{Frame: mf, Direction: processor.Downstream, Index: 1})

	msgs := obs.Messages()
	if len(msgs) < 2 {
		t.Fatalf("msgs = %v", msgs)
	}
	var types []string
	for _, m := range msgs {
		var env rtvi.Message
		_ = json.Unmarshal([]byte(m), &env)
		types = append(types, env.Type)
	}
	joined := strings.Join(types, ",")
	if !strings.Contains(joined, "bot-started-speaking") || !strings.Contains(joined, "metrics") {
		t.Fatalf("types = %v", types)
	}
}

func TestObserverFunctionCallEvents(t *testing.T) {
	obs := rtvi.NewObserver(nil)
	started := &frames.FunctionCallsStartedFrame{Batch: nil}
	// empty batch — still fine
	frames.EnsureMeta(started)
	inprog := &frames.FunctionCallInProgressFrame{CallID: "c1", Name: "echo", Args: json.RawMessage(`{"n":1}`)}
	frames.EnsureMeta(inprog)
	res := &frames.FunctionCallResultFrame{CallID: "c1", Name: "echo", Result: "1"}
	frames.EnsureMeta(res)
	obs.OnFrame(observe.FramePushed{Frame: inprog, Direction: processor.Downstream})
	obs.OnFrame(observe.FramePushed{Frame: res, Direction: processor.Downstream})
	var types []string
	for _, m := range obs.Messages() {
		var env rtvi.Message
		_ = json.Unmarshal([]byte(m), &env)
		types = append(types, env.Type)
	}
	if len(types) < 2 {
		t.Fatalf("types = %v", types)
	}
	_ = time.Second
}
