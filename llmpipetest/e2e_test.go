package llmpipetest_test

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/rohitdas13595/llmpipe/frames"
	"github.com/rohitdas13595/llmpipe/llmpipetest"
	"github.com/rohitdas13595/llmpipe/observe"
	"github.com/rohitdas13595/llmpipe/pipeline"
	"github.com/rohitdas13595/llmpipe/processors/tools"
)

func TestScenarioHelloWorld(t *testing.T) {
	s := llmpipetest.NewScenario(t,
		llmpipetest.WithLLMTurns(llmpipetest.LLMTurn{Text: "Hello there."}),
	)
	s.Run(
		llmpipetest.UserSays("hi"),
		llmpipetest.ExpectBotAudio(100),
		llmpipetest.ExpectAssistantContext("Hello"),
		llmpipetest.AdvancePlayClock(2*time.Second),
	)
}

func TestScenarioInterrupt(t *testing.T) {
	s := llmpipetest.NewScenario(t,
		llmpipetest.WithLLMTurns(llmpipetest.LLMTurn{
			Text: "Hello there. And more words that take a while to speak.",
		}),
	)
	s.TTS.CharMS = 80
	s.Run(
		llmpipetest.UserSays("hi"),
		llmpipetest.ExpectBotAudio(200),
		llmpipetest.InterruptAt(200*time.Millisecond, "hey"),
		llmpipetest.ExpectClear(),
		llmpipetest.ExpectNoMoreAudio(40*time.Millisecond),
	)
}

func TestScenarioToolCall(t *testing.T) {
	reg := tools.NewRegistry()
	reg.Register(tools.Function{Name: "get_weather", Parameters: map[string]any{
		"type": "object",
		"properties": map[string]any{
			"location": map[string]any{"type": "string"},
		},
	}}, func(ctx context.Context, c tools.Call) (tools.Result, error) {
		return tools.Result{Content: `{"temp":18}`}, nil
	})
	s := llmpipetest.NewScenario(t,
		llmpipetest.WithLLMTurns(llmpipetest.LLMTurn{
			ToolCalls: []llmpipetest.ToolCallScript{{
				ID: "c1", Name: "get_weather", Args: json.RawMessage(`{"location":"Paris"}`),
			}},
			FollowUpText: "It is 18 degrees in Paris.",
		}),
	)
	s.LLM.SetRegistry(reg)
	s.Run(
		llmpipetest.UserSays("weather in Paris?"),
		llmpipetest.ExpectAssistantContext("18"),
		llmpipetest.ExpectBotAudio(100),
	)
}

func TestScenarioLatencyObserver(t *testing.T) {
	var buf bytes.Buffer
	hist := &observe.LatencyHistograms{}
	lat := observe.NewUserBotLatencyObserver(&buf, hist)
	turns := observe.NewTurnTrackingObserver()
	s := llmpipetest.NewScenario(t,
		llmpipetest.WithLLMTurns(llmpipetest.LLMTurn{Text: "pong"}),
		llmpipetest.WithTaskOptions(pipeline.WithObservers(lat, turns)),
	)
	// Insert turn tracking processor by rebuilding — observer alone is enough for latency.
	s.Run(
		llmpipetest.UserSays("ping"),
		llmpipetest.ExpectBotAudio(50),
		llmpipetest.ExpectAssistantContext("pong"),
		llmpipetest.Do(func(t *testing.T, s *llmpipetest.Scenario) {
			t.Helper()
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				if lat.Turns() >= 1 && strings.Contains(buf.String(), `"turn"`) {
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
			t.Fatalf("latency JSON missing; turns=%d buf=%q", lat.Turns(), buf.String())
		}),
	)
}

func TestHarnessUnderTenSeconds(t *testing.T) {
	start := time.Now()
	TestScenarioHelloWorld(t)
	TestScenarioInterrupt(t)
	TestScenarioToolCall(t)
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Fatalf("harness suite took %s, want < 10s", elapsed)
	}
}

func TestFakeSTTScript(t *testing.T) {
	s := llmpipetest.NewScenario(t,
		llmpipetest.WithSTTScripts(llmpipetest.ScriptedTranscript{Text: "scripted", Final: true}),
		llmpipetest.WithLLMTurns(llmpipetest.LLMTurn{Text: "ok"}),
	)
	s.Run(
		llmpipetest.Do(func(t *testing.T, s *llmpipetest.Scenario) {
			t.Helper()
			if err := s.Transport.PushFrames(context.Background(),
				&frames.UserStartedSpeakingFrame{},
				&frames.UserStoppedSpeakingFrame{},
			); err != nil {
				t.Fatal(err)
			}
		}),
		llmpipetest.ExpectAssistantContext("ok"),
	)
}
