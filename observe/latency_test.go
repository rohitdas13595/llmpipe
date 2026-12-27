package observe_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/rohitdas13595/llmpipe/frames"
	"github.com/rohitdas13595/llmpipe/observe"
	"github.com/rohitdas13595/llmpipe/processor"
)

func TestUserBotLatencyObserverJSON(t *testing.T) {
	var buf bytes.Buffer
	hist := &observe.LatencyHistograms{}
	o := observe.NewUserBotLatencyObserver(&buf, hist)

	push := func(f frames.Frame) {
		frames.EnsureMeta(f)
		o.OnFrame(observe.FramePushed{Frame: f, Direction: processor.Downstream, Index: 0})
		// Duplicate at another index must not double-count.
		o.OnFrame(observe.FramePushed{Frame: f, Direction: processor.Downstream, Index: 3})
	}
	push(&frames.UserStoppedSpeakingFrame{})
	push(&frames.TranscriptionFrame{Text: "hi", Final: true})
	push(&frames.LLMRunFrame{})
	push(&frames.LLMTextFrame{Text: "yo"})
	push(&frames.TTSAudioRawFrame{Audio: []byte{1, 0}, SampleRate: 16000})
	push(&frames.BotStartedSpeakingFrame{})

	line := strings.TrimSpace(buf.String())
	if line == "" {
		t.Fatal("no JSON line")
	}
	var tl observe.TurnLatency
	if err := json.Unmarshal([]byte(line), &tl); err != nil {
		t.Fatal(err)
	}
	if tl.Turn != 1 || tl.UserStoppedNS == 0 || tl.BotStartedNS == 0 {
		t.Fatalf("turn = %#v", tl)
	}
	snap := hist.Snapshot()
	if len(snap["user_stop_to_bot_ms"]) != 1 {
		t.Fatalf("hist = %#v", snap)
	}
}

func TestTurnTrackingObserver(t *testing.T) {
	o := observe.NewTurnTrackingObserver()
	s := &frames.TurnStartedFrame{Index: 1}
	e := &frames.TurnEndedFrame{Index: 1, Complete: true}
	frames.EnsureMeta(s)
	frames.EnsureMeta(e)
	o.OnFrame(observe.FramePushed{Frame: s, Direction: processor.Downstream})
	o.OnFrame(observe.FramePushed{Frame: s, Direction: processor.Downstream, Index: 2})
	o.OnFrame(observe.FramePushed{Frame: e, Direction: processor.Downstream})
	if o.Started() != 1 || o.Ended() != 1 {
		t.Fatalf("started=%d ended=%d", o.Started(), o.Ended())
	}
}

func TestPrometheusObserverMetrics(t *testing.T) {
	p := observe.NewPrometheusObserver()
	mf := &frames.MetricsFrame{Data: []frames.MetricsData{
		frames.TTFBMetrics{Processor: "llm", Value: 0.05},
		frames.TTSUsageMetrics{Processor: "tts", Value: 12},
		frames.LLMUsageMetrics{Processor: "llm", Value: frames.LLMTokenUsage{PromptTokens: 3, CompletionTokens: 5, TotalTokens: 8}},
	}}
	frames.EnsureMeta(mf)
	p.OnFrame(observe.FramePushed{Frame: mf, Direction: processor.Downstream})
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rr := httptest.NewRecorder()
	p.Handler().ServeHTTP(rr, req)
	body := rr.Body.String()
	if !strings.Contains(body, "llmpipe_ttfb_seconds") || !strings.Contains(body, "llmpipe_tts_characters_total") {
		t.Fatalf("body = %s", body)
	}
}

func TestTracingObserverSmoke(t *testing.T) {
	shutdown, err := observe.InitTracer(t.Context(), observe.OTelConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = shutdown(t.Context()) }()
	o := observe.NewTracingObserver("test")
	start := &frames.StartFrame{}
	frames.EnsureMeta(start)
	o.OnFrame(observe.FramePushed{Frame: start, Direction: processor.Downstream})
	run := &frames.LLMRunFrame{}
	frames.EnsureMeta(run)
	o.OnFrame(observe.FramePushed{Frame: run, Direction: processor.Downstream})
	end := &frames.LLMFullResponseEndFrame{}
	frames.EnsureMeta(end)
	o.OnFrame(observe.FramePushed{Frame: end, Direction: processor.Downstream})
	done := &frames.EndFrame{}
	frames.EnsureMeta(done)
	o.OnFrame(observe.FramePushed{Frame: done, Direction: processor.Downstream})
}
