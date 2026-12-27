package ws

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/rohitdas13595/llmpipe/frames"
	"github.com/rohitdas13595/llmpipe/internal/g711"
	"github.com/rohitdas13595/llmpipe/pipeline"
	"github.com/rohitdas13595/llmpipe/processor"
	"github.com/rohitdas13595/llmpipe/serializers"
)

func TestMediaTransportTwilioCall(t *testing.T) {
	var mu sync.Mutex
	var got []frames.Frame
	ser := serializers.NewTwilio("", 8000)
	var task *pipeline.PipelineTask
	queue := func(ctx context.Context, fs []frames.Frame) error {
		mu.Lock()
		got = append(got, fs...)
		mu.Unlock()
		if task != nil {
			return task.QueueFrames(ctx, fs)
		}
		return nil
	}
	mt := NewMediaTransport(ser, queue)

	// Minimal pipeline: input → sink collector for output frames.
	var outMu sync.Mutex
	var clientMsgs []string
	sink := processor.Func{
		N: "sink",
		F: func(ctx context.Context, f frames.Frame, dir processor.Direction, emit processor.Emit) error {
			return nil
		},
	}
	pl := pipeline.NewPipeline(mt.Input(), mt.Output(), sink)
	task = pipeline.NewPipelineTask(pl)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- task.Run(ctx) }()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = mt.HandleWebSocket(w, r)
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	c, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if resp != nil && resp.Body != nil {
		defer resp.Body.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	start, _ := json.Marshal(map[string]any{
		"event": "start", "streamSid": "MZtest",
		"start": map[string]any{"streamSid": "MZtest"},
	})
	if err := c.WriteMessage(websocket.TextMessage, start); err != nil {
		t.Fatal(err)
	}

	ulaw := g711.PCMToUlaw(make([]byte, 160*2))
	media, _ := json.Marshal(map[string]any{
		"event": "media", "streamSid": "MZtest",
		"media": map[string]any{"payload": base64.StdEncoding.EncodeToString(ulaw)},
	})
	if err := c.WriteMessage(websocket.TextMessage, media); err != nil {
		t.Fatal(err)
	}

	// Push TTS audio through the output path.
	time.Sleep(30 * time.Millisecond)
	_ = task.QueueFrames(context.Background(), []frames.Frame{
		&frames.TTSAudioRawFrame{Audio: make([]byte, 320), SampleRate: 8000, NumChannels: 1},
	})

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_ = c.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		_, data, err := c.ReadMessage()
		if err != nil {
			continue
		}
		outMu.Lock()
		clientMsgs = append(clientMsgs, string(data))
		outMu.Unlock()
		var msg map[string]any
		if json.Unmarshal(data, &msg) == nil && msg["event"] == "media" {
			break
		}
	}
	outMu.Lock()
	n := len(clientMsgs)
	outMu.Unlock()
	if n == 0 {
		t.Fatal("expected media message to client")
	}

	// Interruption → clear.
	_ = task.QueueFrames(context.Background(), []frames.Frame{&frames.InterruptionFrame{}})
	cleared := false
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_ = c.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		_, data, err := c.ReadMessage()
		if err != nil {
			continue
		}
		if strings.Contains(string(data), `"event":"clear"`) {
			cleared = true
			break
		}
	}
	if !cleared {
		t.Fatal("expected clear message after interruption")
	}

	mu.Lock()
	defer mu.Unlock()
	var sawAudio, sawStart bool
	for _, f := range got {
		switch f.(type) {
		case *frames.InputAudioRawFrame:
			sawAudio = true
		case *frames.StreamEventFrame:
			sawStart = true
		}
	}
	if !sawAudio || !sawStart {
		t.Fatalf("inbound frames missing audio/start: %#v", got)
	}
	task.Cancel()
	<-done
}
