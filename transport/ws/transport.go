// Package ws provides a WebSocket PCM transport with Input/Output processors.
package ws

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"

	"github.com/gorilla/websocket"

	"github.com/rohitdas13595/llmpipe/frames"
	"github.com/rohitdas13595/llmpipe/processor"
	"github.com/rohitdas13595/llmpipe/transport/base"
)

// Transport serves browser/raw PCM clients (16-bit LE mono).
type Transport struct {
	SampleRate int
	mu         sync.RWMutex
	conn       *websocket.Conn
	writer     *base.WSWriter
	queue      func(context.Context, []frames.Frame) error
	// OnDisconnect is called when the WebSocket closes (client gone or read error). Use it to stop the pipeline.
	OnDisconnect func()
}

// NewTransport creates a WS transport. queue injects frames at pipeline start (typically task.QueueFrames).
func NewTransport(sampleRate int, queue func(context.Context, []frames.Frame) error) *Transport {
	if sampleRate <= 0 {
		sampleRate = 16000
	}
	return &Transport{SampleRate: sampleRate, queue: queue}
}

func (t *Transport) setConn(c *websocket.Conn) {
	t.mu.Lock()
	t.conn = c
	t.mu.Unlock()
}

// writer is set by Output() so SendText can reach the client.
func (t *Transport) setWriter(w *base.WSWriter) {
	t.mu.Lock()
	t.writer = w
	t.mu.Unlock()
}

// SendText writes a text websocket message (RTVI JSON). Safe from any goroutine.
func (t *Transport) SendText(payload string) error {
	t.mu.RLock()
	w := t.writer
	t.mu.RUnlock()
	if w == nil {
		return nil
	}
	return w.WriteText([]byte(payload))
}

// Input is a passthrough processor (audio arrives via QueueFrames from HTTP handler).
func (t *Transport) Input() processor.Processor {
	return processor.Func{
		N: "ws.input",
		F: func(ctx context.Context, f frames.Frame, dir processor.Direction, emit processor.Emit) error {
			emit.Down(f)
			return nil
		},
	}
}

// Output paces TTS audio onto the WebSocket and sends {"type":"clear"} when
// the pipeline is interrupted.
func (t *Transport) Output() processor.Processor {
	get := func() *websocket.Conn {
		t.mu.RLock()
		defer t.mu.RUnlock()
		return t.conn
	}
	w := base.NewWSWriter(get)
	t.setWriter(w)
	ao := &base.AudioOutput{
		SampleRate: t.SampleRate,
		Write:      w.Write,
		Clear:      w.Clear,
	}
	return &wsOutput{t: t, ao: ao, w: w}
}

type wsOutput struct {
	t  *Transport
	ao *base.AudioOutput
	w  *base.WSWriter
}

func (o *wsOutput) Name() string { return "ws.output" }

func (o *wsOutput) Setup(ctx context.Context, h processor.Handle) error {
	o.ao.Start(ctx, h)
	return nil
}

func (o *wsOutput) Cleanup(context.Context) error {
	o.ao.Stop()
	o.w.Stop()
	if o.t != nil {
		o.t.setWriter(nil)
	}
	return nil
}

func (o *wsOutput) Process(ctx context.Context, f frames.Frame, dir processor.Direction, emit processor.Emit) error {
	if dir == processor.Downstream {
		switch fr := f.(type) {
		case *frames.OutputTransportMessageFrame:
			_ = o.w.WriteText([]byte(fr.Data))
		case *frames.OutputTransportMessageUrgentFrame:
			if fr.Data != frames.TransportClearPayload {
				_ = o.w.WriteText([]byte(fr.Data))
			}
		}
	}
	return o.ao.Handle(f, dir, emit)
}

// Upgrader is used by HandleWebSocket.
var Upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

// HandleWebSocket upgrades HTTP, stores conn, and reads binary PCM into the pipeline.
func (t *Transport) HandleWebSocket(w http.ResponseWriter, r *http.Request) error {
	c, err := Upgrader.Upgrade(w, r, nil)
	if err != nil {
		return err
	}
	t.setConn(c)
	defer func() {
		t.setConn(nil)
		_ = c.Close()
		if fn := t.OnDisconnect; fn != nil {
			fn()
		}
	}()

	if t.queue != nil {
		_ = t.queue(r.Context(), []frames.Frame{
			&frames.StartFrame{SampleRate: t.SampleRate, NumChannels: 1},
		})
	}

	for {
		mt, data, err := c.ReadMessage()
		if err != nil {
			return err
		}
		if mt == websocket.TextMessage && t.queue != nil {
			if handleWSControl(data, t.queue) {
				continue
			}
		}
		if mt != websocket.BinaryMessage || len(data) == 0 {
			continue
		}
		if t.queue != nil {
			_ = t.queue(context.Background(), []frames.Frame{
				&frames.InputAudioRawFrame{
					Audio:       data,
					SampleRate:  t.SampleRate,
					NumChannels: 1,
				},
			})
		}
	}
}

// wsControlJSON is a small client → server control payload (demo UI "End utterance").
type wsControlJSON struct {
	EndUtterance bool `json:"endUtterance"`
}

// handleWSControl returns true if the message was consumed as a control (not PCM).
func handleWSControl(data []byte, queue func(context.Context, []frames.Frame) error) bool {
	s := strings.TrimSpace(string(data))
	if s == "" {
		return false
	}
	var c wsControlJSON
	if json.Unmarshal(data, &c) == nil && c.EndUtterance {
		_ = queue(context.Background(), []frames.Frame{&frames.UserStoppedSpeakingFrame{}})
		return true
	}
	// Plain-text fallback for quick tests
	if strings.EqualFold(s, "end") || strings.EqualFold(s, "end_utterance") {
		_ = queue(context.Background(), []frames.Frame{&frames.UserStoppedSpeakingFrame{}})
		return true
	}
	// RTVI (and other JSON control) → TransportMessageFrame for processors/rtvi.
	if len(s) > 0 && s[0] == '{' {
		var probe struct {
			Label string `json:"label"`
			Type  string `json:"type"`
		}
		if json.Unmarshal(data, &probe) == nil && (probe.Label == "rtvi-ai" || probe.Type != "") {
			_ = queue(context.Background(), []frames.Frame{
				&frames.TransportMessageFrame{Data: string(data)},
			})
			return true
		}
	}
	return false
}
