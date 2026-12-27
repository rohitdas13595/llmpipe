package ws

import (
	"context"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"

	"github.com/rohitdas13595/llmpipe/frames"
	"github.com/rohitdas13595/llmpipe/processor"
	"github.com/rohitdas13595/llmpipe/serializers"
	"github.com/rohitdas13595/llmpipe/transport/base"
)

// MediaTransport is a WebSocket server transport driven by a MediaSerializer
// (Twilio / Telnyx / Plivo). Inbound text messages are deserialized into
// frames; outbound TTS PCM is serialized to provider media JSON; barge-in
// sends the provider's clear message.
type MediaTransport struct {
	Ser   serializers.MediaSerializer
	mu    sync.RWMutex
	conn  *websocket.Conn
	queue func(context.Context, []frames.Frame) error
	// OnDisconnect is called when the WebSocket closes.
	OnDisconnect func()
	// OnStreamEvent is optional; called for start/stop/mark before queuing.
	OnStreamEvent func(*frames.StreamEventFrame)
}

// NewMediaTransport creates a serializer-driven telephony transport.
func NewMediaTransport(ser serializers.MediaSerializer, queue func(context.Context, []frames.Frame) error) *MediaTransport {
	return &MediaTransport{Ser: ser, queue: queue}
}

func (t *MediaTransport) setConn(c *websocket.Conn) {
	t.mu.Lock()
	t.conn = c
	t.mu.Unlock()
}

func (t *MediaTransport) getConn() *websocket.Conn {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.conn
}

// SampleRate is the pipeline PCM rate after decode.
func (t *MediaTransport) SampleRate() int {
	if t.Ser == nil {
		return 16000
	}
	return t.Ser.PipelineSampleRate()
}

// Input is a passthrough; audio arrives via QueueFrames from HandleWebSocket.
func (t *MediaTransport) Input() processor.Processor {
	return processor.Func{
		N: "ws.media.input",
		F: func(ctx context.Context, f frames.Frame, dir processor.Direction, emit processor.Emit) error {
			emit.Down(f)
			return nil
		},
	}
}

// Output paces TTS audio, serializes it through the MediaSerializer, and
// clears the provider buffer on interruption.
func (t *MediaTransport) Output() processor.Processor {
	ao := &base.AudioOutput{
		SampleRate: t.SampleRate(),
		Write:      t.writeAudio,
		Clear:      t.clear,
	}
	return &mediaOutput{t: t, ao: ao}
}

type mediaOutput struct {
	t  *MediaTransport
	ao *base.AudioOutput
}

func (o *mediaOutput) Name() string { return "ws.media.output" }

func (o *mediaOutput) Setup(ctx context.Context, h processor.Handle) error {
	o.ao.Start(ctx, h)
	return nil
}

func (o *mediaOutput) Cleanup(context.Context) error {
	o.ao.Stop()
	return nil
}

func (o *mediaOutput) Process(ctx context.Context, f frames.Frame, dir processor.Direction, emit processor.Emit) error {
	if dir == processor.Downstream {
		switch fr := f.(type) {
		case *frames.OutputTransportMessageFrame:
			_ = o.t.writeText([]byte(fr.Data))
		case *frames.OutputTransportMessageUrgentFrame:
			if fr.Data != frames.TransportClearPayload {
				_ = o.t.writeText([]byte(fr.Data))
			}
		}
	}
	return o.ao.Handle(f, dir, emit)
}

func (t *MediaTransport) writeAudio(pcm []byte) error {
	if t.Ser == nil || len(pcm) == 0 {
		return nil
	}
	b, err := t.Ser.Serialize(&frames.TTSAudioRawFrame{
		Audio: pcm, SampleRate: t.SampleRate(), NumChannels: 1,
	})
	if err != nil || len(b) == 0 {
		return err
	}
	return t.writeText(b)
}

func (t *MediaTransport) clear() error {
	if t.Ser == nil {
		return nil
	}
	return t.writeText(t.Ser.ClearPayload())
}

func (t *MediaTransport) writeText(b []byte) error {
	c := t.getConn()
	if c == nil || len(b) == 0 {
		return nil
	}
	return c.WriteMessage(websocket.TextMessage, b)
}

// HandleWebSocket upgrades the HTTP request and reads provider JSON messages.
func (t *MediaTransport) HandleWebSocket(w http.ResponseWriter, r *http.Request) error {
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
			&frames.StartFrame{SampleRate: t.SampleRate(), NumChannels: 1},
		})
	}

	for {
		mt, data, err := c.ReadMessage()
		if err != nil {
			return err
		}
		if mt != websocket.TextMessage && mt != websocket.BinaryMessage {
			continue
		}
		if t.Ser == nil || t.queue == nil {
			continue
		}
		f, err := t.Ser.Deserialize(data)
		if err != nil || f == nil {
			continue
		}
		if ev, ok := f.(*frames.StreamEventFrame); ok {
			if fn := t.OnStreamEvent; fn != nil {
				fn(ev)
			}
			if ev.Event == "stop" {
				_ = t.queue(context.Background(), []frames.Frame{ev, &frames.EndFrame{}})
				return nil
			}
		}
		_ = t.queue(context.Background(), []frames.Frame{f})
	}
}
