// Command twilio runs a minimal voice pipeline over Twilio Media Streams.
//
// Setup (ngrok or similar for a public URL):
//
//  1. TWILIO_ACCOUNT_SID / TWILIO_AUTH_TOKEN from the Twilio console.
//  2. go run ./examples/twilio -addr :8080
//  3. Point a Twilio phone number's Voice webhook (HTTP POST) at
//     https://<public-host>/twiml
//  4. Place a call; Twilio opens a bidirectional Media Stream to /ws.
//
// The TwiML response instructs Twilio to open a Media Stream WebSocket.
// Barge-in sends Twilio's {"event":"clear","streamSid":...} message.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/rohitdas13595/llmpipe/aggregate"
	"github.com/rohitdas13595/llmpipe/frames"
	"github.com/rohitdas13595/llmpipe/pipeline"
	"github.com/rohitdas13595/llmpipe/processor"
	"github.com/rohitdas13595/llmpipe/serializers"
	"github.com/rohitdas13595/llmpipe/transport/ws"
)

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	public := flag.String("public", "", "public wss base URL (default: derive from request Host)")
	flag.Parse()

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/twiml", func(w http.ResponseWriter, r *http.Request) {
		host := *public
		if host == "" {
			host = "wss://" + r.Host
		}
		host = strings.TrimRight(host, "/")
		twiml := fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Connect>
    <Stream url="%s/ws" />
  </Connect>
</Response>`, host)
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(twiml))
	})
	mux.HandleFunc("/ws", handleMediaStream)

	srv := &http.Server{Addr: *addr, Handler: mux}
	go func() {
		log.Printf("twilio example listening on %s (POST /twiml, WS /ws)", *addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	_ = srv.Shutdown(context.Background())
}

func handleMediaStream(w http.ResponseWriter, r *http.Request) {
	ser := serializers.NewTwilio("", 8000)
	var task *pipeline.PipelineTask
	queue := func(ctx context.Context, fs []frames.Frame) error {
		if task == nil {
			return nil
		}
		return task.QueueFrames(ctx, fs)
	}
	mt := ws.NewMediaTransport(ser, queue)

	// Demo pipeline: echo a short tone when the caller sends audio, so a
	// live call proves clear/media without requiring STT/LLM/TTS keys.
	ctxBag := aggregate.NewLLMContext("You are a telephony demo.")
	_ = ctxBag
	echo := processor.Func{
		N: "echo-beep",
		F: func(ctx context.Context, f frames.Frame, dir processor.Direction, emit processor.Emit) error {
			if dir != processor.Downstream {
				processor.Forward(dir, f, emit)
				return nil
			}
			if _, ok := f.(*frames.InputAudioRawFrame); ok {
				// 200 ms of silence @ 8 kHz as a stand-in for TTS audio.
				pcm := make([]byte, 1600)
				emit.Down(&frames.TTSAudioRawFrame{Audio: pcm, SampleRate: 8000, NumChannels: 1})
			}
			if _, ok := f.(*frames.InputDTMFFrame); ok {
				emit.Up(&frames.InterruptionTaskFrame{})
			}
			processor.Forward(dir, f, emit)
			return nil
		},
	}

	pl := pipeline.NewPipeline(mt.Input(), echo, mt.Output())
	task = pipeline.NewPipelineTask(pl)
	runCtx, cancel := context.WithCancel(r.Context())
	mt.OnDisconnect = cancel
	done := make(chan error, 1)
	go func() { done <- task.Run(runCtx) }()

	_ = mt.HandleWebSocket(w, r)
	cancel()
	task.Cancel()
	<-done
}
