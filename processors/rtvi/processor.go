package rtvi

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/rohitdas13595/llmpipe/frames"
	"github.com/rohitdas13595/llmpipe/processor"
	"github.com/rohitdas13595/llmpipe/services"
)

// Processor handles inbound RTVI client messages (TransportMessageFrame) and
// emits bot-ready / error-response as OutputTransportMessage frames.
// Outbound speaking/transcription/LLM/TTS/metrics events are produced by Observer.
type Processor struct {
	services.Slot
	name string

	mu            sync.Mutex
	clientReady   bool
	clientVersion [3]int
	readyID       string
	botReady      bool

	// About is included in bot-ready (library name/version).
	About map[string]any
	// Capabilities is included in bot-ready for protocol 2.2+.
	Capabilities *BotCapabilities
	// OnClientReady is called after bot-ready is queued.
	OnClientReady func()
	// OnDisconnect is called when the client sends disconnect-bot.
	OnDisconnect func()
	// Logger defaults to slog.Default.
	Logger *slog.Logger

	msgID atomic.Uint64
}

// NewProcessor builds an RTVI processor named name.
func NewProcessor(name string) *Processor {
	if name == "" {
		name = "rtvi"
	}
	return &Processor{
		name: name,
		About: map[string]any{
			"library":         "llmpipe",
			"library_version": "0.4.0",
		},
		Capabilities: &BotCapabilities{
			SendAudio: true, SendText: true,
			ReceiveAudio: true, ReceiveText: true,
			Metrics: true,
		},
	}
}

func (p *Processor) Name() string { return p.name }

func (p *Processor) log() *slog.Logger {
	if p.Logger != nil {
		return p.Logger
	}
	return slog.Default()
}

// ClientReady reports whether client-ready was received.
func (p *Processor) ClientReady() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.clientReady
}

// ClientVersion returns the negotiated [major,minor,patch], or zeros.
func (p *Processor) ClientVersion() [3]int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.clientVersion
}

// SetBotReady sends bot-ready (idempotent after the first call).
func (p *Processor) SetBotReady() {
	p.mu.Lock()
	if p.botReady {
		p.mu.Unlock()
		return
	}
	p.botReady = true
	id := p.readyID
	if id == "" {
		id = "bot-ready"
	}
	about := p.About
	caps := p.Capabilities
	p.mu.Unlock()

	data := BotReadyData{Version: PROTOCOL_VERSION, About: about, Capabilities: caps}
	b, err := EncodeMessage("bot-ready", id, data)
	if err != nil {
		return
	}
	p.pushOut(string(b), true)
}

func (p *Processor) Process(ctx context.Context, f frames.Frame, dir processor.Direction, emit processor.Emit) error {
	if dir == processor.Upstream {
		processor.Forward(dir, f, emit)
		return nil
	}
	switch fr := f.(type) {
	case *frames.TransportMessageFrame:
		p.handleTransport(fr.Data, emit)
		return nil
	case *sendTextFollowUp:
		p.emitAppend(fr.role, fr.content, fr.run, emit)
		return nil
	default:
		processor.Forward(dir, f, emit)
		return nil
	}
}

func (p *Processor) handleTransport(raw string, emit processor.Emit) {
	msg, ok, err := ParseMessage([]byte(raw))
	if err != nil {
		p.sendError("", fmt.Sprintf("Invalid RTVI transport message: %v", err), emit)
		return
	}
	if !ok {
		return // not an RTVI message; drop (do not forward)
	}
	switch msg.Type {
	case "client-ready":
		p.handleClientReady(msg, emit)
	case "disconnect-bot":
		if p.OnDisconnect != nil {
			p.OnDisconnect()
		}
		emit.Up(&frames.EndFrame{})
	case "send-text":
		p.handleSendText(msg, emit)
	case "append-to-context":
		p.log().Warn("append-to-context is deprecated; prefer send-text")
		p.handleAppendToContext(msg, emit)
	case "llm-function-call-result":
		p.handleFunctionResult(msg, emit)
	case "client-message":
		// Forward as a transport message for app handlers; acknowledge nothing.
		emit.Down(&frames.TransportMessageFrame{Data: string(mustJSON(msg))})
	default:
		p.sendErrorResponse(msg.ID, fmt.Sprintf("Unsupported type %s", msg.Type), emit)
	}
}

func (p *Processor) handleClientReady(msg Message, emit processor.Emit) {
	var data ClientReadyData
	_ = json.Unmarshal(msg.Data, &data)
	var ver [3]int
	var versionErr string
	if data.Version != "" {
		parts := strings.Split(data.Version, ".")
		if len(parts) != 3 {
			versionErr = fmt.Sprintf("Invalid client version format (%s).", data.Version)
		} else {
			for i := 0; i < 3; i++ {
				n, err := strconv.Atoi(parts[i])
				if err != nil {
					versionErr = fmt.Sprintf("Invalid client version format (%s).", data.Version)
					break
				}
				ver[i] = n
			}
		}
		if versionErr == "" {
			serverMajor, _ := strconv.Atoi(strings.Split(PROTOCOL_VERSION, ".")[0])
			if ver[0] != serverMajor && ver[0] != 1 {
				versionErr = fmt.Sprintf("RTVI version %s is not compatible with server protocol %s.", data.Version, PROTOCOL_VERSION)
			}
		}
	} else {
		versionErr = "Client version unknown."
	}
	if versionErr != "" {
		versionErr += " Compatibility issues may occur."
		p.log().Warn(versionErr)
		p.sendErrorResponse(msg.ID, versionErr, emit)
	}
	p.mu.Lock()
	p.clientReady = true
	p.clientVersion = ver
	p.readyID = msg.ID
	p.botReady = false
	cb := p.OnClientReady
	p.mu.Unlock()
	p.SetBotReady()
	if cb != nil {
		cb()
	}
}

// sendTextFollowUp is queued onto the RTVI processor after an interruption so
// the append + LLM run are not drained by the InterruptionFrame wave.
type sendTextFollowUp struct {
	role    string
	content string
	run     bool
	frames.System
	frames.Meta
}

func (sendTextFollowUp) FrameKind() string { return "rtvi.SendTextFollowUp" }

func (p *Processor) handleSendText(msg Message, emit processor.Emit) {
	var data SendTextData
	if err := json.Unmarshal(msg.Data, &data); err != nil {
		p.sendErrorResponse(msg.ID, "Invalid message: "+err.Error(), emit)
		return
	}
	opts := SendTextOptions{RunImmediately: true, AudioResponse: true}
	if data.Options != nil {
		opts = *data.Options
	}
	if opts.RunImmediately {
		emit.Up(&frames.InterruptionTaskFrame{})
		if h := p.H(); h != nil {
			_ = h.QueueSelf(&sendTextFollowUp{role: "user", content: data.Content, run: true})
			return
		}
	}
	p.emitAppend("user", data.Content, opts.RunImmediately, emit)
}

func (p *Processor) emitAppend(role, content string, run bool, emit processor.Emit) {
	if role == "" {
		role = "user"
	}
	emit.Down(&frames.LLMMessagesAppendFrame{
		Messages: []frames.AppendMessage{{Role: role, Content: content}},
		RunLLM:   run,
	})
}

func (p *Processor) handleAppendToContext(msg Message, emit processor.Emit) {
	var data AppendToContextData
	if err := json.Unmarshal(msg.Data, &data); err != nil {
		p.sendErrorResponse(msg.ID, "Invalid message: "+err.Error(), emit)
		return
	}
	content := fmt.Sprint(data.Content)
	role := data.Role
	if role == "" {
		role = "user"
	}
	if data.RunImmediately {
		emit.Up(&frames.InterruptionTaskFrame{})
		if h := p.H(); h != nil {
			_ = h.QueueSelf(&sendTextFollowUp{role: role, content: content, run: true})
			return
		}
	}
	p.emitAppend(role, content, data.RunImmediately, emit)
}

func (p *Processor) handleFunctionResult(msg Message, emit processor.Emit) {
	var data LLMFunctionCallResultData
	if err := json.Unmarshal(msg.Data, &data); err != nil {
		p.sendErrorResponse(msg.ID, "Invalid message: "+err.Error(), emit)
		return
	}
	result := ""
	switch v := data.Result.(type) {
	case string:
		result = v
	default:
		b, _ := json.Marshal(v)
		result = string(b)
	}
	emit.Down(&frames.FunctionCallResultFrame{
		CallID: data.ToolCallID,
		Name:   data.FunctionName,
		Result: result,
	})
}

func (p *Processor) pushOut(payload string, urgent bool) {
	h := p.H()
	var f frames.Frame
	if urgent {
		f = &frames.OutputTransportMessageUrgentFrame{Data: payload}
	} else {
		f = &frames.OutputTransportMessageFrame{Data: payload}
	}
	if h != nil {
		_ = h.PushFrame(f, processor.Downstream)
		return
	}
}

func (p *Processor) sendErrorResponse(id, err string, emit processor.Emit) {
	b, e := EncodeMessage("error-response", id, ErrorResponseData{Error: err})
	if e != nil {
		return
	}
	emit.Down(&frames.OutputTransportMessageUrgentFrame{Data: string(b)})
}

func (p *Processor) sendError(id, err string, emit processor.Emit) {
	b, e := EncodeMessage("error", id, ErrorData{Error: err, Fatal: false})
	if e != nil {
		return
	}
	emit.Down(&frames.OutputTransportMessageUrgentFrame{Data: string(b)})
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}

var _ processor.Processor = (*Processor)(nil)
