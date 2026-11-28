package observe

import (
	"context"
	"os"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.39.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/rohitdas13595/llmpipe/frames"
	"github.com/rohitdas13595/llmpipe/processor"
)

// OTelConfig controls optional OpenTelemetry export. Export is off by default.
type OTelConfig struct {
	// ServiceName defaults to "llmpipe".
	ServiceName string
	// EnableOTLP turns on the OTLP/HTTP exporter when true, or when
	// OTEL_EXPORTER_OTLP_ENDPOINT is set in the environment.
	EnableOTLP bool
	// Endpoint overrides OTEL_EXPORTER_OTLP_ENDPOINT (host:port or URL).
	Endpoint string
}

// InitTracer configures the global TracerProvider. When OTLP is disabled it
// installs a no-op-capable in-memory provider so spans still nest locally.
// Call ShutdownTracer on process exit when EnableOTLP is set.
func InitTracer(ctx context.Context, cfg OTelConfig) (func(context.Context) error, error) {
	if cfg.ServiceName == "" {
		cfg.ServiceName = "llmpipe"
	}
	endpoint := cfg.Endpoint
	if endpoint == "" {
		endpoint = os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	}
	enable := cfg.EnableOTLP || endpoint != ""

	res := resource.NewWithAttributes(
		semconv.SchemaURL,
		semconv.ServiceName(cfg.ServiceName),
	)

	var tp *sdktrace.TracerProvider
	if enable {
		opts := []otlptracehttp.Option{}
		if endpoint != "" {
			if len(endpoint) >= 4 && (endpoint[:4] == "http") {
				opts = append(opts, otlptracehttp.WithEndpointURL(endpoint))
			} else {
				opts = append(opts, otlptracehttp.WithEndpoint(endpoint))
			}
		}
		exp, err := otlptracehttp.New(ctx, opts...)
		if err != nil {
			return nil, err
		}
		tp = sdktrace.NewTracerProvider(
			sdktrace.WithBatcher(exp),
			sdktrace.WithResource(res),
		)
	} else {
		tp = sdktrace.NewTracerProvider(sdktrace.WithResource(res))
	}
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}

// TracingObserver opens conversation → turn → stt/llm/tts/tool spans with
// gen_ai.* attributes. Spans are no-ops until InitTracer installs a provider.
type TracingObserver struct {
	Tracer trace.Tracer

	mu           sync.Mutex
	convSpan     trace.Span
	turnSpan     trace.Span
	sttSpan      trace.Span
	llmSpan      trace.Span
	ttsSpan      trace.Span
	toolSpan     trace.Span
	turn         int
	conversation string
	once         *onceSet
}

// NewTracingObserver builds an observer. name is the tracer name.
func NewTracingObserver(name string) *TracingObserver {
	if name == "" {
		name = "llmpipe"
	}
	return &TracingObserver{
		Tracer:       otel.Tracer(name),
		conversation: "conversation",
		once:         newOnceSet(8192),
	}
}

// OnFrame implements FrameObserver.
func (o *TracingObserver) OnFrame(p FramePushed) {
	if p.Direction != processor.Downstream {
		return
	}
	if o.once != nil && !o.once.FirstFrame(p.Frame) {
		return
	}
	ctx := context.Background()
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.Tracer == nil {
		o.Tracer = otel.Tracer("llmpipe")
	}
	switch fr := p.Frame.(type) {
	case *frames.StartFrame:
		if o.convSpan == nil {
			_, sp := o.Tracer.Start(ctx, "conversation",
				trace.WithAttributes(attribute.String("gen_ai.operation.name", "conversation")))
			o.convSpan = sp
		}
	case *frames.EndFrame, *frames.CancelFrame:
		o.endAll()
	case *frames.TurnStartedFrame, *frames.UserStartedSpeakingFrame:
		if _, ok := fr.(*frames.UserStartedSpeakingFrame); ok && o.turnSpan != nil {
			return
		}
		o.endTurnLocked()
		o.turn++
		parent := ctx
		if o.convSpan != nil {
			parent = trace.ContextWithSpan(ctx, o.convSpan)
		}
		_, sp := o.Tracer.Start(parent, "turn",
			trace.WithAttributes(
				attribute.Int("llmpipe.turn", o.turn),
				attribute.String("gen_ai.operation.name", "turn"),
			))
		o.turnSpan = sp
	case *frames.TurnEndedFrame, *frames.BotStoppedSpeakingFrame:
		o.endTurnLocked()
	case *frames.TranscriptionFrame, *frames.InterimTranscriptionFrame:
		if o.sttSpan == nil {
			o.sttSpan = o.startChild("stt", attribute.String("gen_ai.operation.name", "stt"))
		}
		if _, ok := fr.(*frames.TranscriptionFrame); ok {
			if o.sttSpan != nil {
				o.sttSpan.End()
				o.sttSpan = nil
			}
		}
	case *frames.LLMRunFrame:
		if o.llmSpan != nil {
			o.llmSpan.End()
		}
		o.llmSpan = o.startChild("llm",
			attribute.String("gen_ai.operation.name", "chat"),
			attribute.String("gen_ai.system", "llmpipe"),
		)
	case *frames.LLMFullResponseEndFrame:
		if o.llmSpan != nil {
			o.llmSpan.End()
			o.llmSpan = nil
		}
	case *frames.LLMTextFrame:
		if o.llmSpan != nil {
			o.llmSpan.SetAttributes(attribute.String("gen_ai.output.type", "text"))
		}
	case *frames.TTSStartedFrame:
		o.ttsSpan = o.startChild("tts", attribute.String("gen_ai.operation.name", "tts"))
	case *frames.TTSStoppedFrame:
		if o.ttsSpan != nil {
			o.ttsSpan.End()
			o.ttsSpan = nil
		}
	case *frames.FunctionCallsStartedFrame:
		o.toolSpan = o.startChild("tool",
			attribute.String("gen_ai.operation.name", "tool"),
			attribute.Int("llmpipe.tool_calls", fr.Calls()),
		)
	case *frames.FunctionCallResultFrame:
		if o.toolSpan != nil {
			o.toolSpan.SetAttributes(
				attribute.String("gen_ai.tool.name", fr.Name),
				attribute.String("gen_ai.tool.call.id", fr.CallID),
			)
			o.toolSpan.End()
			o.toolSpan = nil
		}
	case *frames.MetricsFrame:
		for _, d := range fr.Data {
			if u, ok := d.(frames.LLMUsageMetrics); ok {
				if o.llmSpan != nil {
					o.llmSpan.SetAttributes(
						attribute.Int("gen_ai.usage.input_tokens", u.Value.PromptTokens),
						attribute.Int("gen_ai.usage.output_tokens", u.Value.CompletionTokens),
					)
				}
			}
		}
	}
}

func (o *TracingObserver) startChild(name string, attrs ...attribute.KeyValue) trace.Span {
	ctx := context.Background()
	if o.turnSpan != nil {
		ctx = trace.ContextWithSpan(ctx, o.turnSpan)
	} else if o.convSpan != nil {
		ctx = trace.ContextWithSpan(ctx, o.convSpan)
	}
	_, sp := o.Tracer.Start(ctx, name, trace.WithAttributes(attrs...))
	return sp
}

func (o *TracingObserver) endTurnLocked() {
	if o.sttSpan != nil {
		o.sttSpan.End()
		o.sttSpan = nil
	}
	if o.llmSpan != nil {
		o.llmSpan.End()
		o.llmSpan = nil
	}
	if o.ttsSpan != nil {
		o.ttsSpan.End()
		o.ttsSpan = nil
	}
	if o.toolSpan != nil {
		o.toolSpan.End()
		o.toolSpan = nil
	}
	if o.turnSpan != nil {
		o.turnSpan.End()
		o.turnSpan = nil
	}
}

func (o *TracingObserver) endAll() {
	o.endTurnLocked()
	if o.convSpan != nil {
		o.convSpan.End()
		o.convSpan = nil
	}
}
