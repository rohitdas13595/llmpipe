package observe

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/rohitdas13595/llmpipe/frames"
	"github.com/rohitdas13595/llmpipe/processor"
)

// PrometheusObserver records TTFB / processing / token / character metrics
// from MetricsFrame values. Mount Handler on /metrics behind a flag.
type PrometheusObserver struct {
	reg *prometheus.Registry

	ttfb       *prometheus.HistogramVec
	processing *prometheus.HistogramVec
	tokens     *prometheus.CounterVec
	chars      *prometheus.CounterVec
	smartTurn  *prometheus.HistogramVec

	dedupe *onceSet
}

// NewPrometheusObserver registers metrics on a private registry.
func NewPrometheusObserver() *PrometheusObserver {
	p := &PrometheusObserver{reg: prometheus.NewRegistry(), dedupe: newOnceSet(4096)}
	p.ttfb = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "llmpipe_ttfb_seconds",
		Help:    "Time to first byte by processor",
		Buckets: prometheus.DefBuckets,
	}, []string{"processor"})
	p.processing = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "llmpipe_processing_seconds",
		Help:    "Processing time by processor",
		Buckets: prometheus.DefBuckets,
	}, []string{"processor"})
	p.tokens = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "llmpipe_llm_tokens_total",
		Help: "LLM tokens by type",
	}, []string{"processor", "type"})
	p.chars = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "llmpipe_tts_characters_total",
		Help: "TTS characters synthesized",
	}, []string{"processor"})
	p.smartTurn = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "llmpipe_smart_turn_e2e_ms",
		Help:    "Smart Turn end-to-end processing time in milliseconds",
		Buckets: []float64{10, 25, 50, 100, 200, 500, 1000},
	}, []string{"processor"})
	p.reg.MustRegister(p.ttfb, p.processing, p.tokens, p.chars, p.smartTurn)
	return p
}

// Handler returns the Prometheus HTTP handler for /metrics.
func (p *PrometheusObserver) Handler() http.Handler {
	return promhttp.HandlerFor(p.reg, promhttp.HandlerOpts{})
}

// OnFrame implements FrameObserver.
func (p *PrometheusObserver) OnFrame(fp FramePushed) {
	if fp.Direction != processor.Downstream {
		return
	}
	if p.dedupe != nil && !p.dedupe.FirstFrame(fp.Frame) {
		return
	}
	mf, ok := fp.Frame.(*frames.MetricsFrame)
	if !ok {
		return
	}
	for _, d := range mf.Data {
		switch m := d.(type) {
		case frames.TTFBMetrics:
			p.ttfb.WithLabelValues(m.Processor).Observe(m.Value)
		case frames.ProcessingMetrics:
			p.processing.WithLabelValues(m.Processor).Observe(m.Value)
		case frames.LLMUsageMetrics:
			p.tokens.WithLabelValues(m.Processor, "prompt").Add(float64(m.Value.PromptTokens))
			p.tokens.WithLabelValues(m.Processor, "completion").Add(float64(m.Value.CompletionTokens))
			p.tokens.WithLabelValues(m.Processor, "total").Add(float64(m.Value.TotalTokens))
		case frames.TTSUsageMetrics:
			p.chars.WithLabelValues(m.Processor).Add(float64(m.Value))
		case frames.SmartTurnMetrics:
			p.smartTurn.WithLabelValues(m.Processor).Observe(m.E2EProcessingTimeMS)
		}
	}
}
