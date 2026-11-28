package frames

// KindMetrics is the FrameKind for MetricsFrame.
const KindMetrics = "Metrics"

// MetricsData is one metrics report carried by MetricsFrame.
// Portions derived from Pipecat (https://github.com/pipecat-ai/pipecat),
// src/pipecat/metrics/metrics.py
// Copyright (c) 2024–2026, Daily. BSD 2-Clause (see THIRD_PARTY_NOTICES.md).
// Modifications Copyright (c) 2026 Rohit Kumar Das, AGPL-3.0.
type MetricsData interface {
	metricsData()
	ProcessorName() string
}

// MetricsFrame carries one or more metrics reports through the pipeline.
type MetricsFrame struct {
	Data []MetricsData
	Meta
}

func (f *MetricsFrame) FrameKind() string { return KindMetrics }

// TTFBMetrics is time-to-first-byte in seconds.
type TTFBMetrics struct {
	Processor string
	Model     string
	Value     float64
}

func (TTFBMetrics) metricsData()            {}
func (m TTFBMetrics) ProcessorName() string { return m.Processor }

// ProcessingMetrics is how long a service took, in seconds.
type ProcessingMetrics struct {
	Processor string
	Model     string
	Value     float64
}

func (ProcessingMetrics) metricsData()            {}
func (m ProcessingMetrics) ProcessorName() string { return m.Processor }

// LLMTokenUsage is token counts for one LLM call.
type LLMTokenUsage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

// LLMUsageMetrics wraps LLMTokenUsage for a processor.
type LLMUsageMetrics struct {
	Processor string
	Model     string
	Value     LLMTokenUsage
}

func (LLMUsageMetrics) metricsData()            {}
func (m LLMUsageMetrics) ProcessorName() string { return m.Processor }

// TTSUsageMetrics is characters spoken by TTS.
type TTSUsageMetrics struct {
	Processor string
	Model     string
	Value     int
}

func (TTSUsageMetrics) metricsData()            {}
func (m TTSUsageMetrics) ProcessorName() string { return m.Processor }

// STTUsageMetrics is seconds of audio submitted to STT.
type STTUsageMetrics struct {
	Processor string
	Model     string
	Value     float64
}

func (STTUsageMetrics) metricsData()            {}
func (m STTUsageMetrics) ProcessorName() string { return m.Processor }

// SmartTurnMetrics is end-of-turn prediction timing.
type SmartTurnMetrics struct {
	Processor             string
	Model                 string
	IsComplete            bool
	Probability           float64
	E2EProcessingTimeMS   float64
	InferenceTimeMS       float64
	ServerTotalTimeMS     float64
}

func (SmartTurnMetrics) metricsData()            {}
func (m SmartTurnMetrics) ProcessorName() string { return m.Processor }
