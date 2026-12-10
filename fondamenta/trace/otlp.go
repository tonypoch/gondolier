package trace

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// SpanKind follows the OpenTelemetry OTLP SpanKind enum.
type SpanKind int

const (
	SpanKindInternal SpanKind = 1
	SpanKindServer   SpanKind = 2
	SpanKindClient   SpanKind = 3
)

// StatusCode follows the OpenTelemetry OTLP StatusCode enum.
type StatusCode int

const (
	StatusUnset StatusCode = 0
	StatusOK    StatusCode = 1
	StatusError StatusCode = 2
)

// Attr represents a typed OpenTelemetry span attribute.
type Attr struct {
	Key   string
	Value any // string, int, int64, float64, bool
}

// Span captures a completed distributed trace span ready for OTLP export.
type Span struct {
	ServiceName   string
	TraceID       string
	SpanID        string
	ParentSpanID  string
	Name          string
	Kind          SpanKind
	StartTime     time.Time
	EndTime       time.Time
	Attributes    []Attr
	StatusCode    StatusCode
	StatusMessage string
}

// OTLPConfig configures the pure-Go OTLP/HTTP JSON trace exporter.
type OTLPConfig struct {
	Endpoint       string
	Headers        map[string]string
	ServiceName    string
	SampleRatio    float64 // 0.0..1.0; default 1.0 when <= 0 and unset
	BatchSize      int
	FlushInterval  time.Duration
	QueueCapacity  int
	RequestTimeout time.Duration
}

// OTLPExporter batches completed spans and exports them asynchronously to an OTLP/HTTP JSON collector.
type OTLPExporter struct {
	endpoint    string
	headers     map[string]string
	serviceName string
	sampleRatio float64
	batchSize   int
	flushEvery  time.Duration
	httpClient  *http.Client
	transport   *http.Transport

	ch        chan Span
	flushReq  chan chan struct{}
	stopCh    chan struct{}
	doneCh    chan struct{}
	closeOnce sync.Once
	dropped   atomic.Int64
	exported  atomic.Int64
}

var (
	globalOTLPMu sync.RWMutex
	globalOTLP   *OTLPExporter
)

// OTLPConfigFromEnv builds an OTLPConfig from standard OpenTelemetry environment variables.
// Returns enabled=false when neither OTEL_EXPORTER_OTLP_TRACES_ENDPOINT nor OTEL_EXPORTER_OTLP_ENDPOINT is set.
func OTLPConfigFromEnv(defaultService string) (OTLPConfig, bool) {
	ep := strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"))
	if ep == "" {
		base := strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))
		if base == "" {
			return OTLPConfig{}, false
		}
		ep = strings.TrimRight(base, "/") + "/v1/traces"
	}
	svc := strings.TrimSpace(os.Getenv("OTEL_SERVICE_NAME"))
	if svc == "" {
		svc = defaultService
	}
	if svc == "" {
		svc = "gondolier"
	}
	ratio := 1.0
	if raw := strings.TrimSpace(os.Getenv("OTEL_TRACES_SAMPLER_ARG")); raw != "" {
		if f, err := strconv.ParseFloat(raw, 64); err == nil && f >= 0 && f <= 1 {
			ratio = f
		}
	}
	headers := parseOTLPHeaders(os.Getenv("OTEL_EXPORTER_OTLP_HEADERS"))
	return OTLPConfig{
		Endpoint:    ep,
		Headers:     headers,
		ServiceName: svc,
		SampleRatio: ratio,
	}, true
}

func parseOTLPHeaders(raw string) map[string]string {
	out := make(map[string]string)
	for _, pair := range strings.Split(raw, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		k, v, ok := strings.Cut(pair, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if k != "" {
			out[k] = v
		}
	}
	return out
}

// NewOTLPExporter starts an asynchronous OTLP/HTTP JSON span exporter.
func NewOTLPExporter(cfg OTLPConfig) *OTLPExporter {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 64
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = 2 * time.Second
	}
	if cfg.QueueCapacity <= 0 {
		cfg.QueueCapacity = 2048
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 5 * time.Second
	}
	ratio := cfg.SampleRatio
	if ratio < 0 {
		ratio = 0
	} else if ratio > 1 {
		ratio = 1
	}
	if ratio == 0 && cfg.Endpoint != "" {
		// Distinguish explicit 0 vs unset by letting callers pass SampleRatio; keep as provided.
	}

	tr := &http.Transport{
		MaxIdleConns:          16,
		MaxIdleConnsPerHost:   8,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	e := &OTLPExporter{
		endpoint:    cfg.Endpoint,
		headers:     cfg.Headers,
		serviceName: cfg.ServiceName,
		sampleRatio: ratio,
		batchSize:   cfg.BatchSize,
		flushEvery:  cfg.FlushInterval,
		transport:   tr,
		httpClient: &http.Client{
			Timeout:   cfg.RequestTimeout,
			Transport: tr,
		},
		ch:       make(chan Span, cfg.QueueCapacity),
		flushReq: make(chan chan struct{}, 4),
		stopCh:   make(chan struct{}),
		doneCh:   make(chan struct{}),
	}
	go e.loop()
	return e
}

// InitOTLPFromEnv initializes the process-wide OTLP exporter if OTEL_EXPORTER_OTLP_* is configured.
// Returns true when tracing export is active.
func InitOTLPFromEnv(defaultService string) bool {
	cfg, ok := OTLPConfigFromEnv(defaultService)
	if !ok {
		return false
	}
	SetDefaultOTLP(NewOTLPExporter(cfg))
	return true
}

// SetDefaultOTLP replaces the process-wide OTLP exporter (shutting down any previous one).
func SetDefaultOTLP(exp *OTLPExporter) {
	globalOTLPMu.Lock()
	prev := globalOTLP
	globalOTLP = exp
	globalOTLPMu.Unlock()
	if prev != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		prev.Shutdown(ctx)
	}
}

// ShutdownOTLP flushes and stops the process-wide OTLP exporter if active.
func ShutdownOTLP(ctx context.Context) {
	globalOTLPMu.Lock()
	exp := globalOTLP
	globalOTLP = nil
	globalOTLPMu.Unlock()
	if exp != nil {
		exp.Shutdown(ctx)
	}
}

// OTLPEnabled reports whether an OTLP exporter is active.
func OTLPEnabled() bool {
	globalOTLPMu.RLock()
	ok := globalOTLP != nil
	globalOTLPMu.RUnlock()
	return ok
}

// RecordSpan submits a completed span to the active OTLP exporter (no-op when disabled).
func RecordSpan(sp Span) {
	globalOTLPMu.RLock()
	exp := globalOTLP
	globalOTLPMu.RUnlock()
	if exp == nil {
		return
	}
	exp.Enqueue(sp)
}

// Enqueue non-blockingly adds a span to the batch queue (dropping if full).
func (e *OTLPExporter) Enqueue(sp Span) {
	if e == nil || sp.TraceID == "" || sp.SpanID == "" {
		return
	}
	if !shouldSampleTrace(sp.TraceID, e.sampleRatio) {
		return
	}
	select {
	case <-e.stopCh:
		return
	default:
	}
	select {
	case e.ch <- sp:
	default:
		e.dropped.Add(1)
	}
}

// Flush forces an immediate export of all currently queued spans.
func (e *OTLPExporter) Flush(ctx context.Context) {
	if e == nil {
		return
	}
	ack := make(chan struct{})
	select {
	case e.flushReq <- ack:
	case <-e.doneCh:
		return
	case <-ctx.Done():
		return
	}
	select {
	case <-ack:
	case <-e.doneCh:
	case <-ctx.Done():
	}
}

// Shutdown drains queued spans, exports them, and stops the background worker.
func (e *OTLPExporter) Shutdown(ctx context.Context) {
	if e == nil {
		return
	}
	e.closeOnce.Do(func() {
		close(e.stopCh)
	})
	select {
	case <-e.doneCh:
	case <-ctx.Done():
	}
	if e.transport != nil {
		e.transport.CloseIdleConnections()
	}
}

// ExportedCount returns the number of spans successfully accepted by the OTLP collector.
func (e *OTLPExporter) ExportedCount() int64 {
	if e == nil {
		return 0
	}
	return e.exported.Load()
}

// DroppedCount returns the number of spans dropped due to queue saturation.
func (e *OTLPExporter) DroppedCount() int64 {
	if e == nil {
		return 0
	}
	return e.dropped.Load()
}

func (e *OTLPExporter) loop() {
	defer close(e.doneCh)
	ticker := time.NewTicker(e.flushEvery)
	defer ticker.Stop()

	batch := make([]Span, 0, e.batchSize)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		e.sendBatch(batch)
		batch = batch[:0]
	}

	for {
		select {
		case sp := <-e.ch:
			batch = append(batch, sp)
			if len(batch) >= e.batchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		case ack := <-e.flushReq:
			for {
				select {
				case sp := <-e.ch:
					batch = append(batch, sp)
				default:
					flush()
					close(ack)
					goto nextLoop
				}
			}
		case <-e.stopCh:
			for {
				select {
				case sp := <-e.ch:
					batch = append(batch, sp)
					if len(batch) >= e.batchSize {
						flush()
					}
				default:
					flush()
					return
				}
			}
		}
	nextLoop:
	}
}

func (e *OTLPExporter) sendBatch(spans []Span) {
	payload, err := encodeOTLPJSON(spans, e.serviceName)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), e.httpClient.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint, bytes.NewReader(payload))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range e.headers {
		req.Header.Set(k, v)
	}
	resp, err := e.httpClient.Do(req)
	if err != nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	_ = resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		e.exported.Add(int64(len(spans)))
	}
}

// shouldSampleTrace implements deterministic trace-ID-based head sampling so all spans in a trace share one decision.
func shouldSampleTrace(traceID string, ratio float64) bool {
	if ratio >= 1.0 {
		return true
	}
	if ratio <= 0.0 {
		return false
	}
	if len(traceID) < 16 {
		return true
	}
	b, err := hex.DecodeString(traceID[len(traceID)-16:])
	if err != nil || len(b) != 8 {
		return true
	}
	val := binary.BigEndian.Uint64(b)
	threshold := uint64(ratio * float64(^uint64(0)))
	return val <= threshold
}

// --- OTLP/HTTP JSON v1 wire format ---

type otlpExportRequest struct {
	ResourceSpans []otlpResourceSpan `json:"resourceSpans"`
}

type otlpResourceSpan struct {
	Resource   otlpResource    `json:"resource"`
	ScopeSpans []otlpScopeSpan `json:"scopeSpans"`
}

type otlpResource struct {
	Attributes []otlpKeyValue `json:"attributes"`
}

type otlpScopeSpan struct {
	Scope otlpScope  `json:"scope"`
	Spans []otlpSpan `json:"spans"`
}

type otlpScope struct {
	Name    string `json:"name"`
	Version string `json:"version,omitempty"`
}

type otlpSpan struct {
	TraceID           string         `json:"traceId"`
	SpanID            string         `json:"spanId"`
	ParentSpanID      string         `json:"parentSpanId,omitempty"`
	Name              string         `json:"name"`
	Kind              int            `json:"kind"`
	StartTimeUnixNano string         `json:"startTimeUnixNano"`
	EndTimeUnixNano   string         `json:"endTimeUnixNano"`
	Attributes        []otlpKeyValue `json:"attributes,omitempty"`
	Status            *otlpStatus    `json:"status,omitempty"`
}

type otlpStatus struct {
	Code    int    `json:"code"`
	Message string `json:"message,omitempty"`
}

type otlpKeyValue struct {
	Key   string       `json:"key"`
	Value otlpAnyValue `json:"value"`
}

type otlpAnyValue struct {
	StringValue *string  `json:"stringValue,omitempty"`
	IntValue    *string  `json:"intValue,omitempty"`
	DoubleValue *float64 `json:"doubleValue,omitempty"`
	BoolValue   *bool    `json:"boolValue,omitempty"`
}

func toOTLPKV(key string, val any) otlpKeyValue {
	kv := otlpKeyValue{Key: key}
	switch v := val.(type) {
	case string:
		kv.Value.StringValue = &v
	case int:
		s := strconv.Itoa(v)
		kv.Value.IntValue = &s
	case int64:
		s := strconv.FormatInt(v, 10)
		kv.Value.IntValue = &s
	case float64:
		kv.Value.DoubleValue = &v
	case bool:
		kv.Value.BoolValue = &v
	default:
		s := fmt.Sprintf("%v", v)
		kv.Value.StringValue = &s
	}
	return kv
}

func encodeOTLPJSON(spans []Span, defaultService string) ([]byte, error) {
	byService := make(map[string][]otlpSpan)
	var order []string
	for _, sp := range spans {
		svc := sp.ServiceName
		if svc == "" {
			svc = defaultService
		}
		if svc == "" {
			svc = "gondolier"
		}
		if _, seen := byService[svc]; !seen {
			order = append(order, svc)
		}
		attrs := make([]otlpKeyValue, 0, len(sp.Attributes))
		for _, a := range sp.Attributes {
			if a.Key == "" {
				continue
			}
			attrs = append(attrs, toOTLPKV(a.Key, a.Value))
		}
		kind := int(sp.Kind)
		if kind == 0 {
			kind = int(SpanKindInternal)
		}
		osp := otlpSpan{
			TraceID:           sp.TraceID,
			SpanID:            sp.SpanID,
			ParentSpanID:      sp.ParentSpanID,
			Name:              sp.Name,
			Kind:              kind,
			StartTimeUnixNano: strconv.FormatInt(sp.StartTime.UnixNano(), 10),
			EndTimeUnixNano:   strconv.FormatInt(sp.EndTime.UnixNano(), 10),
			Attributes:        attrs,
		}
		if sp.StatusCode != StatusUnset || sp.StatusMessage != "" {
			osp.Status = &otlpStatus{
				Code:    int(sp.StatusCode),
				Message: sp.StatusMessage,
			}
		}
		byService[svc] = append(byService[svc], osp)
	}

	req := otlpExportRequest{
		ResourceSpans: make([]otlpResourceSpan, 0, len(order)),
	}
	for _, svc := range order {
		req.ResourceSpans = append(req.ResourceSpans, otlpResourceSpan{
			Resource: otlpResource{
				Attributes: []otlpKeyValue{
					toOTLPKV("service.name", svc),
					toOTLPKV("telemetry.sdk.name", "gondolier-otel"),
					toOTLPKV("telemetry.sdk.language", "go"),
					toOTLPKV("telemetry.sdk.version", "1.2.0"),
				},
			},
			ScopeSpans: []otlpScopeSpan{
				{
					Scope: otlpScope{
						Name:    "gondolier/fondamenta/trace",
						Version: "1.2.0",
					},
					Spans: byService[svc],
				},
			},
		})
	}
	return json.Marshal(req)
}
