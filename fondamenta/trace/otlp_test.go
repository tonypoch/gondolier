package trace

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestOTLPExporterBatchesAndSendsValidJSON(t *testing.T) {
	var (
		mu       sync.Mutex
		received []otlpExportRequest
		authHdr  string
	)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/traces" || r.Method != http.MethodPost {
			http.Error(w, "bad route", http.StatusNotFound)
			return
		}
		var req otlpExportRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		authHdr = r.Header.Get("X-OTLP-Key")
		received = append(received, req)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	exp := NewOTLPExporter(OTLPConfig{
		Endpoint:      collector.URL + "/v1/traces",
		Headers:       map[string]string{"X-OTLP-Key": "secret-token"},
		ServiceName:   "dogana",
		SampleRatio:   1.0,
		BatchSize:     10,
		FlushInterval: 5 * time.Second,
	})
	SetDefaultOTLP(exp)
	defer SetDefaultOTLP(nil)

	root := NewRoot()
	child := NewChild(root)
	now := time.Now()

	RecordSpan(Span{
		ServiceName: "dogana",
		TraceID:     root.TraceID,
		SpanID:      root.SpanID,
		Name:        "GET /pipelines",
		Kind:        SpanKindServer,
		StartTime:   now,
		EndTime:     now.Add(12 * time.Millisecond),
		Attributes: []Attr{
			{Key: "http.request.method", Value: "GET"},
			{Key: "http.response.status_code", Value: 200},
		},
		StatusCode: StatusOK,
	})
	RecordSpan(Span{
		ServiceName:  "doge",
		TraceID:      child.TraceID,
		SpanID:       child.SpanID,
		ParentSpanID: child.ParentSpanID,
		Name:         "SELECT gondolier_kv",
		Kind:         SpanKindClient,
		StartTime:    now.Add(2 * time.Millisecond),
		EndTime:      now.Add(7 * time.Millisecond),
		Attributes: []Attr{
			{Key: "db.system", Value: "postgresql"},
		},
		StatusCode: StatusOK,
	})

	exp.Flush(context.Background())

	mu.Lock()
	defer mu.Unlock()
	if authHdr != "secret-token" {
		t.Fatalf("expected custom OTLP header, got %q", authHdr)
	}
	if len(received) != 1 {
		t.Fatalf("expected 1 OTLP batch, got %d", len(received))
	}
	if len(received[0].ResourceSpans) != 2 {
		t.Fatalf("expected 2 resourceSpans (dogana + doge), got %d", len(received[0].ResourceSpans))
	}
	if exp.ExportedCount() != 2 || exp.DroppedCount() != 0 {
		t.Fatalf("expected exported=2 dropped=0, got exported=%d dropped=%d", exp.ExportedCount(), exp.DroppedCount())
	}

	// Verify trace linkage across services.
	var foundParent bool
	for _, rs := range received[0].ResourceSpans {
		for _, ss := range rs.ScopeSpans {
			for _, sp := range ss.Spans {
				if sp.TraceID != root.TraceID {
					t.Fatalf("mismatched traceId %q != %q", sp.TraceID, root.TraceID)
				}
				if sp.SpanID == child.SpanID && sp.ParentSpanID == root.SpanID {
					foundParent = true
				}
			}
		}
	}
	if !foundParent {
		t.Fatalf("expected child span to reference parentSpanId=%s", root.SpanID)
	}
}

func TestOTLPConfigFromEnv(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://tempo:4318")
	t.Setenv("OTEL_EXPORTER_OTLP_HEADERS", "Authorization=Bearer abc, X-Tenant=venice")
	t.Setenv("OTEL_TRACES_SAMPLER_ARG", "0.5")

	cfg, ok := OTLPConfigFromEnv("vaporetto")
	if !ok {
		t.Fatalf("expected OTLPConfigFromEnv to be enabled")
	}
	if cfg.Endpoint != "http://tempo:4318/v1/traces" {
		t.Fatalf("unexpected endpoint: %q", cfg.Endpoint)
	}
	if cfg.ServiceName != "vaporetto" || cfg.SampleRatio != 0.5 {
		t.Fatalf("unexpected config: %+v", cfg)
	}
	if cfg.Headers["Authorization"] != "Bearer abc" || cfg.Headers["X-Tenant"] != "venice" {
		t.Fatalf("unexpected headers: %+v", cfg.Headers)
	}
}
