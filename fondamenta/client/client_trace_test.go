package client_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"gondolier/fondamenta/client"
	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/trace"
)

func TestOTLPTracesPropagateAcrossHTTPServices(t *testing.T) {
	type otlpSpan struct {
		TraceID      string `json:"traceId"`
		SpanID       string `json:"spanId"`
		ParentSpanID string `json:"parentSpanId"`
		Name         string `json:"name"`
		Kind         int    `json:"kind"`
	}
	type otlpPayload struct {
		ResourceSpans []struct {
			ScopeSpans []struct {
				Spans []otlpSpan `json:"spans"`
			} `json:"scopeSpans"`
		} `json:"resourceSpans"`
	}

	var (
		mu    sync.Mutex
		spans []otlpSpan
	)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p otlpPayload
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		for _, rs := range p.ResourceSpans {
			for _, ss := range rs.ScopeSpans {
				spans = append(spans, ss.Spans...)
			}
		}
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	exp := trace.NewOTLPExporter(trace.OTLPConfig{
		Endpoint:      collector.URL + "/v1/traces",
		ServiceName:   "gondolier-test",
		SampleRatio:   1.0,
		BatchSize:     32,
		FlushInterval: 5 * time.Second,
	})
	trace.SetDefaultOTLP(exp)
	defer trace.SetDefaultOTLP(nil)

	// Downstream service (archivio)
	archivioMux := http.NewServeMux()
	archivioMux.HandleFunc("GET /v2/applications", func(w http.ResponseWriter, r *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, []string{"payments"})
	})
	archivioSrv := httptest.NewServer(httpx.Wrap("archivio", archivioMux))
	defer archivioSrv.Close()

	// Upstream gateway (dogana) calling archivio via client.Client
	archivioCli := client.New(archivioSrv.URL)
	doganaMux := http.NewServeMux()
	doganaMux.HandleFunc("GET /applications", func(w http.ResponseWriter, r *http.Request) {
		var apps []string
		if err := archivioCli.DoJSON(r.Context(), http.MethodGet, "/v2/applications", nil, &apps); err != nil {
			httpx.WriteError(w, http.StatusBadGateway, err.Error())
			return
		}
		httpx.WriteJSON(w, http.StatusOK, apps)
	})
	doganaSrv := httptest.NewServer(httpx.Wrap("dogana", doganaMux))
	defer doganaSrv.Close()

	resp, err := http.Get(doganaSrv.URL + "/applications")
	if err != nil {
		t.Fatalf("GET /applications failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	exp.Flush(context.Background())

	mu.Lock()
	defer mu.Unlock()
	if len(spans) != 3 {
		t.Fatalf("expected 3 linked OTLP spans (dogana SERVER -> client CLIENT -> archivio SERVER), got %d: %+v", len(spans), spans)
	}
	traceID := spans[0].TraceID
	byID := make(map[string]otlpSpan, len(spans))
	for _, s := range spans {
		if s.TraceID != traceID {
			t.Fatalf("expected all spans to share traceId %s, got %s", traceID, s.TraceID)
		}
		byID[s.SpanID] = s
	}
	// Verify every non-root span points to a recorded parent span in the same trace.
	roots := 0
	for _, s := range spans {
		if s.ParentSpanID == "" {
			roots++
		} else if _, ok := byID[s.ParentSpanID]; !ok {
			t.Fatalf("span %s (%s) references missing parent %s", s.SpanID, s.Name, s.ParentSpanID)
		}
	}
	if roots != 1 {
		t.Fatalf("expected exactly 1 root span, got %d", roots)
	}
}
