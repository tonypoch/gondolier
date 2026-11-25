package trace

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestParseAndPropagateTraceparent(t *testing.T) {
	valid := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	tc, ok := ParseTraceparent(valid)
	if !ok {
		t.Fatalf("expected valid traceparent")
	}
	if tc.TraceID != "4bf92f3577b34da6a3ce929d0e0e4736" || tc.SpanID != "00f067aa0ba902b7" || tc.Flags != "01" {
		t.Fatalf("unexpected parsed context: %+v", tc)
	}

	for _, bad := range []string{
		"",
		"00-00000000000000000000000000000000-00f067aa0ba902b7-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
		"ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"00-short-span-01",
	} {
		if _, ok := ParseTraceparent(bad); ok {
			t.Fatalf("expected invalid traceparent for %q", bad)
		}
	}

	req := httptest.NewRequest(http.MethodGet, "/test", nil)
	req.Header.Set(HeaderTraceparent, valid)
	req.Header.Set(HeaderTracestate, "vendor=1")
	child := StartFromRequest(req)
	if child.TraceID != tc.TraceID {
		t.Fatalf("expected trace ID preserved, got %s", child.TraceID)
	}
	if child.ParentSpanID != tc.SpanID {
		t.Fatalf("expected parent span %s, got %s", tc.SpanID, child.ParentSpanID)
	}
	if child.SpanID == tc.SpanID {
		t.Fatalf("expected fresh child span ID")
	}
	if child.TraceState != "vendor=1" {
		t.Fatalf("expected tracestate preserved, got %q", child.TraceState)
	}

	outHdr := http.Header{}
	Inject(WithContext(context.Background(), child), outHdr)
	if got := outHdr.Get(HeaderTraceparent); got != child.String() {
		t.Fatalf("expected injected traceparent %s, got %s", child.String(), got)
	}
	if got := outHdr.Get(HeaderTracestate); got != "vendor=1" {
		t.Fatalf("expected injected tracestate, got %q", got)
	}
}

func TestJSONLoggerEnrichesWithTraceContext(t *testing.T) {
	var buf bytes.Buffer
	logger := NewLogger("json", "debug", &buf)

	root := NewRoot()
	child := NewChild(root)
	ctx := WithContext(context.Background(), child)

	logger.InfoContext(ctx, "pipeline started", "app", "payments")

	var rec map[string]any
	if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
		t.Fatalf("expected valid JSON log line, got %q: %v", buf.String(), err)
	}
	if rec["trace_id"] != child.TraceID {
		t.Fatalf("expected trace_id=%s, got %v", child.TraceID, rec["trace_id"])
	}
	if rec["span_id"] != child.SpanID {
		t.Fatalf("expected span_id=%s, got %v", child.SpanID, rec["span_id"])
	}
	if rec["parent_span_id"] != root.SpanID {
		t.Fatalf("expected parent_span_id=%s, got %v", root.SpanID, rec["parent_span_id"])
	}
	if rec["app"] != "payments" {
		t.Fatalf("expected app=payments, got %v", rec["app"])
	}
}
