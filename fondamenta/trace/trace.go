package trace

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
)

const (
	// HeaderTraceparent is the W3C Trace Context propagation header.
	HeaderTraceparent = "Traceparent"
	// HeaderTracestate is the W3C Trace Context vendor state header.
	HeaderTracestate = "Tracestate"
)

// Context holds W3C Trace Context fields for an active request span.
type Context struct {
	TraceID      string
	SpanID       string
	ParentSpanID string
	Flags        string
	TraceState   string
}

// String formats the trace context as a W3C traceparent header value.
func (c Context) String() string {
	flags := c.Flags
	if len(flags) != 2 {
		flags = "01"
	}
	return fmt.Sprintf("00-%s-%s-%s", c.TraceID, c.SpanID, flags)
}

// Valid reports whether c carries a valid non-zero trace ID and span ID.
func (c Context) Valid() bool {
	return isValidHexID(c.TraceID, 32) && isValidHexID(c.SpanID, 16)
}

type ctxKey struct{}

// WithContext returns a copy of ctx carrying tc.
func WithContext(ctx context.Context, tc Context) context.Context {
	return context.WithValue(ctx, ctxKey{}, tc)
}

// FromContext extracts the active trace Context from ctx, if present.
func FromContext(ctx context.Context) (Context, bool) {
	if ctx == nil {
		return Context{}, false
	}
	tc, ok := ctx.Value(ctxKey{}).(Context)
	if !ok || !tc.Valid() {
		return Context{}, false
	}
	return tc, true
}

// NewRoot starts a fresh root trace context with random trace and span IDs.
func NewRoot() Context {
	return Context{
		TraceID: randomHex(16),
		SpanID:  randomHex(8),
		Flags:   "01",
	}
}

// NewChild derives a child span from parent, preserving TraceID, Flags, and TraceState.
func NewChild(parent Context) Context {
	if !parent.Valid() {
		return NewRoot()
	}
	flags := parent.Flags
	if len(flags) != 2 {
		flags = "01"
	}
	return Context{
		TraceID:      parent.TraceID,
		SpanID:       randomHex(8),
		ParentSpanID: parent.SpanID,
		Flags:        flags,
		TraceState:   parent.TraceState,
	}
}

// ParseTraceparent parses a W3C traceparent header (version 00).
func ParseTraceparent(raw string) (Context, bool) {
	s := strings.TrimSpace(raw)
	parts := strings.Split(s, "-")
	if len(parts) < 4 {
		return Context{}, false
	}
	ver := strings.ToLower(parts[0])
	if len(ver) != 2 || !isLowerHex(ver) || ver == "ff" {
		return Context{}, false
	}
	if ver == "00" && len(parts) != 4 {
		return Context{}, false
	}
	traceID := strings.ToLower(parts[1])
	spanID := strings.ToLower(parts[2])
	flags := strings.ToLower(parts[3])
	if !isValidHexID(traceID, 32) || !isValidHexID(spanID, 16) || len(flags) != 2 || !isLowerHex(flags) {
		return Context{}, false
	}
	return Context{
		TraceID: traceID,
		SpanID:  spanID,
		Flags:   flags,
	}, true
}

// StartFromRequest extracts an incoming W3C traceparent (creating a child span) or starts a new root trace.
func StartFromRequest(r *http.Request) Context {
	if r != nil {
		if parent, ok := ParseTraceparent(r.Header.Get(HeaderTraceparent)); ok {
			parent.TraceState = strings.TrimSpace(r.Header.Get(HeaderTracestate))
			return NewChild(parent)
		}
	}
	return NewRoot()
}

// Inject writes W3C traceparent (and tracestate if present) from ctx into hdr.
func Inject(ctx context.Context, hdr http.Header) {
	if hdr == nil {
		return
	}
	tc, ok := FromContext(ctx)
	if !ok {
		return
	}
	hdr.Set(HeaderTraceparent, tc.String())
	if tc.TraceState != "" {
		hdr.Set(HeaderTracestate, tc.TraceState)
	}
}

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func isValidHexID(s string, expectedLen int) bool {
	if len(s) != expectedLen || !isLowerHex(s) {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] != '0' {
			return true
		}
	}
	return false
}

func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// TraceHandler wraps a slog.Handler to automatically attach trace_id and span_id from context.
type TraceHandler struct {
	inner slog.Handler
}

// NewTraceHandler returns a slog.Handler that enriches records with W3C trace fields from ctx.
func NewTraceHandler(inner slog.Handler) *TraceHandler {
	return &TraceHandler{inner: inner}
}

func (h *TraceHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h *TraceHandler) Handle(ctx context.Context, rec slog.Record) error {
	if tc, ok := FromContext(ctx); ok {
		rec = rec.Clone()
		rec.AddAttrs(
			slog.String("trace_id", tc.TraceID),
			slog.String("span_id", tc.SpanID),
		)
		if tc.ParentSpanID != "" {
			rec.AddAttrs(slog.String("parent_span_id", tc.ParentSpanID))
		}
	}
	return h.inner.Handle(ctx, rec)
}

func (h *TraceHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &TraceHandler{inner: h.inner.WithAttrs(attrs)}
}

func (h *TraceHandler) WithGroup(name string) slog.Handler {
	return &TraceHandler{inner: h.inner.WithGroup(name)}
}

// ParseLogLevel parses GONDOLIER_LOG_LEVEL (debug, info, warn, error). Defaults to LevelInfo.
func ParseLogLevel(raw string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// NewLogger creates a structured slog.Logger supporting "json" or "text" formats and W3C trace enrichment.
func NewLogger(format, level string, w io.Writer) *slog.Logger {
	if w == nil {
		w = os.Stderr
	}
	opts := &slog.HandlerOptions{Level: ParseLogLevel(level)}
	var base slog.Handler
	if strings.EqualFold(strings.TrimSpace(format), "json") {
		base = slog.NewJSONHandler(w, opts)
	} else {
		base = slog.NewTextHandler(w, opts)
	}
	return slog.New(NewTraceHandler(base))
}

// ConfigureLogging sets the process-wide default slog logger using GONDOLIER_LOG_FORMAT and GONDOLIER_LOG_LEVEL.
func ConfigureLogging() *slog.Logger {
	logger := NewLogger(os.Getenv("GONDOLIER_LOG_FORMAT"), os.Getenv("GONDOLIER_LOG_LEVEL"), os.Stderr)
	slog.SetDefault(logger)
	return logger
}
