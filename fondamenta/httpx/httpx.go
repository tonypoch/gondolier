package httpx

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strconv"
	"time"

	"gondolier/fondamenta/metrics"
	"gondolier/fondamenta/trace"
)

const (
	HeaderUser      = "X-GONDOLIER-USER"
	HeaderGondolier = "X-GONDOLIER-USER"
	HeaderRequestID = "X-Request-Id"
)

// ErrorResponse is the standard Gondolier HTTP error payload.
type ErrorResponse struct {
	Timestamp int64  `json:"timestamp"`
	Status    int    `json:"status"`
	Error     string `json:"error"`
	Message   string `json:"message"`
}

// HealthResponse is the standard service health response.
type HealthResponse struct {
	Service string `json:"service"`
	Status  string `json:"status"`
	Version string `json:"version"`
	Uptime  string `json:"uptime,omitempty"`
}

// WriteJSON serializes v as JSON with the given HTTP status code.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if v == nil {
		return
	}
	_ = json.NewEncoder(w).Encode(v)
}

// WriteError writes a structured JSON error response.
func WriteError(w http.ResponseWriter, status int, msg string) {
	WriteJSON(w, status, ErrorResponse{
		Timestamp: time.Now().UnixMilli(),
		Status:    status,
		Error:     http.StatusText(status),
		Message:   msg,
	})
}

// DecodeJSON decodes the request body into dst.
func DecodeJSON(r *http.Request, dst any) error {
	defer r.Body.Close()
	body, err := io.ReadAll(io.LimitReader(r.Body, MaxBodyBytes()+1))
	if err != nil {
		return err
	}
	if int64(len(body)) > MaxBodyBytes() {
		return &http.MaxBytesError{Limit: MaxBodyBytes()}
	}
	if len(body) == 0 {
		return nil
	}
	return json.Unmarshal(body, dst)
}

// UserFromRequest extracts the Gondolier acting user header.
func UserFromRequest(r *http.Request) string {
	if u := r.Header.Get(HeaderUser); u != "" {
		return u
	}
	if u := r.Header.Get(HeaderGondolier); u != "" {
		return u
	}
	return "anonymous"
}

// NewID generates a random 16-byte hex ID (ULID/UUID-like short identifier).
func NewID() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// Wrap applies standard security headers, CORS, body limits, request ID, recovery, Prometheus /metrics, and structured logging middleware.
func Wrap(serviceName string, h http.Handler) http.Handler {
	boot := time.Now()
	reg := metrics.Default()
	reg.SetGauge("gondolier_service_up", "Whether the Gondolier microservice is up (1 = UP).", map[string]string{"service": serviceName}, 1)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		applySecurityHeaders(w, r, serviceName)
		if applyCORS(w, r) {
			return
		}

		// Built-in Prometheus scrape endpoint for every microservice.
		if r.Method == http.MethodGet && r.URL.Path == "/metrics" {
			reg.SetGauge("gondolier_service_uptime_seconds", "Uptime of the Gondolier microservice in seconds.", map[string]string{"service": serviceName}, time.Since(boot).Seconds())
			reg.ServeHTTP(w, r)
			return
		}

		if err := VerifyInternalRequest(serviceName, r); err != nil {
			WriteError(w, http.StatusUnauthorized, err.Error())
			return
		}

		if r.Body != nil {
			r.Body = http.MaxBytesReader(w, r.Body, MaxBodyBytes())
		}

		start := time.Now()
		reqID := r.Header.Get(HeaderRequestID)
		if reqID == "" {
			reqID = NewID()[:12]
		}
		w.Header().Set(HeaderRequestID, reqID)

		tc := trace.StartFromRequest(r)
		r = r.WithContext(trace.WithContext(r.Context(), tc))
		w.Header().Set(trace.HeaderTraceparent, tc.String())

		rw := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		defer func() {
			if rec := recover(); rec != nil {
				slog.ErrorContext(r.Context(), "panic recovered",
					"service", serviceName,
					"request_id", reqID,
					"method", r.Method,
					"path", r.URL.Path,
					"panic", rec,
					"stack", string(debug.Stack()),
				)
				WriteError(rw, http.StatusInternalServerError, "internal server error")
			}
		}()

		h.ServeHTTP(rw, r)

		durMs := float64(time.Since(start).Microseconds()) / 1000.0
		reg.IncCounter(
			"gondolier_http_requests_total",
			"Total HTTP requests handled by Gondolier services.",
			map[string]string{
				"service": serviceName,
				"method":  r.Method,
				"status":  strconv.Itoa(rw.status),
			},
			1,
		)
		reg.ObserveDurationMs(
			"gondolier_http_request_duration_ms",
			"HTTP request latency in milliseconds",
			map[string]string{
				"service": serviceName,
				"method":  r.Method,
			},
			durMs,
		)

		if r.URL.Path != "/health" && r.URL.Path != "/metrics" || rw.status >= 400 {
			if trace.OTLPEnabled() {
				stCode := trace.StatusOK
				stMsg := ""
				if rw.status >= 500 {
					stCode = trace.StatusError
					stMsg = http.StatusText(rw.status)
				}
				trace.RecordSpan(trace.Span{
					ServiceName:  "gondolier-" + serviceName,
					TraceID:      tc.TraceID,
					SpanID:       tc.SpanID,
					ParentSpanID: tc.ParentSpanID,
					Name:         r.Method + " " + r.URL.Path,
					Kind:         trace.SpanKindServer,
					StartTime:    start,
					EndTime:      time.Now(),
					Attributes: []trace.Attr{
						{Key: "http.request.method", Value: r.Method},
						{Key: "url.path", Value: r.URL.Path},
						{Key: "http.response.status_code", Value: rw.status},
						{Key: "gondolier.service", Value: serviceName},
						{Key: "gondolier.request_id", Value: reqID},
					},
					StatusCode:    stCode,
					StatusMessage: stMsg,
				})
			}
		}

		if r.URL.Path != "/health" {
			slog.DebugContext(r.Context(), "http request",
				"service", serviceName,
				"request_id", reqID,
				"method", r.Method,
				"path", r.URL.Path,
				"status", rw.status,
				"duration_ms", durMs,
			)
		}
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

func (sr *statusRecorder) Flush() {
	if f, ok := sr.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}
