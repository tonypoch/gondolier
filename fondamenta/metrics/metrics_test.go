package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRegistryPrometheusExposition(t *testing.T) {
	reg := NewRegistry()
	reg.IncCounter("gondolier_test_requests_total", "Test requests.", map[string]string{"service": "doge", "status": "200"}, 2)
	reg.IncCounter("gondolier_test_requests_total", "Test requests.", map[string]string{"service": "doge", "status": "200"}, 3)
	reg.SetGauge("gondolier_test_up", "Test service up.", map[string]string{"service": "doge"}, 1)
	reg.ObserveDurationMs("gondolier_test_latency_ms", "Test latency", map[string]string{"service": "doge"}, 12.5)

	w := httptest.NewRecorder()
	reg.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("status=%d", w.Code)
	}
	body := w.Body.String()
	for _, want := range []string{
		"# TYPE gondolier_test_requests_total counter",
		`gondolier_test_requests_total{service="doge",status="200"} 5`,
		"# TYPE gondolier_test_up gauge",
		`gondolier_test_up{service="doge"} 1`,
		`gondolier_test_latency_ms_sum{service="doge"}`,
		`gondolier_test_latency_ms_count{service="doge"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("expected /metrics to contain %q, got:\n%s", want, body)
		}
	}
}
