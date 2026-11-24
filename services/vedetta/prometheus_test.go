package vedetta

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"gondolier/fondamenta/model"
)

func TestPrometheusCanaryAndMetricsEndpoint(t *testing.T) {
	// Mock Prometheus /api/v1/query_range server
	promSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		var vals [][]any
		if strings.Contains(q, `service="canary-bad"`) {
			vals = [][]any{{1700000000, "18.5"}, {1700000005, "19.2"}, {1700000010, "20.1"}, {1700000015, "18.9"}, {1700000020, "19.7"}}
		} else {
			vals = [][]any{{1700000000, "1.1"}, {1700000005, "1.2"}, {1700000010, "1.0"}, {1700000015, "1.1"}, {1700000020, "1.2"}}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "success",
			"data": map[string]any{
				"resultType": "matrix",
				"result":     []any{map[string]any{"values": vals}},
			},
		})
	}))
	defer promSrv.Close()

	srv, err := New("", "", promSrv.URL)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. Run Canary querying mock Prometheus server
	reqPayload := model.CanaryExecutionRequest{
		MetricsAccount: "prometheus-local",
		Thresholds:     model.CanaryThresholds{Pass: 75, Marginal: 50},
		CanaryConfig: &model.CanaryConfig{
			Name: "prom-canary",
			Metrics: []model.CanaryMetricConfig{
				{
					Name:   "req_latency_ms",
					Groups: []string{"latency"},
					Query: map[string]any{
						"type":       "prometheus",
						"metricName": "gondolier_http_request_duration_ms_sum",
						"scopeLabel": "service",
					},
					AnalysisConfig: map[string]any{"canary": map[string]any{"direction": "increase", "critical": true}},
				},
			},
			Classifier: model.CanaryClassifierConfig{GroupWeights: map[string]float64{"latency": 100}},
		},
		Scopes: map[string]model.CanaryScopePair{
			"default": {
				ControlScope:    model.CanaryScope{Scope: "baseline-ok", Step: 5},
				ExperimentScope: model.CanaryScope{Scope: "canary-bad", Step: 5},
			},
		},
	}
	b, _ := json.Marshal(reqPayload)
	resp, err := http.Post(ts.URL+"/canary", "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	var out struct {
		Execution model.CanaryExecutionResponse `json:"execution"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	res := out.Execution.Result
	if res.Classification != "Fail" {
		t.Fatalf("expected Fail against spiked Prometheus series, got %s", res.Classification)
	}
	if res.JudgeResult.Results[0].DataSource != "prometheus" {
		t.Fatalf("expected dataSource=prometheus, got %s", res.JudgeResult.Results[0].DataSource)
	}

	// 2. Verify Prometheus /metrics exposition on Vedetta HTTP handler
	mResp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	rawMetrics, _ := io.ReadAll(mResp.Body)
	mResp.Body.Close()
	if !strings.Contains(string(rawMetrics), `gondolier_http_requests_total{method="POST",service="vedetta",status="200"}`) ||
		!strings.Contains(string(rawMetrics), `gondolier_vedetta_runs_total{classification="Fail"}`) {
		t.Fatalf("expected Prometheus metrics in /metrics output:\n%s", string(rawMetrics))
	}
}
