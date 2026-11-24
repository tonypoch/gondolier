package vedetta

import (
	"testing"

	"gondolier/fondamenta/model"
)

func TestMannWhitneyJudge(t *testing.T) {
	cfg := model.CanaryConfig{
		ID:   "cfg-1",
		Name: "http-canary",
		Metrics: []model.CanaryMetricConfig{
			{
				Name:           "error_rate",
				Groups:         []string{"errors"},
				AnalysisConfig: map[string]any{"canary": map[string]any{"direction": "increase", "critical": true}},
			},
			{
				Name:           "latency_ms",
				Groups:         []string{"latency"},
				AnalysisConfig: map[string]any{"canary": map[string]any{"direction": "increase"}},
			},
		},
		Classifier: model.CanaryClassifierConfig{
			GroupWeights: map[string]float64{"errors": 60, "latency": 40},
		},
		Judge: model.CanaryJudgeConfig{Name: "MannWhitneyJudge-v1.0"},
	}

	thresholds := model.CanaryThresholds{Pass: 75, Marginal: 50}

	// 1. Healthy canary should Pass with score 100
	healthy := map[string]model.MetricPairData{
		"error_rate": {
			Control:    []float64{0.1, 0.11, 0.09, 0.12, 0.10, 0.11, 0.08, 0.10, 0.12, 0.09},
			Experiment: []float64{0.1, 0.10, 0.11, 0.09, 0.12, 0.10, 0.09, 0.11, 0.10, 0.11},
		},
		"latency_ms": {
			Control:    []float64{40, 42, 41, 43, 39, 44, 41, 42, 40, 43},
			Experiment: []float64{41, 43, 40, 42, 41, 43, 42, 41, 40, 42},
		},
	}
	res := JudgeMetrics(cfg, healthy, thresholds)
	if res.Classification != "Pass" || res.JudgeResult.Score.Score != 100 {
		t.Fatalf("expected Pass (100), got %s (%.2f): %+v", res.Classification, res.JudgeResult.Score.Score, res)
	}

	// 2. Degraded canary with critical error_rate spike should Fail with score 0
	degraded := map[string]model.MetricPairData{
		"error_rate": {
			Control:    []float64{0.1, 0.11, 0.09, 0.12, 0.10, 0.11, 0.08, 0.10, 0.12, 0.09},
			Experiment: []float64{5.0, 5.2, 4.8, 5.5, 6.1, 5.3, 4.9, 5.7, 5.4, 5.1},
		},
		"latency_ms": {
			Control:    []float64{40, 42, 41, 43, 39, 44, 41, 42, 40, 43},
			Experiment: []float64{41, 43, 40, 42, 41, 43, 42, 41, 40, 42},
		},
	}
	resFail := JudgeMetrics(cfg, degraded, thresholds)
	if resFail.Classification != "Fail" || resFail.JudgeResult.Score.Score != 0 {
		t.Fatalf("expected Fail (0) due to critical metric, got %s (%.2f)", resFail.Classification, resFail.JudgeResult.Score.Score)
	}

	// 3. Latency regression only (non-critical, 40% weight) -> score 60 -> Marginal
	marginal := map[string]model.MetricPairData{
		"error_rate": healthy["error_rate"],
		"latency_ms": {
			Control:    []float64{40, 42, 41, 43, 39, 44, 41, 42, 40, 43},
			Experiment: []float64{150, 165, 170, 155, 160, 175, 162, 158, 168, 172},
		},
	}
	resMarg := JudgeMetrics(cfg, marginal, thresholds)
	if resMarg.Classification != "Marginal" || resMarg.JudgeResult.Score.Score != 60 {
		t.Fatalf("expected Marginal (60), got %s (%.2f)", resMarg.Classification, resMarg.JudgeResult.Score.Score)
	}
}
