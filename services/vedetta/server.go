package vedetta

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"gondolier/fondamenta/client"
	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/metrics"
	"gondolier/fondamenta/model"
	"gondolier/fondamenta/netguard"
	"gondolier/fondamenta/storage"
)

// Server implements the Vedetta Automated Canary Analysis service.
type Server struct {
	startedAt     time.Time
	archivio      *client.Client
	prometheusURL string
	configs       *storage.Store[model.CanaryConfig]
	executions    *storage.Store[model.CanaryExecutionResponse]
	mux           *http.ServeMux
}

// New creates a new Vedetta ACA service with optional default Prometheus URL.
func New(dataDir, archivioURL string, prometheusURL ...string) (*Server, error) {
	dir := ""
	if dataDir != "" {
		dir = filepath.Join(dataDir, "vedetta")
	}
	cfgs, err := storage.New[model.CanaryConfig](dir, "canary_configs.json")
	if err != nil {
		return nil, err
	}
	execs, err := storage.New[model.CanaryExecutionResponse](dir, "canary_executions.json")
	if err != nil {
		return nil, err
	}

	prom := ""
	if len(prometheusURL) > 0 {
		prom = strings.TrimRight(strings.TrimSpace(prometheusURL[0]), "/")
	}

	s := &Server{
		startedAt:     time.Now(),
		archivio:      client.New(archivioURL),
		prometheusURL: prom,
		configs:       cfgs,
		executions:    execs,
		mux:           http.NewServeMux(),
	}
	s.routes()
	return s, nil
}

// Handler returns the wrapped HTTP handler for Vedetta.
func (s *Server) Handler() http.Handler {
	return httpx.Wrap("vedetta", s.mux)
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /health", s.handleHealth)
	s.mux.HandleFunc("GET /canaryConfig", s.handleListConfigs)
	s.mux.HandleFunc("POST /canaryConfig", s.handleCreateConfig)
	s.mux.HandleFunc("GET /canaryConfig/{id}", s.handleGetConfig)
	s.mux.HandleFunc("PUT /canaryConfig/{id}", s.handleUpdateConfig)
	s.mux.HandleFunc("DELETE /canaryConfig/{id}", s.handleDeleteConfig)
	s.mux.HandleFunc("POST /canary", s.handleStartCanary)
	s.mux.HandleFunc("POST /canary/{configId}", s.handleStartCanaryByID)
	s.mux.HandleFunc("GET /canary/{executionId}", s.handleGetExecution)
	s.mux.HandleFunc("GET /canaries", s.handleListExecutions)
	s.mux.HandleFunc("GET /credentials", s.handleListAccounts)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, httpx.HealthResponse{
		Service: "vedetta",
		Status:  "UP",
		Version: "1.0.0",
		Uptime:  time.Since(s.startedAt).Round(time.Second).String(),
	})
}

func (s *Server) handleListAccounts(w http.ResponseWriter, r *http.Request) {
	accts := []map[string]any{
		{
			"name":           "prometheus-local",
			"type":           "prometheus",
			"endpoint":       s.prometheusURL,
			"configured":     s.prometheusURL != "",
			"supportedTypes": []string{"METRICS_STORE"},
		},
		{"name": "gondolier-synthetic", "type": "inline", "supportedTypes": []string{"METRICS_STORE"}},
		{"name": "gondolier-objectstore", "type": "local", "supportedTypes": []string{"CONFIGURATION_STORE", "OBJECT_STORE"}},
	}
	httpx.WriteJSON(w, http.StatusOK, accts)
}

func (s *Server) handleListConfigs(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, s.configs.List())
}

func (s *Server) handleCreateConfig(w http.ResponseWriter, r *http.Request) {
	var cfg model.CanaryConfig
	if err := httpx.DecodeJSON(r, &cfg); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	now := model.NowMillis()
	if cfg.ID == "" {
		cfg.ID = httpx.NewID()
		cfg.CreatedTs = now
	}
	cfg.UpdatedTs = now
	if err := s.configs.Put(cfg.ID, cfg); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if s.archivio.BaseURL != "" {
		_ = s.archivio.DoJSON(r.Context(), http.MethodPost, "/v2/canaryConfig", cfg, nil)
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"canaryConfigId": cfg.ID})
}

func (s *Server) handleGetConfig(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if cfg, ok := s.configs.Get(id); ok {
		httpx.WriteJSON(w, http.StatusOK, cfg)
		return
	}
	if s.archivio.BaseURL != "" {
		var cfg model.CanaryConfig
		if err := s.archivio.DoJSON(r.Context(), http.MethodGet, "/v2/canaryConfig/"+id, nil, &cfg); err == nil {
			httpx.WriteJSON(w, http.StatusOK, cfg)
			return
		}
	}
	httpx.WriteError(w, http.StatusNotFound, "canary config not found")
}

func (s *Server) handleUpdateConfig(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var cfg model.CanaryConfig
	if err := httpx.DecodeJSON(r, &cfg); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	cfg.ID = id
	cfg.UpdatedTs = model.NowMillis()
	if err := s.configs.Put(id, cfg); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusOK, cfg)
}

func (s *Server) handleDeleteConfig(w http.ResponseWriter, r *http.Request) {
	_ = s.configs.Delete(r.PathValue("id"))
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleStartCanaryByID(w http.ResponseWriter, r *http.Request) {
	s.executeCanary(w, r, r.PathValue("configId"))
}

func (s *Server) handleStartCanary(w http.ResponseWriter, r *http.Request) {
	s.executeCanary(w, r, "")
}

func (s *Server) executeCanary(w http.ResponseWriter, r *http.Request, pathConfigID string) {
	var req model.CanaryExecutionRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid canary execution request: "+err.Error())
		return
	}
	if req.CanaryConfigID == "" {
		req.CanaryConfigID = pathConfigID
	}

	var cfg model.CanaryConfig
	if req.CanaryConfig != nil {
		cfg = *req.CanaryConfig
	} else if req.CanaryConfigID != "" {
		found, ok := s.configs.Get(req.CanaryConfigID)
		if !ok && s.archivio.BaseURL != "" {
			if err := s.archivio.DoJSON(r.Context(), http.MethodGet, "/v2/canaryConfig/"+req.CanaryConfigID, nil, &found); err == nil {
				ok = true
			}
		}
		if !ok {
			httpx.WriteError(w, http.StatusNotFound, "canary config not found: "+req.CanaryConfigID)
			return
		}
		cfg = found
	} else {
		cfg = model.CanaryConfig{
			ID:   "ad-hoc",
			Name: "Ad-Hoc Canary Analysis",
			Metrics: []model.CanaryMetricConfig{
				{Name: "http_5xx_rate", Groups: []string{"errors"}, AnalysisConfig: map[string]any{"canary": map[string]any{"direction": "increase", "critical": true}}},
				{Name: "http_latency_p99_ms", Groups: []string{"latency"}, AnalysisConfig: map[string]any{"canary": map[string]any{"direction": "increase"}}},
			},
			Classifier: model.CanaryClassifierConfig{GroupWeights: map[string]float64{"errors": 60, "latency": 40}},
			Judge:      model.CanaryJudgeConfig{Name: "MannWhitneyJudge-v1.0"},
		}
	}

	metricData, sources := s.collectMetrics(r.Context(), cfg, req)
	result := JudgeMetrics(cfg, metricData, req.Thresholds)
	for i := range result.JudgeResult.Results {
		name := result.JudgeResult.Results[i].Name
		result.JudgeResult.Results[i].DataSource = sources[name]
	}

	metrics.Default().IncCounter(
		"gondolier_vedetta_runs_total",
		"Total Vedetta canary analysis runs.",
		map[string]string{"classification": result.Classification},
		1,
	)

	execID := httpx.NewID()
	nowIso := time.Now().UTC().Format(time.RFC3339)
	status := "SUCCEEDED"
	if result.Classification == "Fail" {
		status = "TERMINAL"
	}

	resp := model.CanaryExecutionResponse{
		PipelineID:     execID,
		Application:    req.Application,
		CanaryConfigID: cfg.ID,
		Complete:       true,
		Status:         status,
		Result:         &result,
		BuildTimeIso:   nowIso,
		StartTimeIso:   nowIso,
		EndTimeIso:     nowIso,
	}
	_ = s.executions.PutNoHistory(execID, resp)

	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"canaryExecutionId": execID,
		"execution":         resp,
	})
}

func (s *Server) collectMetrics(ctx context.Context, cfg model.CanaryConfig, req model.CanaryExecutionRequest) (map[string]model.MetricPairData, map[string]string) {
	out := make(map[string]model.MetricPairData, len(cfg.Metrics))
	sources := make(map[string]string, len(cfg.Metrics))

	for i, mc := range cfg.Metrics {
		if pair, ok := req.InlineMetrics[mc.Name]; ok && (len(pair.Control) > 0 || len(pair.Experiment) > 0) {
			out[mc.Name] = pair
			sources[mc.Name] = "inline"
			continue
		}

		promURL := s.resolvePrometheusURL(mc, req)
		if promURL != "" {
			if pair, err := s.fetchPrometheusPair(ctx, promURL, mc, req); err == nil && len(pair.Control) >= 2 && len(pair.Experiment) >= 2 {
				out[mc.Name] = pair
				sources[mc.Name] = "prometheus"
				continue
			}
		}

		out[mc.Name] = syntheticSeries(mc.Name, i)
		sources[mc.Name] = "synthetic"
	}
	return out, sources
}

func (s *Server) resolvePrometheusURL(mc model.CanaryMetricConfig, req model.CanaryExecutionRequest) string {
	if u, ok := mc.Query["prometheusUrl"].(string); ok && strings.TrimSpace(u) != "" {
		return strings.TrimRight(strings.TrimSpace(u), "/")
	}
	if s.prometheusURL == "" {
		return ""
	}
	qType, _ := mc.Query["type"].(string)
	if strings.EqualFold(qType, "prometheus") ||
		strings.EqualFold(req.MetricsAccount, "prometheus-local") ||
		mc.Query["promql"] != nil ||
		mc.Query["controlPromql"] != nil ||
		mc.Query["metricName"] != nil {
		return s.prometheusURL
	}
	return ""
}

func (s *Server) fetchPrometheusPair(ctx context.Context, promURL string, mc model.CanaryMetricConfig, req model.CanaryExecutionRequest) (model.MetricPairData, error) {
	scopeName := mc.ScopeName
	if scopeName == "" {
		scopeName = "default"
	}
	scopePair := req.Scopes[scopeName]

	ctrlQuery, expQuery := buildPromQueries(mc, scopePair)
	stepSec := scopePair.ControlScope.Step
	if stepSec <= 0 {
		stepSec = 3
	}
	startUnix, endUnix := resolveTimeWindow(scopePair.ControlScope)

	ctrl, err := s.queryPromSeries(ctx, promURL, ctrlQuery, startUnix, endUnix, stepSec)
	if err != nil {
		return model.MetricPairData{}, err
	}
	exp, err := s.queryPromSeries(ctx, promURL, expQuery, startUnix, endUnix, stepSec)
	if err != nil {
		return model.MetricPairData{}, err
	}
	return model.MetricPairData{Control: ctrl, Experiment: exp}, nil
}

func buildPromQueries(mc model.CanaryMetricConfig, sp model.CanaryScopePair) (string, string) {
	if cq, ok := mc.Query["controlPromql"].(string); ok && cq != "" {
		eq, _ := mc.Query["experimentPromql"].(string)
		if eq == "" {
			eq = cq
		}
		return cq, eq
	}
	if tmpl, ok := mc.Query["promql"].(string); ok && tmpl != "" {
		ctrl := strings.ReplaceAll(strings.ReplaceAll(tmpl, "${scope}", sp.ControlScope.Scope), "$scope", sp.ControlScope.Scope)
		exp := strings.ReplaceAll(strings.ReplaceAll(tmpl, "${scope}", sp.ExperimentScope.Scope), "$scope", sp.ExperimentScope.Scope)
		return ctrl, exp
	}
	metricName, _ := mc.Query["metricName"].(string)
	if metricName == "" {
		metricName = mc.Name
	}
	scopeLabel, _ := mc.Query["scopeLabel"].(string)
	if scopeLabel == "" {
		scopeLabel = "scope"
	}
	if sp.ControlScope.Scope == "" && sp.ExperimentScope.Scope == "" {
		return metricName, metricName
	}
	return fmt.Sprintf(`%s{%s="%s"}`, metricName, scopeLabel, sp.ControlScope.Scope),
		fmt.Sprintf(`%s{%s="%s"}`, metricName, scopeLabel, sp.ExperimentScope.Scope)
}

func resolveTimeWindow(sc model.CanaryScope) (int64, int64) {
	now := time.Now().Unix()
	end := now
	if sc.End != "" {
		if t, err := time.Parse(time.RFC3339, sc.End); err == nil {
			end = t.Unix()
		} else if v, err := strconv.ParseInt(sc.End, 10, 64); err == nil {
			end = v
		}
	}
	start := end - 120
	if sc.Start != "" {
		if t, err := time.Parse(time.RFC3339, sc.Start); err == nil {
			start = t.Unix()
		} else if v, err := strconv.ParseInt(sc.Start, 10, 64); err == nil {
			start = v
		}
	}
	if start >= end {
		start = end - 120
	}
	return start, end
}

func (s *Server) queryPromSeries(ctx context.Context, promURL, query string, startUnix, endUnix int64, stepSec int) ([]float64, error) {
	u := fmt.Sprintf("%s/api/v1/query_range?query=%s&start=%d&end=%d&step=%d",
		promURL, url.QueryEscape(query), startUnix, endUnix, stepSec)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	var extraAllowed []string
	if s.prometheusURL != "" && strings.EqualFold(strings.TrimRight(promURL, "/"), s.prometheusURL) {
		extraAllowed = append(extraAllowed, s.prometheusURL)
	}
	ngCfg := netguard.ConfigFromEnv(extraAllowed...)
	ngCfg.Timeout = 8 * time.Second
	c := netguard.NewClient(ngCfg)
	defer c.CloseIdleConnections()
	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var payload struct {
		Status string `json:"status"`
		Data   struct {
			Result []struct {
				Values [][]any `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return nil, err
	}
	var vals []float64
	for _, r := range payload.Data.Result {
		for _, pt := range r.Values {
			if len(pt) == 2 {
				if str, ok := pt[1].(string); ok {
					if f, err := strconv.ParseFloat(str, 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
						vals = append(vals, f)
					}
				}
			}
		}
	}
	// If only 1 sample was scraped so far in a brand-new window, duplicate it once so Mann-Whitney (>=2 points) can evaluate.
	if len(vals) == 1 {
		vals = []float64{vals[0], vals[0]}
	}
	return vals, nil
}

func syntheticSeries(name string, seed int) model.MetricPairData {
	_ = name
	n := 30
	ctrl := make([]float64, n)
	exp := make([]float64, n)
	base := 50.0 + float64(seed*15)
	for i := 0; i < n; i++ {
		wave := math.Sin(float64(i)*0.4+float64(seed)) * 2.5
		ctrl[i] = base + wave
		exp[i] = base + wave*1.02 + 0.15
	}
	return model.MetricPairData{Control: ctrl, Experiment: exp}
}

func (s *Server) handleGetExecution(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("executionId")
	ex, ok := s.executions.Get(id)
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "canary execution not found")
		return
	}
	httpx.WriteJSON(w, http.StatusOK, ex)
}

func (s *Server) handleListExecutions(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, s.executions.List())
}
