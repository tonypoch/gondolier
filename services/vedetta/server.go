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
	"time"

	"gondolier/fondamenta/client"
	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
	"gondolier/fondamenta/storage"
)

// Server implements the Vedetta Automated Canary Analysis service.
type Server struct {
	startedAt  time.Time
	archivio   *client.Client
	configs    *storage.Store[model.CanaryConfig]
	executions *storage.Store[model.CanaryExecutionResponse]
	mux        *http.ServeMux
}

// New creates a new Vedetta ACA service.
func New(dataDir, archivioURL string) (*Server, error) {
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

	s := &Server{
		startedAt:  time.Now(),
		archivio:   client.New(archivioURL),
		configs:    cfgs,
		executions: execs,
		mux:        http.NewServeMux(),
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
	httpx.WriteJSON(w, http.StatusOK, []map[string]any{
		{"name": "prometheus-local", "type": "prometheus", "supportedTypes": []string{"METRICS_STORE"}},
		{"name": "gondolier-synthetic", "type": "inline", "supportedTypes": []string{"METRICS_STORE"}},
		{"name": "gondolier-objectstore", "type": "local", "supportedTypes": []string{"CONFIGURATION_STORE", "OBJECT_STORE"}},
	})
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
	// Mirror to Archivio if reachable.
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
		// Default synthetic canary config if none provided.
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

	metricData := s.collectMetrics(r.Context(), cfg, req)
	result := JudgeMetrics(cfg, metricData, req.Thresholds)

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

func (s *Server) collectMetrics(ctx context.Context, cfg model.CanaryConfig, req model.CanaryExecutionRequest) map[string]model.MetricPairData {
	out := make(map[string]model.MetricPairData, len(cfg.Metrics))
	for i, mc := range cfg.Metrics {
		if pair, ok := req.InlineMetrics[mc.Name]; ok && (len(pair.Control) > 0 || len(pair.Experiment) > 0) {
			out[mc.Name] = pair
			continue
		}
		// Optional real Prometheus HTTP query if query.prometheusUrl & query.metricName are supplied.
		if promURL, ok := mc.Query["prometheusUrl"].(string); ok && promURL != "" {
			if pair, err := fetchPrometheusPair(ctx, promURL, mc, req); err == nil {
				out[mc.Name] = pair
				continue
			}
		}
		// Deterministic synthetic series when running without an external TSDB.
		out[mc.Name] = syntheticSeries(mc.Name, i)
	}
	return out
}

func fetchPrometheusPair(ctx context.Context, promURL string, mc model.CanaryMetricConfig, req model.CanaryExecutionRequest) (model.MetricPairData, error) {
	metricName, _ := mc.Query["metricName"].(string)
	if metricName == "" {
		metricName = mc.Name
	}
	scopePair := req.Scopes["default"]
	ctrl, err := queryPromRange(ctx, promURL, fmt.Sprintf(`%s{scope="%s"}`, metricName, scopePair.ControlScope.Scope))
	if err != nil {
		return model.MetricPairData{}, err
	}
	exp, err := queryPromRange(ctx, promURL, fmt.Sprintf(`%s{scope="%s"}`, metricName, scopePair.ExperimentScope.Scope))
	if err != nil {
		return model.MetricPairData{}, err
	}
	return model.MetricPairData{Control: ctrl, Experiment: exp}, nil
}

func queryPromRange(ctx context.Context, promURL, query string) ([]float64, error) {
	now := time.Now().Unix()
	u := fmt.Sprintf("%s/api/v1/query_range?query=%s&start=%d&end=%d&step=60",
		promURL, url.QueryEscape(query), now-1800, now)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	c := &http.Client{Timeout: 5 * time.Second}
	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var payload struct {
		Data struct {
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
					if f, err := strconv.ParseFloat(str, 64); err == nil {
						vals = append(vals, f)
					}
				}
			}
		}
	}
	return vals, nil
}

func syntheticSeries(name string, seed int) model.MetricPairData {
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
