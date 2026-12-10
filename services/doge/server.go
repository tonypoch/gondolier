package doge

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"gondolier/fondamenta/client"
	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
	"gondolier/fondamenta/sse"
	"gondolier/fondamenta/storage"
)

// Config holds downstream service URLs required by Doge.
type Config struct {
	DataDir      string
	ArchivioURL  string
	VaporettoURL string
	CampanileURL string
	ArsenaleURL  string
	MuranoURL    string
	VedettaURL   string
}

// Server implements the Doge pipeline & orchestration engine.
type Server struct {
	startedAt  time.Time
	instanceID string
	leaseTTL   time.Duration
	archivio   *client.Client
	vaporetto  *client.Client
	campanile  *client.Client
	arsenale   *client.Client
	murano     *client.Client
	vedetta    *client.Client

	executions     *storage.Store[model.Execution]
	execPruner     *storage.RetentionPruner[model.Execution]
	events         *sse.Broker
	shutdownCtx    context.Context
	shutdownCancel context.CancelFunc
	ctrlMu         sync.Mutex
	logMu          sync.Mutex
	controls       map[string]*execControl
	mux            *http.ServeMux
}

// New creates a new Doge orchestration server.
func New(cfg Config) (*Server, error) {
	dir := ""
	if cfg.DataDir != "" {
		dir = filepath.Join(cfg.DataDir, "doge")
	}
	execs, err := storage.New[model.Execution](dir, "executions.json")
	if err != nil {
		return nil, err
	}

	host, _ := os.Hostname()
	if host == "" {
		host = "doge"
	}
	sdCtx, sdCancel := context.WithCancel(context.Background())

	s := &Server{
		startedAt:  time.Now(),
		instanceID: host + "-" + httpx.NewID()[:8],
		leaseTTL:   6 * time.Second,
		archivio:   client.New(cfg.ArchivioURL),
		vaporetto:  client.New(cfg.VaporettoURL),
		campanile:  client.New(cfg.CampanileURL),
		arsenale:   client.New(cfg.ArsenaleURL),
		murano:     client.New(cfg.MuranoURL),
		vedetta:    client.New(cfg.VedettaURL),
		executions: execs,
		execPruner: storage.NewRetentionPruner(
			execs,
			storage.EnvInt("GONDOLIER_EXECUTION_MAX_ENTRIES", 2000),
			time.Duration(storage.EnvInt("GONDOLIER_EXECUTION_RETENTION_DAYS", 30))*24*time.Hour,
			func(e model.Execution) int64 {
				if e.EndTime > 0 {
					return e.EndTime
				}
				return e.StartTime
			},
			func(e model.Execution) bool { return !e.Status.IsComplete() },
		),
		events:         sse.NewBroker(),
		shutdownCtx:    sdCtx,
		shutdownCancel: sdCancel,
		controls:       make(map[string]*execControl),
		mux:            http.NewServeMux(),
	}
	s.routes()
	return s, nil
}

// InstanceID returns the unique identifier of this Doge worker instance.
func (s *Server) InstanceID() string {
	return s.instanceID
}

// Close gracefully stops active SSE streams and releases execution leases so peer replicas can resume immediately.
func (s *Server) Close() {
	s.events.Close()
	s.shutdownCancel()
	s.ctrlMu.Lock()
	ids := make([]string, 0, len(s.controls))
	for id, ctrl := range s.controls {
		ids = append(ids, id)
		if ctrl != nil && ctrl.cancel != nil {
			ctrl.cancel()
		}
	}
	s.ctrlMu.Unlock()
	for _, id := range ids {
		storage.ReleaseLease(context.Background(), "doge:exec:"+id, s.instanceID)
	}
}

// SetLeaseTTL overrides the distributed execution lease TTL (used in tests).
func (s *Server) SetLeaseTTL(d time.Duration) {
	if d > 0 {
		s.leaseTTL = d
	}
}

// Shutdown gracefully evicts in-flight executions without marking them CANCELED so peer replicas can resume them.
func (s *Server) Shutdown() {
	s.shutdownCancel()
	s.ctrlMu.Lock()
	ids := make([]string, 0, len(s.controls))
	ctrls := make([]*execControl, 0, len(s.controls))
	for id, c := range s.controls {
		ids = append(ids, id)
		ctrls = append(ctrls, c)
	}
	s.ctrlMu.Unlock()

	for i, c := range ctrls {
		c.evict()
		storage.ReleaseLease(context.Background(), "doge:exec:"+ids[i], s.instanceID)
	}
}

// Handler returns the wrapped HTTP handler for Doge.
func (s *Server) Handler() http.Handler {
	return httpx.Wrap("doge", s.mux)
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /health", s.handleHealth)
	s.mux.HandleFunc("POST /orchestrate", s.handleOrchestrate)
	s.mux.HandleFunc("POST /ops", s.handleAdHocTask)
	s.mux.HandleFunc("GET /pipelines", s.handleListAllExecutions)
	s.mux.HandleFunc("GET /pipelines/{id}", s.handleGetExecution)
	s.mux.HandleFunc("DELETE /pipelines/{id}", s.handleDeleteExecution)
	s.mux.HandleFunc("GET /applications/{app}/pipelines", s.handleListAppExecutions)
	s.mux.HandleFunc("GET /applications/{app}/tasks", s.handleListAppTasks)
	s.mux.HandleFunc("PUT /pipelines/{id}/cancel", s.handleCancelExecution)
	s.mux.HandleFunc("PUT /pipelines/{id}/pause", s.handlePauseExecution)
	s.mux.HandleFunc("PUT /pipelines/{id}/resume", s.handleResumeExecution)
	s.mux.HandleFunc("PATCH /pipelines/{id}/stages/{stageId}", s.handlePatchStage)
	s.mux.HandleFunc("PUT /pipelines/{id}/stages/{stageId}/restart", s.handleRestartStage)
	s.registerStageLogRoutes()
	s.mux.HandleFunc("GET /tasks/{id}", s.handleGetExecution)
	s.mux.Handle("GET /stream", s.events)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, httpx.HealthResponse{
		Service: "doge",
		Status:  "UP",
		Version: "1.0.0",
		Uptime:  time.Since(s.startedAt).Round(time.Second).String(),
	})
}

func (s *Server) saveExec(e model.Execution) {
	_ = s.executions.PutNoHistory(e.ID, e)
	s.events.Publish("execution.updated", map[string]any{
		"executionId": e.ID,
		"application": e.Application,
		"name":        e.Name,
		"status":      string(e.Status),
	})
}

func (s *Server) handleOrchestrate(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Pipeline *model.Pipeline `json:"pipeline"`
		Trigger  *model.Trigger  `json:"trigger"`
		// Also support direct pipeline payload fields at root level:
		ID                string               `json:"id"`
		Name              string               `json:"name"`
		Application       string               `json:"application"`
		Stages            []model.StageConfig  `json:"stages"`
		Notifications     []model.Notification `json:"notifications"`
		RollbackOnFailure bool                 `json:"rollbackOnFailure"`
	}
	if err := httpx.DecodeJSON(r, &body); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid orchestration payload: "+err.Error())
		return
	}

	var pipe model.Pipeline
	if body.Pipeline != nil {
		pipe = *body.Pipeline
	} else {
		pipe = model.Pipeline{
			ID:                body.ID,
			Name:              body.Name,
			Application:       body.Application,
			Stages:            body.Stages,
			Notifications:     body.Notifications,
			RollbackOnFailure: body.RollbackOnFailure,
		}
	}
	if pipe.Application == "" {
		httpx.WriteError(w, http.StatusBadRequest, "pipeline application is required")
		return
	}
	if pipe.Name == "" {
		pipe.Name = "ad-hoc-pipeline"
	}

	var trig model.Trigger
	if body.Trigger != nil {
		trig = *body.Trigger
	} else {
		trig = model.Trigger{Type: "manual", Enabled: true}
	}
	user := httpx.UserFromRequest(r)
	if trig.User == "" {
		trig.User = user
	}

	// Apply parameter defaults from pipeline definition.
	if trig.Parameters == nil {
		trig.Parameters = map[string]any{}
	}
	for _, pc := range pipe.ParameterConfig {
		if _, exists := trig.Parameters[pc.Name]; !exists && pc.Default != "" {
			trig.Parameters[pc.Name] = pc.Default
		}
	}

	exec := s.startPipelineExecution(pipe, trig, user)
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"ref":         "/pipelines/" + exec.ID,
		"id":          exec.ID,
		"executionId": exec.ID,
	})
}

func (s *Server) startPipelineExecution(pipe model.Pipeline, trig model.Trigger, user string) model.Execution {
	now := model.NowMillis()

	// 1. Expand templatedPipeline at execution start so template updates propagate.
	resolvedPipe, tplVars, tplErr := s.resolvePipelineTemplate(context.Background(), pipe)
	if tplErr != nil {
		return s.failExecutionAtStart(pipe, trig, user, now, tplErr)
	}
	pipe = resolvedPipe

	// Re-apply parameter defaults in case template added parameterConfig.
	if trig.Parameters == nil {
		trig.Parameters = map[string]any{}
	}
	for _, pc := range pipe.ParameterConfig {
		if _, exists := trig.Parameters[pc.Name]; !exists && pc.Default != "" {
			trig.Parameters[pc.Name] = pc.Default
		}
	}

	// 2. Bind expectedArtifacts (match -> prior execution -> default).
	resolvedArts, lookupArts, artErr := s.bindExpectedArtifacts(pipe, &trig)
	if artErr != nil {
		return s.failExecutionAtStart(pipe, trig, user, now, artErr)
	}

	stages := make([]model.StageExecution, 0, len(pipe.Stages))
	for i, sc := range pipe.Stages {
		refID := sc.RefID
		if refID == "" {
			refID = strconv.Itoa(i + 1)
		}
		stageCtx := make(map[string]any)
		for k, v := range sc.Extra {
			stageCtx[k] = v
		}
		for k, v := range sc.Config {
			stageCtx[k] = v
		}
		if sc.FailPipeline != nil {
			stageCtx["failPipeline"] = *sc.FailPipeline
		}
		if sc.ContinuePipeline {
			stageCtx["continuePipeline"] = true
		}
		if sc.StageTimeoutMs > 0 {
			stageCtx["stageTimeoutMs"] = sc.StageTimeoutMs
		}
		if sc.StageEnabled != nil {
			stageCtx["stageEnabled"] = map[string]any{
				"type":       sc.StageEnabled.Type,
				"expression": sc.StageEnabled.Expression,
			}
		}

		stages = append(stages, model.StageExecution{
			ID:                   httpx.NewID(),
			RefID:                refID,
			RequisiteStageRefIds: ensureSlice(sc.RequisiteStageRefIds),
			Type:                 sc.Type,
			Name:                 sc.Name,
			Status:               model.StatusNotStarted,
			Context:              stageCtx,
			Outputs:              map[string]any{},
		})
	}

	execCtx := map[string]any{}
	if pipe.RollbackOnFailure {
		execCtx["rollbackOnFailure"] = true
	}
	if len(lookupArts) > 0 {
		execCtx["_expectedArtifacts"] = lookupArts
	}

	exec := model.Execution{
		ID:                        httpx.NewID(),
		Type:                      "PIPELINE",
		Application:               strings.ToLower(pipe.Application),
		Name:                      pipe.Name,
		PipelineConfigID:          pipe.ID,
		Status:                    model.StatusNotStarted,
		BuildTime:                 now,
		Trigger:                   trig,
		Notifications:             pipe.Notifications,
		Stages:                    stages,
		Context:                   execCtx,
		ResolvedExpectedArtifacts: resolvedArts,
		TemplateVariables:         tplVars,
		Authentication:            &model.AuthContext{User: user},
	}
	s.saveExec(exec)

	_, _ = storage.TryAcquireLease(context.Background(), "doge:exec:"+exec.ID, s.instanceID, s.leaseTTL)
	ctx, cancel := context.WithCancel(context.Background())
	ctrl := newExecControl(cancel)
	s.ctrlMu.Lock()
	s.controls[exec.ID] = ctrl
	s.ctrlMu.Unlock()

	go s.runExecution(ctx, exec.ID, ctrl, false)
	return exec
}

func (s *Server) failExecutionAtStart(pipe model.Pipeline, trig model.Trigger, user string, now int64, err error) model.Execution {
	exec := model.Execution{
		ID:               httpx.NewID(),
		Type:             "PIPELINE",
		Application:      strings.ToLower(pipe.Application),
		Name:             pipe.Name,
		PipelineConfigID: pipe.ID,
		Status:           model.StatusTerminal,
		BuildTime:        now,
		StartTime:        now,
		EndTime:          now,
		Trigger:          trig,
		Notifications:    pipe.Notifications,
		Stages:           []model.StageExecution{},
		Context:          map[string]any{"error": err.Error()},
		Error:            err.Error(),
		Authentication:   &model.AuthContext{User: user},
	}
	s.saveExec(exec)
	s.emitCampanileEvent(exec, "doge:pipeline:failed")
	return exec
}

// handleAdHocTask executes a single ad-hoc orchestration task (/tasks or /ops).
func (s *Server) handleAdHocTask(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Application string           `json:"application"`
		Description string           `json:"description"`
		Job         []map[string]any `json:"job"`
	}
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.Application == "" {
		req.Application = "default"
	}
	stages := make([]model.StageConfig, 0, len(req.Job))
	for i, j := range req.Job {
		typ, _ := j["type"].(string)
		if typ == "" {
			typ = "wait"
		}
		var reqRefs []string
		if i > 0 {
			reqRefs = []string{strconv.Itoa(i)}
		}
		stages = append(stages, model.StageConfig{
			RefID:                strconv.Itoa(i + 1),
			RequisiteStageRefIds: reqRefs,
			Type:                 typ,
			Name:                 typ,
			Config:               j,
		})
	}
	pipe := model.Pipeline{
		Name:        req.Description,
		Application: req.Application,
		Stages:      stages,
	}
	exec := s.startPipelineExecution(pipe, model.Trigger{Type: "manual", User: httpx.UserFromRequest(r)}, httpx.UserFromRequest(r))
	exec.Type = "ORCHESTRATION"
	s.saveExec(exec)
	httpx.WriteJSON(w, http.StatusOK, map[string]string{
		"ref": "/tasks/" + exec.ID,
		"id":  exec.ID,
	})
}

func (s *Server) handleListAllExecutions(w http.ResponseWriter, r *http.Request) {
	list := s.executions.List()
	sort.Slice(list, func(i, j int) bool { return list[i].BuildTime > list[j].BuildTime })
	httpx.WriteJSON(w, http.StatusOK, list)
}

func (s *Server) handleGetExecution(w http.ResponseWriter, r *http.Request) {
	ex, ok := s.executions.Get(r.PathValue("id"))
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "execution not found")
		return
	}
	httpx.WriteJSON(w, http.StatusOK, ex)
}

func (s *Server) handleDeleteExecution(w http.ResponseWriter, r *http.Request) {
	_ = s.executions.Delete(r.PathValue("id"))
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleListAppExecutions(w http.ResponseWriter, r *http.Request) {
	app := strings.ToLower(r.PathValue("app"))
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	statusesParam := r.URL.Query().Get("statuses")
	statusFilter := map[string]bool{}
	if statusesParam != "" {
		for _, st := range strings.Split(statusesParam, ",") {
			statusFilter[strings.ToUpper(strings.TrimSpace(st))] = true
		}
	}

	out := make([]model.Execution, 0)
	for _, e := range s.executions.List() {
		if strings.ToLower(e.Application) != app || e.Type != "PIPELINE" {
			continue
		}
		if len(statusFilter) > 0 && !statusFilter[string(e.Status)] {
			continue
		}
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].BuildTime > out[j].BuildTime })
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	httpx.WriteJSON(w, http.StatusOK, out)
}

func (s *Server) handleListAppTasks(w http.ResponseWriter, r *http.Request) {
	app := strings.ToLower(r.PathValue("app"))
	out := make([]model.Execution, 0)
	for _, e := range s.executions.List() {
		if strings.ToLower(e.Application) == app && e.Type == "ORCHESTRATION" {
			out = append(out, e)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].BuildTime > out[j].BuildTime })
	httpx.WriteJSON(w, http.StatusOK, out)
}

func (s *Server) handleCancelExecution(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ex, ok := s.executions.Get(id)
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "execution not found")
		return
	}
	ex.Canceled = true
	ex.CanceledBy = httpx.UserFromRequest(r)
	ex.CancellationReason = r.URL.Query().Get("reason")
	s.saveExec(ex)

	s.ctrlMu.Lock()
	ctrl := s.controls[id]
	s.ctrlMu.Unlock()
	if ctrl != nil {
		ctrl.cancel()
	}
	httpx.WriteJSON(w, http.StatusOK, ex)
}

func (s *Server) handlePauseExecution(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ex, ok := s.executions.Get(id)
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "execution not found")
		return
	}
	s.ctrlMu.Lock()
	ctrl := s.controls[id]
	s.ctrlMu.Unlock()
	if ctrl != nil {
		ctrl.mu.Lock()
		if !ctrl.paused {
			ctrl.paused = true
			ctrl.resumeCh = make(chan struct{})
		}
		ctrl.mu.Unlock()
	}
	ex.Status = model.StatusPaused
	ex.Paused = &model.PausedDetails{
		PausedBy:  httpx.UserFromRequest(r),
		PauseTime: model.NowMillis(),
	}
	s.saveExec(ex)
	httpx.WriteJSON(w, http.StatusOK, ex)
}

func (s *Server) handleResumeExecution(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ex, ok := s.executions.Get(id)
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "execution not found")
		return
	}
	s.ctrlMu.Lock()
	ctrl := s.controls[id]
	s.ctrlMu.Unlock()
	if ctrl != nil {
		ctrl.mu.Lock()
		if ctrl.paused {
			ctrl.paused = false
			close(ctrl.resumeCh)
		}
		ctrl.mu.Unlock()
	}
	ex.Status = model.StatusRunning
	if ex.Paused != nil {
		ex.Paused.ResumedBy = httpx.UserFromRequest(r)
		ex.Paused.ResumeTime = model.NowMillis()
		ex.Paused.PausedMs = ex.Paused.ResumeTime - ex.Paused.PauseTime
	}
	s.saveExec(ex)
	httpx.WriteJSON(w, http.StatusOK, ex)
}

func (s *Server) handlePatchStage(w http.ResponseWriter, r *http.Request) {
	execID := r.PathValue("id")
	stageID := r.PathValue("stageId")
	ex, ok := s.executions.Get(execID)
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "execution not found")
		return
	}
	var patch map[string]any
	if err := httpx.DecodeJSON(r, &patch); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	// Locate stage by ID or RefID.
	resolvedID := ""
	reqUser := httpx.UserFromRequest(r)
	for i := range ex.Stages {
		if ex.Stages[i].ID == stageID || ex.Stages[i].RefID == stageID {
			resolvedID = ex.Stages[i].ID
			for k, v := range patch {
				ex.Stages[i].Context[k] = v
			}
			if js, ok := patch["judgmentStatus"].(string); ok && js != "" {
				ex.Stages[i].Context["lastModifiedBy"] = reqUser
			}
			break
		}
	}
	if resolvedID == "" {
		httpx.WriteError(w, http.StatusNotFound, "stage not found")
		return
	}
	s.saveExec(ex)

	// Deliver manual judgment decision if provided.
	if js, ok := patch["judgmentStatus"].(string); ok && js != "" {
		s.ctrlMu.Lock()
		ctrl := s.controls[execID]
		s.ctrlMu.Unlock()
		if ctrl != nil {
			ch := ctrl.judgmentChan(resolvedID)
			select {
			case ch <- judgmentDecision{
				Status: js,
				Input:  strVal(patch, "judgmentInput", ""),
				User:   reqUser,
			}:
			default:
			}
		}
	}

	httpx.WriteJSON(w, http.StatusOK, ex)
}

func (s *Server) handleRestartStage(w http.ResponseWriter, r *http.Request) {
	execID := r.PathValue("id")
	stageID := r.PathValue("stageId")
	ex, ok := s.executions.Get(execID)
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "execution not found")
		return
	}
	targetRef := ""
	for _, st := range ex.Stages {
		if st.ID == stageID || st.RefID == stageID {
			targetRef = st.RefID
			break
		}
	}
	if targetRef == "" {
		httpx.WriteError(w, http.StatusNotFound, "stage not found")
		return
	}

	resetDownstream(ex.Stages, targetRef)
	ex.Status = model.StatusRunning
	ex.Canceled = false
	ex.EndTime = 0
	s.saveExec(ex)
	s.appendStageLog(execID, stageID, "WARN", "Stage restart requested; retrying stage and downstream dependencies", "")

	_, _ = storage.TryAcquireLease(context.Background(), "doge:exec:"+execID, s.instanceID, s.leaseTTL)
	ctx, cancel := context.WithCancel(context.Background())
	ctrl := newExecControl(cancel)
	s.ctrlMu.Lock()
	s.controls[execID] = ctrl
	s.ctrlMu.Unlock()

	go s.runExecution(ctx, execID, ctrl, true)
	httpx.WriteJSON(w, http.StatusOK, ex)
}
