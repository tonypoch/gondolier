package doge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"gondolier/fondamenta/exprlang"
	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/metrics"
	"gondolier/fondamenta/model"
	"gondolier/fondamenta/netguard"
	"gondolier/fondamenta/storage"
)

type execControl struct {
	cancel    context.CancelFunc
	mu        sync.Mutex
	evicted   bool
	paused    bool
	resumeCh  chan struct{}
	judgments map[string]chan judgmentDecision
}

type judgmentDecision struct {
	Status string // continue | stop
	Input  string
	User   string
}

func newExecControl(cancel context.CancelFunc) *execControl {
	return &execControl{
		cancel:    cancel,
		judgments: make(map[string]chan judgmentDecision),
	}
}

func (c *execControl) evict() {
	c.mu.Lock()
	c.evicted = true
	c.mu.Unlock()
	c.cancel()
}

func (c *execControl) isEvicted() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.evicted
}

func (c *execControl) judgmentChan(stageID string) chan judgmentDecision {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch, ok := c.judgments[stageID]
	if !ok {
		ch = make(chan judgmentDecision, 1)
		c.judgments[stageID] = ch
	}
	return ch
}

func (c *execControl) waitIfPaused(ctx context.Context) error {
	c.mu.Lock()
	if !c.paused {
		c.mu.Unlock()
		return nil
	}
	ch := c.resumeCh
	c.mu.Unlock()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-ch:
		return nil
	}
}

// runExecution runs a pipeline's DAG of stages to completion.
func (s *Server) runExecution(ctx context.Context, execID string, ctrl *execControl, resumed bool) {
	leaseKey := "doge:exec:" + execID
	watchCtx, stopWatch := context.WithCancel(ctx)
	defer func() {
		stopWatch()
		s.ctrlMu.Lock()
		delete(s.controls, execID)
		s.ctrlMu.Unlock()
		storage.ReleaseLease(context.Background(), leaseKey, s.instanceID)
	}()

	if s.shutdownCtx.Err() != nil {
		ctrl.evict()
		return
	}
	go s.watchAndRenewLease(watchCtx, execID, leaseKey, ctrl)

	exec, ok := s.executions.Get(execID)
	if !ok {
		return
	}
	if !resumed {
		exec.Status = model.StatusRunning
		exec.StartTime = model.NowMillis()
		s.saveExec(exec)
		s.emitCampanileEvent(exec, "doge:pipeline:starting")
	} else if exec.Status != model.StatusPaused {
		exec.Status = model.StatusRunning
		if exec.StartTime == 0 {
			exec.StartTime = model.NowMillis()
		}
		s.saveExec(exec)
	}

	// Execute DAG loop: continuously launch all stages whose requisiteStageRefIds have completed.
	var (
		mu      sync.Mutex
		running = make(map[string]bool)
		doneCh  = make(chan string, len(exec.Stages)+1)
	)

	lastKnown := exec
	getExec := func() model.Execution {
		mu.Lock()
		defer mu.Unlock()
		if e, ok := s.executions.Get(execID); ok {
			lastKnown = e
		}
		return lastKnown
	}

	updateStage := func(idx int, fn func(*model.StageExecution)) {
		mu.Lock()
		defer mu.Unlock()
		e, ok := s.executions.Get(execID)
		if !ok {
			e = lastKnown
		}
		if idx >= len(e.Stages) {
			return
		}
		fn(&e.Stages[idx])
		lastKnown = e
		s.saveExec(e)
	}

	halted := false
	for {
		if err := ctrl.waitIfPaused(ctx); err != nil {
			halted = true
			break
		}
		if ctx.Err() != nil {
			halted = true
			break
		}

		cur := getExec()
		byRef := make(map[string]model.StageExecution, len(cur.Stages))
		for _, st := range cur.Stages {
			byRef[st.RefID] = st
		}

		allComplete := true
		launchedAny := false
		activeCount := 0

		for idx, st := range cur.Stages {
			if st.SyntheticStageOwner != "" {
				continue
			}
			if st.Status.IsComplete() {
				continue
			}
			allComplete = false
			mu.Lock()
			isRunning := running[st.RefID]
			mu.Unlock()
			if isRunning {
				activeCount++
				continue
			}

			// Check prerequisites
			ready := true
			upstreamHalted := false
			for _, reqRef := range st.RequisiteStageRefIds {
				dep, exists := byRef[reqRef]
				if !exists {
					continue
				}
				if !dep.Status.IsComplete() {
					ready = false
					break
				}
				if dep.Status.IsHalt() {
					upstreamHalted = true
				}
			}
			if !ready {
				continue
			}
			if upstreamHalted || halted {
				updateStage(idx, func(se *model.StageExecution) {
					se.Status = model.StatusSkipped
					se.EndTime = model.NowMillis()
				})
				launchedAny = true
				continue
			}

			// Launch stage concurrently in its own goroutine!
			mu.Lock()
			running[st.RefID] = true
			mu.Unlock()
			activeCount++
			launchedAny = true

			go func(stageIdx int, stageRef string) {
				defer func() {
					mu.Lock()
					delete(running, stageRef)
					mu.Unlock()
					doneCh <- stageRef
				}()

				s.executeStage(ctx, execID, stageIdx, ctrl, updateStage)
			}(idx, st.RefID)
		}

		if allComplete {
			break
		}
		if activeCount == 0 && !launchedAny {
			// Deadlock / cycle guard: skip remaining unreachable stages.
			cur = getExec()
			for idx, st := range cur.Stages {
				if !st.Status.IsComplete() {
					updateStage(idx, func(se *model.StageExecution) {
						se.Status = model.StatusTerminal
						se.Error = "unresolved stage dependency cycle or missing requisiteStageRefId"
						se.EndTime = model.NowMillis()
					})
				}
			}
			break
		}
		if activeCount > 0 {
			select {
			case <-ctx.Done():
				halted = true
			case <-doneCh:
				// Check if any completed stage halted the pipeline.
				latest := getExec()
				for _, st := range latest.Stages {
					if st.Status.IsHalt() {
						halted = true
					}
				}
			}
		}
	}

	// If this Doge replica was evicted/shut down mid-flight, leave state intact in storage for recovery.
	if ctrl.isEvicted() {
		return
	}

	// Run automatic rollback if any stage failed and deployments opted into rollback.
	preFinal := getExec()
	rolledBack := false
	rollbackReason := ""
	if !preFinal.Canceled && ctx.Err() == nil {
		rolledBack, rollbackReason = s.runAutomaticRollback(ctx, execID, ctrl)
		if ctrl.isEvicted() {
			return
		}
	}

	// Finalize execution status.
	final := getExec()
	final.EndTime = model.NowMillis()
	if final.Canceled || ctx.Err() != nil {
		final.Status = model.StatusCanceled
		for i := range final.Stages {
			if !final.Stages[i].Status.IsComplete() {
				final.Stages[i].Status = model.StatusCanceled
				final.Stages[i].EndTime = final.EndTime
			}
		}
	} else if rolledBack {
		final.Status = model.StatusTerminal
		final.RolledBack = true
		final.RollbackReason = rollbackReason
	} else {
		final.Status = model.StatusSucceeded
		for _, st := range final.Stages {
			if st.Status == model.StatusTerminal {
				final.Status = model.StatusTerminal
				break
			}
			if st.Status == model.StatusStopped {
				final.Status = model.StatusStopped
				break
			}
			if st.Status == model.StatusCanceled {
				final.Status = model.StatusCanceled
				break
			}
		}
	}
	s.saveExec(final)
	s.execPruner.RecordWrite()
	metrics.Default().IncCounter(
		"gondolier_doge_executions_total",
		"Total completed pipeline executions in Doge.",
		map[string]string{"application": final.Application, "status": string(final.Status)},
		1,
	)

	if final.Status == model.StatusSucceeded {
		s.emitCampanileEvent(final, "doge:pipeline:complete")
	} else {
		s.emitCampanileEvent(final, "doge:pipeline:failed")
	}
}

func (s *Server) executeStage(
	ctx context.Context,
	execID string,
	idx int,
	ctrl *execControl,
	updateStage func(int, func(*model.StageExecution)),
) {
	exec, ok := s.executions.Get(execID)
	if !ok || idx >= len(exec.Stages) {
		return
	}
	stage := exec.Stages[idx]
	exprCtx := buildExprContext(exec)

	// Conditional stageEnabled check
	if rawEnabled, ok := stage.Context["stageEnabled"].(map[string]any); ok {
		if expr, ok := rawEnabled["expression"].(string); ok && expr != "" {
			enabled, err := exprlang.EvalBool(expr, exprCtx)
			if err != nil || !enabled {
				updateStage(idx, func(se *model.StageExecution) {
					se.Status = model.StatusSkipped
					se.StartTime = model.NowMillis()
					se.EndTime = model.NowMillis()
					if se.Outputs == nil {
						se.Outputs = map[string]any{}
					}
					se.Outputs["skippedReason"] = fmt.Sprintf("stageEnabled expression %q evaluated to false", expr)
				})
				s.appendStageLog(execID, stage.ID, "WARN", fmt.Sprintf("Stage skipped: stageEnabled expression %q evaluated to false", expr), "")
				return
			}
		}
	}

	// Evaluate pipeline expressions in stage context before running.
	evalCtxMap := stage.Context
	if ev, err := exprlang.EvalAny(stage.Context, exprCtx); err == nil {
		if m, ok := ev.(map[string]any); ok {
			evalCtxMap = m
		}
	}

	// Stage timeout support
	stageCtx := ctx
	var cancelTimeout context.CancelFunc
	if timeoutMs := int64Val(evalCtxMap, "stageTimeoutMs", 0); timeoutMs > 0 {
		stageCtx, cancelTimeout = context.WithTimeout(ctx, time.Duration(timeoutMs)*time.Millisecond)
		defer cancelTimeout()
	}

	taskID := httpx.NewID()[:8]
	updateStage(idx, func(se *model.StageExecution) {
		se.Status = model.StatusRunning
		se.StartTime = model.NowMillis()
		se.Context = evalCtxMap
		if se.Outputs == nil {
			se.Outputs = map[string]any{}
		}
	})
	stage.Status = model.StatusRunning
	stage.Context = evalCtxMap
	s.appendStageLog(execID, stage.ID, "INFO", fmt.Sprintf("Starting stage %q (type=%s)", stage.Name, stage.Type), taskID)
	s.emitStageEvent(exec, stage, "doge:stage:starting")

	outputs, finalStatus, err := s.runStageLogic(stageCtx, exec, stage.ID, stage.Type, evalCtxMap, ctrl, exprCtx)
	if ctrl.isEvicted() {
		return
	}

	// Handle failPipeline / continuePipeline semantics
	if err != nil && finalStatus == "" {
		finalStatus = model.StatusTerminal
		if cont, ok := evalCtxMap["continuePipeline"].(bool); ok && cont {
			finalStatus = model.StatusFailedContinue
		}
		if fp, ok := evalCtxMap["failPipeline"].(bool); ok && !fp {
			finalStatus = model.StatusFailedContinue
		}
	}
	if finalStatus == "" {
		finalStatus = model.StatusSucceeded
	}

	updateStage(idx, func(se *model.StageExecution) {
		se.Status = finalStatus
		se.EndTime = model.NowMillis()
		if se.Outputs == nil {
			se.Outputs = map[string]any{}
		}
		for k, v := range outputs {
			se.Outputs[k] = v
		}
		if err != nil {
			se.Error = err.Error()
		}
		se.Tasks = append(se.Tasks, model.TaskExecution{
			ID:        taskID,
			Name:      stage.Type,
			Status:    finalStatus,
			StartTime: se.StartTime,
			EndTime:   se.EndTime,
			Message:   se.Error,
		})
	})

	stage.Status = finalStatus
	if err != nil {
		stage.Error = err.Error()
		s.appendStageLog(execID, stage.ID, "ERROR", fmt.Sprintf("Stage %q finished with %s: %v", stage.Name, finalStatus, err), taskID)
		s.emitStageEvent(exec, stage, "doge:stage:failed")
	} else {
		msg := fmt.Sprintf("Stage %q finished with %s", stage.Name, finalStatus)
		if summary := summarizeOutputs(outputs); summary != "" {
			msg += " (" + summary + ")"
		}
		s.appendStageLog(execID, stage.ID, "INFO", msg, taskID)
		s.emitStageEvent(exec, stage, "doge:stage:complete")
	}

	// Merge exported variables into execution context when evaluateVariables runs.
	if stage.Type == "evaluateVariables" && len(outputs) > 0 {
		if cur, ok := s.executions.Get(execID); ok {
			if cur.Context == nil {
				cur.Context = map[string]any{}
			}
			for k, v := range outputs {
				cur.Context[k] = v
			}
			s.saveExec(cur)
		}
	}

	// Persist deployment metadata and rollback targets into execution context.
	if (stage.Type == "deploy" || stage.Type == "createServerGroup" || stage.Type == "deployManifest") && len(outputs) > 0 {
		s.recordDeploymentsInExecution(execID, stage, evalCtxMap, outputs)
	}
}

func (s *Server) runStageLogic(
	ctx context.Context,
	exec model.Execution,
	stageID, stageType string,
	cfg map[string]any,
	ctrl *execControl,
	exprCtx map[string]any,
) (map[string]any, model.ExecutionStatus, error) {
	switch stageType {
	case "wait":
		waitSec := floatVal(cfg, "waitTime", 1)
		if waitSec < 0 {
			waitSec = 0
		}
		timer := time.NewTimer(time.Duration(waitSec * float64(time.Second)))
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, model.StatusCanceled, ctx.Err()
		case <-timer.C:
			return map[string]any{"waitedSeconds": waitSec}, model.StatusSucceeded, nil
		}

	case "manualJudgment":
		if js := strVal(cfg, "judgmentStatus", ""); js != "" {
			user := strVal(cfg, "lastModifiedBy", "user")
			out := map[string]any{
				"judgmentStatus": js,
				"judgmentInput":  strVal(cfg, "judgmentInput", ""),
				"lastModifiedBy": user,
			}
			if strings.EqualFold(js, "continue") || strings.EqualFold(js, "approve") {
				return out, model.StatusSucceeded, nil
			}
			return out, model.StatusStopped, fmt.Errorf("manual judgment stopped by %s", user)
		}
		s.appendStageLog(exec.ID, stageID, "INFO", "Waiting for manual judgment approval", "")
		for _, st := range exec.Stages {
			if st.ID == stageID {
				st.Status = model.StatusRunning
				st.Context = cfg
				s.emitStageEvent(exec, st, "doge:stage:manualJudgment")
				break
			}
		}
		ch := ctrl.judgmentChan(stageID)
		select {
		case <-ctx.Done():
			return nil, model.StatusCanceled, ctx.Err()
		case dec := <-ch:
			out := map[string]any{
				"judgmentStatus": dec.Status,
				"judgmentInput":  dec.Input,
				"lastModifiedBy": dec.User,
			}
			if strings.EqualFold(dec.Status, "continue") || strings.EqualFold(dec.Status, "approve") {
				return out, model.StatusSucceeded, nil
			}
			return out, model.StatusStopped, fmt.Errorf("manual judgment stopped by %s", dec.User)
		}

	case "checkPreconditions":
		preconds, _ := cfg["preconditions"].([]any)
		for _, item := range preconds {
			pm, ok := item.(map[string]any)
			if !ok {
				continue
			}
			pType := strVal(pm, "type", "expression")
			pCtx, _ := pm["context"].(map[string]any)
			switch pType {
			case "expression":
				expr := strVal(pCtx, "expression", "true")
				okVal, err := exprlang.EvalBool(expr, exprCtx)
				if err != nil {
					return nil, model.StatusTerminal, fmt.Errorf("precondition expression error: %w", err)
				}
				if !okVal {
					return map[string]any{"failedExpression": expr}, model.StatusTerminal, fmt.Errorf("precondition failed: %s", expr)
				}
			case "clusterSize":
				// Verify cluster server group count via Vaporetto.
				expected := int(floatVal(pCtx, "expected", 1))
				var sgs []model.ServerGroup
				_ = s.vaporetto.DoJSON(ctx, http.MethodGet, "/applications/"+exec.Application+"/serverGroups", nil, &sgs)
				if len(sgs) < expected {
					return nil, model.StatusTerminal, fmt.Errorf("clusterSize precondition failed: have %d server groups, need >= %d", len(sgs), expected)
				}
			}
		}
		return map[string]any{"preconditionsPassed": true}, model.StatusSucceeded, nil

	case "evaluateVariables":
		out := map[string]any{}
		if vars, ok := cfg["variables"].([]any); ok {
			for _, item := range vars {
				vm, ok := item.(map[string]any)
				if !ok {
					continue
				}
				k := strVal(vm, "key", "")
				if k != "" {
					out[k] = vm["value"]
				}
			}
		}
		return out, model.StatusSucceeded, nil

	case "webhook":
		return s.runWebhookStage(ctx, cfg)

	case "bake":
		return s.runBakeStage(ctx, cfg)

	case "bakeManifest":
		return s.runBakeManifestStage(ctx, exec, cfg)

	case "deploy", "createServerGroup":
		return s.runDeployStage(ctx, exec, stageID, cfg, ctrl)

	case "deployManifest":
		return s.runDeployManifestStage(ctx, exec, cfg)

	case "undoRolloutManifest":
		return s.runVaporettoOpWithStage(ctx, exec, stageID, "undoRolloutManifest", cfg)

	case "scaleManifest":
		return s.runVaporettoOpWithStage(ctx, exec, stageID, "scaleManifest", cfg)

	case "deleteManifest":
		return s.runVaporettoOpWithStage(ctx, exec, stageID, "deleteManifest", cfg)

	case "trafficSplit", "setTrafficSplit":
		return s.runVaporettoOpWithStage(ctx, exec, stageID, "trafficSplit", cfg)

	case "resizeServerGroup", "disableServerGroup", "enableServerGroup", "destroyServerGroup", "rollbackCluster":
		return s.runVaporettoOpWithStage(ctx, exec, stageID, stageType, cfg)

	case "vedettaCanary":
		return s.runCanaryStage(ctx, exec, cfg)

	case "jenkins", "runBuild":
		return s.runBuildStage(ctx, cfg)

	case "pipeline":
		return s.runChildPipelineStage(ctx, cfg)

	default:
		// Graceful pass-through for custom/script stages so generic pipelines still succeed.
		return map[string]any{"stageType": stageType, "note": "completed"}, model.StatusSucceeded, nil
	}
}

func (s *Server) runWebhookStage(ctx context.Context, cfg map[string]any) (map[string]any, model.ExecutionStatus, error) {
	targetURL := strVal(cfg, "url", "")
	if targetURL == "" {
		return nil, model.StatusTerminal, fmt.Errorf("webhook stage requires url")
	}
	method := strings.ToUpper(strVal(cfg, "method", http.MethodPost))
	var body io.Reader
	if payload, ok := cfg["payload"]; ok && payload != nil {
		b, _ := json.Marshal(payload)
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, targetURL, body)
	if err != nil {
		return nil, model.StatusTerminal, err
	}
	req.Header.Set("Content-Type", "application/json")
	if headers, ok := cfg["customHeaders"].(map[string]any); ok {
		for k, v := range headers {
			req.Header.Set(k, fmt.Sprintf("%v", v))
		}
	}
	webhookCli := netguard.NewClientFromEnv()
	defer webhookCli.CloseIdleConnections()
	resp, err := webhookCli.Do(req)
	if err != nil {
		return nil, model.StatusTerminal, fmt.Errorf("webhook call failed: %w", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))

	var parsed any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		parsed = string(raw)
	}
	out := map[string]any{
		"webhook": map[string]any{
			"statusCode": resp.StatusCode,
			"body":       parsed,
		},
	}
	if resp.StatusCode >= 400 {
		return out, model.StatusTerminal, fmt.Errorf("webhook returned HTTP %d", resp.StatusCode)
	}
	return out, model.StatusSucceeded, nil
}

func (s *Server) runBakeStage(ctx context.Context, cfg map[string]any) (map[string]any, model.ExecutionStatus, error) {
	region := strVal(cfg, "region", "us-east-1")
	req := model.BakeRequest{
		Package:       strVal(cfg, "package", "app"),
		BaseOS:        strVal(cfg, "baseOs", strVal(cfg, "base_os", "ubuntu-24.04")),
		BaseLabel:     strVal(cfg, "baseLabel", "release"),
		CloudProvider: strVal(cfg, "cloudProviderType", "docker"),
		Region:        region,
		AMINAme:       strVal(cfg, "amiName", ""),
	}
	var st model.BakeStatus
	if err := s.murano.DoJSON(ctx, http.MethodPost, "/api/v1/"+region+"/bake", req, &st); err != nil {
		return nil, model.StatusTerminal, fmt.Errorf("murano bake failed: %w", err)
	}
	out := map[string]any{
		"bakeId":    st.ID,
		"imageName": st.ImageName,
		"ami":       st.AMI,
		"artifact":  st.Artifact,
	}
	return out, model.StatusSucceeded, nil
}

func (s *Server) runBakeManifestStage(ctx context.Context, exec model.Execution, cfg map[string]any) (map[string]any, model.ExecutionStatus, error) {
	renderer := strVal(cfg, "templateRenderer", "HELM3")
	req := model.ManifestBakeRequest{
		TemplateRenderer: renderer,
		OutputName:       strVal(cfg, "outputName", "app-manifest"),
		Namespace:        strVal(cfg, "namespace", "default"),
		RawTemplate:      strVal(cfg, "rawTemplate", ""),
		ChartPath:        strVal(cfg, "chartPath", ""),
		ChartName:        strVal(cfg, "chartName", ""),
		ChartVersion:     strVal(cfg, "chartVersion", ""),
		RepoURL:          strVal(cfg, "repoUrl", ""),
		ValuesYAML:       strVal(cfg, "valuesYaml", ""),
	}
	if ov, ok := cfg["overrides"].(map[string]any); ok {
		req.Overrides = ov
	}
	resolveBakeManifestArtifacts(exec, cfg, &req)
	if rawFiles, ok := cfg["files"].(map[string]any); ok {
		req.Files = make(map[string]string, len(rawFiles))
		for k, v := range rawFiles {
			req.Files[k] = fmt.Sprintf("%v", v)
		}
	}
	var art model.Artifact
	if err := s.murano.DoJSON(ctx, http.MethodPost, "/api/v2/manifest/bake/"+renderer, req, &art); err != nil {
		return nil, model.StatusTerminal, fmt.Errorf("murano bakeManifest failed: %w", err)
	}
	return map[string]any{
		"artifacts": []model.Artifact{art},
		"artifact":  art,
	}, model.StatusSucceeded, nil
}

func (s *Server) runVaporettoOp(ctx context.Context, exec model.Execution, opType string, cfg map[string]any) (map[string]any, model.ExecutionStatus, error) {
	return s.runVaporettoOpWithStage(ctx, exec, "", opType, cfg)
}

func (s *Server) runVaporettoOpWithStage(ctx context.Context, exec model.Execution, stageID, opType string, cfg map[string]any) (map[string]any, model.ExecutionStatus, error) {
	if opType == "deployManifest" {
		cfg = applyDeployManifestArtifacts(exec, cfg)
	}
	payload := make(map[string]any, len(cfg)+1)
	for k, v := range cfg {
		payload[k] = v
	}
	if _, ok := payload["application"]; !ok {
		payload["application"] = exec.Application
	}

	// Support the deploy stage `clusters` array (deploying multiple clusters in one stage).
	var ops []map[string]map[string]any
	if opType == "createServerGroup" {
		if clusters, ok := cfg["clusters"].([]any); ok && len(clusters) > 0 {
			for _, cl := range clusters {
				if cm, ok := cl.(map[string]any); ok {
					if _, hasApp := cm["application"]; !hasApp {
						cm["application"] = exec.Application
					}
					ops = append(ops, map[string]map[string]any{"createServerGroup": cm})
				}
			}
		}
	}
	if len(ops) == 0 {
		ops = []map[string]map[string]any{{opType: payload}}
	}

	cp := strVal(payload, "cloudProvider", "")
	path := "/ops"
	if cp != "" {
		path = "/" + cp + "/ops"
	}

	s.appendStageLog(exec.ID, stageID, "INFO", fmt.Sprintf("Submitting Vaporetto operation %s to %s", opType, path), "")
	var resp struct {
		ID   string              `json:"id"`
		Task model.VaporettoTask `json:"task"`
	}
	if err := s.vaporetto.DoJSON(ctx, http.MethodPost, path, ops, &resp); err != nil {
		s.appendStageLog(exec.ID, stageID, "ERROR", fmt.Sprintf("Vaporetto %s failed: %v", opType, err), "")
		return nil, model.StatusTerminal, fmt.Errorf("vaporetto %s failed: %w", opType, err)
	}
	for _, h := range resp.Task.History {
		s.appendStageLog(exec.ID, stageID, "INFO", fmt.Sprintf("Vaporetto [%s] %s", h.Phase, h.Status), resp.ID)
	}
	if resp.Task.Status.Failed {
		s.appendStageLog(exec.ID, stageID, "ERROR", fmt.Sprintf("Vaporetto task %s failed: %s", resp.ID, resp.Task.Status.Status), resp.ID)
		return map[string]any{"vaporettoTaskId": resp.ID, "task": resp.Task}, model.StatusTerminal, fmt.Errorf("vaporetto task failed: %s", resp.Task.Status.Status)
	}
	return map[string]any{
		"vaporettoTaskId": resp.ID,
		"resultObjects":   resp.Task.ResultObjects,
		"history":         resp.Task.History,
	}, model.StatusSucceeded, nil
}

func (s *Server) runCanaryStage(ctx context.Context, exec model.Execution, cfg map[string]any) (map[string]any, model.ExecutionStatus, error) {
	canaryCfg, _ := cfg["canaryConfig"].(map[string]any)
	req := model.CanaryExecutionRequest{
		Application:    exec.Application,
		CanaryConfigID: strVal(cfg, "canaryConfigId", strVal(canaryCfg, "canaryConfigId", "")),
		Thresholds: model.CanaryThresholds{
			Pass:     floatVal(cfg, "passThreshold", 75),
			Marginal: floatVal(cfg, "marginalThreshold", 50),
		},
	}
	if sc, ok := canaryCfg["scoreThresholds"].(map[string]any); ok {
		req.Thresholds.Pass = floatVal(sc, "pass", req.Thresholds.Pass)
		req.Thresholds.Marginal = floatVal(sc, "marginal", req.Thresholds.Marginal)
	}
	if rawInline, ok := cfg["inlineMetrics"]; ok {
		b, _ := json.Marshal(rawInline)
		_ = json.Unmarshal(b, &req.InlineMetrics)
	}
	if rawConfigObj, ok := cfg["inlineCanaryConfig"]; ok {
		b, _ := json.Marshal(rawConfigObj)
		var cc model.CanaryConfig
		if json.Unmarshal(b, &cc) == nil {
			req.CanaryConfig = &cc
		}
	}

	var resp struct {
		CanaryExecutionID string                        `json:"canaryExecutionId"`
		Execution         model.CanaryExecutionResponse `json:"execution"`
	}
	if err := s.vedetta.DoJSON(ctx, http.MethodPost, "/canary", req, &resp); err != nil {
		return nil, model.StatusTerminal, fmt.Errorf("vedetta canary failed: %w", err)
	}
	out := map[string]any{
		"canaryExecutionId": resp.CanaryExecutionID,
		"canaryResult":      resp.Execution.Result,
	}
	if resp.Execution.Result != nil {
		out["canaryScore"] = resp.Execution.Result.JudgeResult.Score.Score
		out["classification"] = resp.Execution.Result.Classification
		if resp.Execution.Result.Classification == "Fail" {
			return out, model.StatusTerminal, fmt.Errorf("canary analysis failed: %s", resp.Execution.Result.ClassificationReason)
		}
	}
	return out, model.StatusSucceeded, nil
}

func (s *Server) runBuildStage(ctx context.Context, cfg map[string]any) (map[string]any, model.ExecutionStatus, error) {
	master := strVal(cfg, "master", "gondolier-ci")
	job := strVal(cfg, "job", "build")
	params, _ := cfg["parameters"].(map[string]any)

	var build model.Build
	if err := s.arsenale.DoJSON(ctx, http.MethodPost, "/masters/"+master+"/jobs/"+job, params, &build); err != nil {
		return nil, model.StatusTerminal, fmt.Errorf("arsenale build failed: %w", err)
	}
	out := map[string]any{
		"buildInfo": build,
		"artifacts": build.Artifacts,
	}
	if build.Result != "SUCCESS" {
		return out, model.StatusTerminal, fmt.Errorf("build %s/%s #%d ended with %s", master, job, build.Number, build.Result)
	}
	return out, model.StatusSucceeded, nil
}

func (s *Server) runChildPipelineStage(ctx context.Context, cfg map[string]any) (map[string]any, model.ExecutionStatus, error) {
	app := strVal(cfg, "application", "")
	pipeID := strVal(cfg, "pipeline", "")
	if app == "" || pipeID == "" {
		return nil, model.StatusTerminal, fmt.Errorf("pipeline stage requires application and pipeline")
	}
	var pipe model.Pipeline
	if err := s.archivio.DoJSON(ctx, http.MethodGet, "/pipelines/"+app+"/"+pipeID, nil, &pipe); err != nil {
		return nil, model.StatusTerminal, fmt.Errorf("child pipeline lookup failed: %w", err)
	}
	params, _ := cfg["pipelineParameters"].(map[string]any)
	childExec := s.startPipelineExecution(pipe, model.Trigger{
		Type:       "pipeline",
		Parameters: params,
	}, "doge")

	// Poll child pipeline until completion
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil, model.StatusCanceled, ctx.Err()
		case <-ticker.C:
			cur, ok := s.executions.Get(childExec.ID)
			if !ok {
				return nil, model.StatusTerminal, fmt.Errorf("child execution disappeared")
			}
			if cur.Status.IsComplete() {
				out := map[string]any{
					"executionId": cur.ID,
					"status":      cur.Status,
				}
				if cur.Status != model.StatusSucceeded {
					return out, model.StatusTerminal, fmt.Errorf("child pipeline %s ended with %s", pipe.Name, cur.Status)
				}
				return out, model.StatusSucceeded, nil
			}
		}
	}
}

func buildExprContext(exec model.Execution) map[string]any {
	stagesMap := make(map[string]any, len(exec.Stages)*2)
	for _, st := range exec.Stages {
		entry := map[string]any{
			"id":      st.ID,
			"refId":   st.RefID,
			"name":    st.Name,
			"type":    st.Type,
			"status":  string(st.Status),
			"context": st.Context,
			"outputs": st.Outputs,
		}
		stagesMap[st.Name] = entry
		stagesMap[st.RefID] = entry
	}
	params := exec.Trigger.Parameters
	if params == nil {
		params = map[string]any{}
	}
	var artMaps []any
	for _, a := range exec.Trigger.Artifacts {
		artMaps = append(artMaps, map[string]any{
			"type":      a.Type,
			"name":      a.Name,
			"version":   a.Version,
			"reference": a.Reference,
			"location":  a.Location,
		})
	}
	ref := ""
	if len(exec.Trigger.Artifacts) > 0 {
		ref = exec.Trigger.Artifacts[0].Reference
	} else if r, ok := exec.Trigger.Payload["reference"].(string); ok {
		ref = r
	}

	eaLookup := map[string]any{}
	for id, a := range exec.ResolvedExpectedArtifacts {
		eaLookup[id] = artifactToMap(a)
	}
	if rawEA, ok := exec.Context["_expectedArtifacts"].(map[string]any); ok {
		for k, v := range rawEA {
			eaLookup[k] = v
		}
	}
	tplVars := exec.TemplateVariables
	if tplVars == nil {
		tplVars = map[string]any{}
	}

	ctx := map[string]any{
		"execution": map[string]any{
			"id":             exec.ID,
			"application":    exec.Application,
			"name":           exec.Name,
			"status":         string(exec.Status),
			"rolledBack":     exec.RolledBack,
			"rollbackReason": exec.RollbackReason,
		},
		"deployedServerGroups": []any{},
		"previousVersion":      "",
		"previousServerGroup":  "",
		"deployedVersion":      "",
		"parameters":           params,
		"templateVariables":    tplVars,
		"expectedArtifacts":    eaLookup,
		"trigger": map[string]any{
			"type":       exec.Trigger.Type,
			"source":     exec.Trigger.Source,
			"project":    exec.Trigger.Project,
			"slug":       exec.Trigger.Slug,
			"branch":     exec.Trigger.Branch,
			"hash":       exec.Trigger.Hash,
			"author":     exec.Trigger.Author,
			"eventType":  exec.Trigger.EventType,
			"user":       exec.Trigger.User,
			"tag":        exec.Trigger.Tag,
			"repository": exec.Trigger.Repository,
			"reference":  ref,
			"artifacts":  artMaps,
			"parameters": params,
			"buildInfo":  exec.Trigger.BuildInfo,
			"payload":    exec.Trigger.Payload,
		},
		"stages": stagesMap,
	}
	for k, v := range exec.Context {
		ctx[k] = v
	}
	return ctx
}

func (s *Server) emitCampanileEvent(exec model.Execution, eventType string) {
	if s.campanile.BaseURL == "" {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.campanile.DoJSON(ctx, http.MethodPost, "/", model.Event{
			Details: model.EventDetails{
				Source:      "doge",
				Type:        eventType,
				Created:     model.NowMillis(),
				Application: exec.Application,
			},
			Content: map[string]any{
				"executionId":      exec.ID,
				"pipelineConfigId": exec.PipelineConfigID,
				"application":      exec.Application,
				"name":             exec.Name,
				"status":           string(exec.Status),
				"rolledBack":       exec.RolledBack,
				"rollbackReason":   exec.RollbackReason,
				"notifications":    exec.Notifications,
			},
		}, nil)
	}()
}

func strVal(m map[string]any, key, def string) string {
	if m == nil {
		return def
	}
	if v, ok := m[key].(string); ok && v != "" {
		return v
	}
	return def
}

func floatVal(m map[string]any, key string, def float64) float64 {
	if m == nil {
		return def
	}
	switch x := m[key].(type) {
	case float64:
		return x
	case int:
		return float64(x)
	case int64:
		return float64(x)
	default:
		return def
	}
}

func int64Val(m map[string]any, key string, def int64) int64 {
	if m == nil {
		return def
	}
	switch x := m[key].(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case float64:
		return int64(x)
	default:
		return def
	}
}

// ResetDownstream resets a target stage and all downstream dependent stages back to NOT_STARTED for restart.
func resetDownstream(stages []model.StageExecution, targetRefID string) {
	toReset := map[string]bool{targetRefID: true}
	changed := true
	for changed {
		changed = false
		for _, st := range stages {
			if toReset[st.RefID] {
				continue
			}
			for _, req := range st.RequisiteStageRefIds {
				if toReset[req] {
					toReset[st.RefID] = true
					changed = true
					break
				}
			}
		}
	}
	for i := range stages {
		if toReset[stages[i].RefID] {
			stages[i].Status = model.StatusNotStarted
			stages[i].StartTime = 0
			stages[i].EndTime = 0
			stages[i].Error = ""
			delete(stages[i].Context, "judgmentStatus")
			delete(stages[i].Context, "judgmentInput")
		}
	}
}

func (s *Server) watchAndRenewLease(ctx context.Context, execID, leaseKey string, ctrl *execControl) {
	renewEvery := s.leaseTTL / 3
	if renewEvery < 40*time.Millisecond {
		renewEvery = 40 * time.Millisecond
	}
	syncEvery := 200 * time.Millisecond
	if renewEvery < syncEvery {
		syncEvery = renewEvery
	}

	renewTicker := time.NewTicker(renewEvery)
	syncTicker := time.NewTicker(syncEvery)
	defer renewTicker.Stop()
	defer syncTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.shutdownCtx.Done():
			ctrl.evict()
			return
		case <-renewTicker.C:
			ok, err := storage.TryAcquireLease(ctx, leaseKey, s.instanceID, s.leaseTTL)
			if err == nil && !ok {
				ctrl.evict()
				return
			}
		case <-syncTicker.C:
			cur, ok := s.executions.Get(execID)
			if !ok {
				// Ignore transient storage read failures (e.g. PostgreSQL failover/restart);
				// explicit cancellations persist cur.Canceled = true.
				continue
			}
			if cur.Canceled {
				ctrl.cancel()
				return
			}
			ctrl.mu.Lock()
			if cur.Status == model.StatusPaused && !ctrl.paused {
				ctrl.paused = true
				ctrl.resumeCh = make(chan struct{})
			} else if cur.Status == model.StatusRunning && ctrl.paused {
				ctrl.paused = false
				close(ctrl.resumeCh)
			}
			ctrl.mu.Unlock()

			for _, st := range cur.Stages {
				if (st.Type == "manualJudgment" || st.Type == "deploy" || st.Type == "createServerGroup") && st.Status == model.StatusRunning {
					if js := strVal(st.Context, "judgmentStatus", ""); js != "" {
						ch := ctrl.judgmentChan(st.ID)
						select {
						case ch <- judgmentDecision{
							Status: js,
							Input:  strVal(st.Context, "judgmentInput", ""),
							User:   strVal(st.Context, "lastModifiedBy", "user"),
						}:
						default:
						}
					}
				}
			}
		}
	}
}

func ensureSlice(s []string) []string {
	if s == nil {
		return []string{}
	}
	return slices.Clone(s)
}
