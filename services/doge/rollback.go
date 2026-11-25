package doge

import (
	"context"
	"encoding/json"
	"fmt"

	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
)

// RollbackTarget stores persisted deployment metadata in execution.Context so automatic rollback
// works deterministically even after Doge crash recovery.
type RollbackTarget struct {
	StageID         string   `json:"stageId"`
	StageRefID      string   `json:"stageRefId"`
	StageName       string   `json:"stageName"`
	Kind            string   `json:"kind"` // "serverGroup" or "manifest"
	Application     string   `json:"application"`
	Account         string   `json:"account"`
	Region          string   `json:"region"` // region or k8s namespace
	Cluster         string   `json:"cluster"`
	CloudProvider   string   `json:"cloudProvider,omitempty"`
	DeployedName    string   `json:"deployedName"`
	PreviousName    string   `json:"previousName,omitempty"`
	DeployedVersion string   `json:"deployedVersion,omitempty"`
	PreviousVersion string   `json:"previousVersion,omitempty"`
	PreviousDesired int      `json:"previousDesired,omitempty"`
	Services        []string `json:"services,omitempty"`
	OnFailure       bool     `json:"onFailure"`
	OnCanaryFailure bool     `json:"onCanaryFailure"`
	RolledBack      bool     `json:"rolledBack,omitempty"`
}

func parseRollbackPolicy(stageCfg map[string]any, pipelineDefault bool) (onFailure, onCanaryFailure bool) {
	onFailure = pipelineDefault
	onCanaryFailure = pipelineDefault
	if rb, ok := stageCfg["rollback"].(map[string]any); ok && rb != nil {
		if _, has := rb["onFailure"]; has {
			onFailure = boolVal(rb, "onFailure", onFailure)
		}
		if _, has := rb["onCanaryFailure"]; has {
			onCanaryFailure = boolVal(rb, "onCanaryFailure", onCanaryFailure)
		}
	}
	return onFailure, onCanaryFailure
}

// recordDeploymentsInExecution persists deployed server groups / manifests and rollback targets
// into execution.Context for exprlang expressions and crash-safe automatic rollback.
func (s *Server) recordDeploymentsInExecution(
	execID string,
	stage model.StageExecution,
	stageCfg map[string]any,
	outputs map[string]any,
) {
	cur, ok := s.executions.Get(execID)
	if !ok {
		return
	}
	if cur.Context == nil {
		cur.Context = map[string]any{}
	}

	pipelineDefault := boolVal(cur.Context, "rollbackOnFailure", false)
	onFailure, onCanaryFailure := parseRollbackPolicy(stageCfg, pipelineDefault)

	targets := loadRollbackTargets(cur.Context)
	existingKeys := make(map[string]bool, len(targets))
	for _, t := range targets {
		existingKeys[t.StageID+"|"+t.Cluster+"|"+t.DeployedName] = true
	}

	var deployedExprList []any
	if prevList, ok := cur.Context["deployedServerGroups"].([]any); ok {
		deployedExprList = append(deployedExprList, prevList...)
	}

	if stage.Type == "deploy" || stage.Type == "createServerGroup" {
		if items, ok := outputs["deployedServerGroups"].([]map[string]any); ok {
			for _, item := range items {
				sgName := strVal(item, "serverGroup", "")
				if sgName == "" {
					continue
				}
				cluster := strVal(item, "cluster", "")
				key := stage.ID + "|" + cluster + "|" + sgName
				if !existingKeys[key] {
					existingKeys[key] = true
					targets = append(targets, RollbackTarget{
						StageID:         stage.ID,
						StageRefID:      stage.RefID,
						StageName:       stage.Name,
						Kind:            "serverGroup",
						Application:     strVal(item, "application", cur.Application),
						Account:         strVal(item, "account", "local-dev"),
						Region:          strVal(item, "region", "us-east-1"),
						Cluster:         cluster,
						CloudProvider:   strVal(item, "cloudProvider", "local"),
						DeployedName:    sgName,
						PreviousName:    strVal(item, "previousServerGroup", ""),
						DeployedVersion: strVal(item, "version", ""),
						PreviousVersion: strVal(item, "previousVersion", ""),
						PreviousDesired: int(floatVal(item, "previousDesired", 0)),
						OnFailure:       onFailure,
						OnCanaryFailure: onCanaryFailure,
					})
					deployedExprList = append(deployedExprList, item)
				}
				cur.Context["deployedServerGroup"] = sgName
				if v := strVal(item, "version", ""); v != "" {
					cur.Context["deployedVersion"] = v
				}
				if p := strVal(item, "previousServerGroup", ""); p != "" {
					cur.Context["previousServerGroup"] = p
				}
				if pv := strVal(item, "previousVersion", ""); pv != "" {
					cur.Context["previousVersion"] = pv
				}
			}
		}
	} else if stage.Type == "deployManifest" {
		cluster := strVal(outputs, "cluster", strVal(stageCfg, "name", cur.Application))
		deployedVer := strVal(outputs, "deployedVersion", "")
		prevVer := strVal(outputs, "previousVersion", "")
		prevManifest := strVal(outputs, "previousManifest", "")
		deployedName := ""
		if dm, ok := outputs["deployedManifests"].([]string); ok && len(dm) > 0 {
			deployedName = dm[0]
		} else if dm, ok := outputs["deployedManifests"].([]any); ok && len(dm) > 0 {
			deployedName = fmt.Sprintf("%v", dm[0])
		}
		if deployedName != "" || deployedVer != "" {
			key := stage.ID + "|" + cluster + "|" + deployedName
			if !existingKeys[key] {
				existingKeys[key] = true
				var svcs []string
				switch s := outputs["services"].(type) {
				case []string:
					svcs = s
				case []any:
					for _, x := range s {
						if str, ok := x.(string); ok {
							svcs = append(svcs, str)
						}
					}
				}
				targets = append(targets, RollbackTarget{
					StageID:         stage.ID,
					StageRefID:      stage.RefID,
					StageName:       stage.Name,
					Kind:            "manifest",
					Application:     cur.Application,
					Account:         strVal(outputs, "account", strVal(stageCfg, "account", "k8s-local")),
					Region:          strVal(outputs, "namespace", strVal(stageCfg, "namespace", "default")),
					Cluster:         cluster,
					CloudProvider:   "kubernetes",
					DeployedName:    deployedName,
					PreviousName:    prevManifest,
					DeployedVersion: deployedVer,
					PreviousVersion: prevVer,
					Services:        svcs,
					OnFailure:       onFailure,
					OnCanaryFailure: onCanaryFailure,
				})
				deployedExprList = append(deployedExprList, map[string]any{
					"serverGroup":         deployedName,
					"cluster":             cluster,
					"account":             strVal(outputs, "account", strVal(stageCfg, "account", "k8s-local")),
					"region":              strVal(outputs, "namespace", strVal(stageCfg, "namespace", "default")),
					"version":             deployedVer,
					"previousServerGroup": prevManifest,
					"previousVersion":     prevVer,
				})
			}
			if deployedVer != "" {
				cur.Context["deployedVersion"] = deployedVer
			}
			if prevVer != "" {
				cur.Context["previousVersion"] = prevVer
			}
			if prevManifest != "" {
				cur.Context["previousServerGroup"] = prevManifest
			}
		}
	}

	cur.Context["deployments"] = encodeRollbackTargets(targets)
	cur.Context["deployedServerGroups"] = deployedExprList
	s.saveExec(cur)
}

func loadRollbackTargets(execCtx map[string]any) []RollbackTarget {
	if execCtx == nil {
		return nil
	}
	raw, ok := execCtx["deployments"]
	if !ok || raw == nil {
		return nil
	}
	b, err := json.Marshal(raw)
	if err != nil {
		return nil
	}
	var out []RollbackTarget
	if err := json.Unmarshal(b, &out); err != nil {
		return nil
	}
	return out
}

func encodeRollbackTargets(targets []RollbackTarget) []any {
	b, _ := json.Marshal(targets)
	var out []any
	_ = json.Unmarshal(b, &out)
	return out
}

func detectRollbackTrigger(exec model.Execution) (triggered bool, isCanary bool, reason string, triggerStageID string, triggerRefID string) {
	if boolVal(exec.Context, "rollbackTriggered", false) {
		return true,
			boolVal(exec.Context, "rollbackIsCanary", false),
			strVal(exec.Context, "rollbackReason", "automatic rollback"),
			strVal(exec.Context, "rollbackTriggerStageId", ""),
			strVal(exec.Context, "rollbackTriggerRefId", "")
	}

	for _, st := range exec.Stages {
		if st.SyntheticStageOwner != "" {
			continue
		}
		if st.Type == "vedettaCanary" && st.Status == model.StatusTerminal {
			r := fmt.Sprintf("canary stage %q failed", st.Name)
			if st.Error != "" {
				r += ": " + st.Error
			}
			return true, true, r, st.ID, st.RefID
		}
		if st.Type == "manualJudgment" && st.Status == model.StatusStopped {
			if boolVal(st.Context, "rollbackOnStop", false) ||
				boolVal(st.Context, "rollbackTrigger", false) ||
				boolVal(st.Context, "rollbackOnFailure", false) {
				r := fmt.Sprintf("manual judgment %q triggered rollback", st.Name)
				if st.Error != "" {
					r += ": " + st.Error
				}
				return true, false, r, st.ID, st.RefID
			}
		}
		if st.Status == model.StatusTerminal {
			r := fmt.Sprintf("stage %q (%s) failed", st.Name, st.Type)
			if st.Error != "" {
				r += ": " + st.Error
			}
			return true, false, r, st.ID, st.RefID
		}
	}
	return false, false, "", "", ""
}

// runAutomaticRollback executes idempotent synthetic rollback stages for every eligible deployment
// made by the execution, persisting state in execution.Context for crash recovery.
func (s *Server) runAutomaticRollback(ctx context.Context, execID string, ctrl *execControl) (bool, string) {
	exec, ok := s.executions.Get(execID)
	if !ok {
		return false, ""
	}

	triggered, isCanary, reason, triggerStageID, triggerRefID := detectRollbackTrigger(exec)
	if !triggered {
		return false, ""
	}

	targets := loadRollbackTargets(exec.Context)
	if len(targets) == 0 {
		return false, ""
	}

	// Collect eligible target indices in reverse deployment order (LIFO).
	var eligible []int
	for i := len(targets) - 1; i >= 0; i-- {
		t := targets[i]
		if isCanary {
			if !t.OnCanaryFailure && !t.OnFailure {
				continue
			}
		} else {
			if !t.OnFailure {
				continue
			}
		}
		eligible = append(eligible, i)
	}
	if len(eligible) == 0 {
		return false, ""
	}

	// Persist rollback trigger state so crash recovery knows rollback is underway.
	if exec.Context == nil {
		exec.Context = map[string]any{}
	}
	exec.Context["rollbackTriggered"] = true
	exec.Context["rollbackIsCanary"] = isCanary
	exec.Context["rollbackReason"] = reason
	exec.Context["rollbackTriggerStageId"] = triggerStageID
	exec.Context["rollbackTriggerRefId"] = triggerRefID
	s.saveExec(exec)

	anyRolledBack := false
	for _, tIdx := range eligible {
		if ctrl.isEvicted() {
			return false, ""
		}

		exec, ok = s.executions.Get(execID)
		if !ok {
			return anyRolledBack, reason
		}
		targets = loadRollbackTargets(exec.Context)
		if tIdx >= len(targets) {
			continue
		}
		target := targets[tIdx]

		synthRefID := fmt.Sprintf("rollback-%s-%d", target.StageRefID, tIdx)

		// Check if synthetic stage already exists (e.g. crash recovery).
		stageIdx := -1
		for i, st := range exec.Stages {
			if st.RefID == synthRefID && st.SyntheticStageOwner != "" {
				stageIdx = i
				break
			}
		}
		if stageIdx >= 0 && exec.Stages[stageIdx].Status == model.StatusSucceeded {
			anyRolledBack = true
			continue
		}

		opName := "rollbackCluster"
		rbPayload := map[string]any{
			"application":       target.Application,
			"account":           target.Account,
			"region":            target.Region,
			"cluster":           target.Cluster,
			"cloudProvider":     target.CloudProvider,
			"targetServerGroup": target.PreviousName,
			"failedServerGroup": target.DeployedName,
			"restoreCapacity":   target.PreviousDesired,
			"reason":            reason,
			"triggeringStageId": triggerStageID,
		}
		if target.Kind == "manifest" {
			opName = "undoRolloutManifest"
			rbPayload = map[string]any{
				"application":       target.Application,
				"account":           target.Account,
				"namespace":         target.Region,
				"cluster":           target.Cluster,
				"targetVersion":     target.PreviousVersion,
				"failedVersion":     target.DeployedVersion,
				"services":          target.Services,
				"reason":            reason,
				"triggeringStageId": triggerStageID,
			}
		}
		rbPayload["operation"] = opName

		now := model.NowMillis()
		if stageIdx == -1 {
			reqRefs := []string{}
			if triggerRefID != "" {
				reqRefs = []string{triggerRefID}
			}
			exec.Stages = append(exec.Stages, model.StageExecution{
				ID:                   httpx.NewID(),
				RefID:                synthRefID,
				RequisiteStageRefIds: reqRefs,
				Type:                 "rollback",
				Name:                 fmt.Sprintf("Rollback %s", target.Cluster),
				Status:               model.StatusRunning,
				SyntheticStageOwner:  "STAGE_AFTER",
				ParentStageID:        target.StageID,
				StartTime:            now,
				Context:              rbPayload,
				Outputs:              map[string]any{},
			})
			stageIdx = len(exec.Stages) - 1
		} else {
			exec.Stages[stageIdx].Status = model.StatusRunning
			exec.Stages[stageIdx].StartTime = now
			exec.Stages[stageIdx].EndTime = 0
			exec.Stages[stageIdx].Error = ""
			exec.Stages[stageIdx].Context = rbPayload
		}
		s.saveExec(exec)

		outputs, st, err := s.runVaporettoOp(ctx, exec, opName, rbPayload)
		if ctrl.isEvicted() {
			return false, ""
		}

		exec, ok = s.executions.Get(execID)
		if !ok {
			return anyRolledBack, reason
		}
		endTime := model.NowMillis()
		if stageIdx < len(exec.Stages) {
			se := &exec.Stages[stageIdx]
			if err != nil {
				se.Status = model.StatusTerminal
				se.Error = err.Error()
			} else {
				if st == "" {
					st = model.StatusSucceeded
				}
				se.Status = st
				anyRolledBack = true
			}
			se.EndTime = endTime
			if se.Outputs == nil {
				se.Outputs = map[string]any{}
			}
			for k, v := range outputs {
				se.Outputs[k] = v
			}
			se.Outputs["operation"] = opName
			se.Outputs["rollbackReason"] = reason
			se.Tasks = append(se.Tasks, model.TaskExecution{
				ID:        httpx.NewID()[:8],
				Name:      opName,
				Status:    se.Status,
				StartTime: se.StartTime,
				EndTime:   se.EndTime,
				Message:   se.Error,
			})
		}

		if err == nil {
			targets = loadRollbackTargets(exec.Context)
			if tIdx < len(targets) {
				targets[tIdx].RolledBack = true
				exec.Context["deployments"] = encodeRollbackTargets(targets)
			}
		}
		s.saveExec(exec)
	}

	return anyRolledBack, reason
}
