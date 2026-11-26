package doge

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
	"gondolier/fondamenta/secretscrub"
)

const maxStageLogs = 500

func (s *Server) registerStageLogRoutes() {
	s.mux.HandleFunc("GET /pipelines/{id}/stages/{stageId}/logs", s.handleGetStageLogs)
}

// appendStageLog appends a capped log entry to a stage, persists the execution, and publishes on SSE.
func (s *Server) appendStageLog(execID, stageID, level, message, taskID string) {
	if execID == "" || stageID == "" || message == "" {
		return
	}
	lvl := strings.ToUpper(strings.TrimSpace(level))
	if lvl == "" {
		lvl = "INFO"
	}
	entry := model.StageLog{
		Timestamp: model.NowMillis(),
		Level:     lvl,
		Message:   secretscrub.Scrub(message),
		TaskID:    taskID,
	}

	s.logMu.Lock()
	ex, ok := s.executions.Get(execID)
	if !ok {
		s.logMu.Unlock()
		return
	}
	resolvedID := ""
	resolvedRef := ""
	for i := range ex.Stages {
		if ex.Stages[i].ID == stageID || ex.Stages[i].RefID == stageID {
			ex.Stages[i].Logs = append(ex.Stages[i].Logs, entry)
			if len(ex.Stages[i].Logs) > maxStageLogs {
				ex.Stages[i].Logs = ex.Stages[i].Logs[len(ex.Stages[i].Logs)-maxStageLogs:]
			}
			resolvedID = ex.Stages[i].ID
			resolvedRef = ex.Stages[i].RefID
			break
		}
	}
	if resolvedID == "" {
		s.logMu.Unlock()
		return
	}
	_ = s.executions.PutNoHistory(ex.ID, ex)
	s.logMu.Unlock()

	s.events.Publish("stage.log", map[string]any{
		"executionId": execID,
		"stageId":     resolvedID,
		"refId":       resolvedRef,
		"timestamp":   entry.Timestamp,
		"level":       entry.Level,
		"message":     entry.Message,
		"taskId":      entry.TaskID,
	})
}

func (s *Server) handleGetStageLogs(w http.ResponseWriter, r *http.Request) {
	execID := r.PathValue("id")
	stageID := r.PathValue("stageId")
	ex, ok := s.executions.Get(execID)
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "execution not found")
		return
	}

	var target *model.StageExecution
	for i := range ex.Stages {
		if ex.Stages[i].ID == stageID || ex.Stages[i].RefID == stageID {
			target = &ex.Stages[i]
			break
		}
	}
	if target == nil {
		httpx.WriteError(w, http.StatusNotFound, "stage not found")
		return
	}

	levelFilter := strings.ToUpper(strings.TrimSpace(r.URL.Query().Get("level")))
	var sinceTs int64
	if rawSince := r.URL.Query().Get("since"); rawSince != "" {
		sinceTs, _ = strconv.ParseInt(rawSince, 10, 64)
	}

	out := make([]model.StageLog, 0, len(target.Logs))
	for _, entry := range target.Logs {
		if levelFilter != "" && levelFilter != "ALL" && !strings.EqualFold(entry.Level, levelFilter) {
			continue
		}
		if sinceTs > 0 && entry.Timestamp <= sinceTs {
			continue
		}
		out = append(out, entry)
	}

	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"executionId": ex.ID,
		"stageId":     target.ID,
		"refId":       target.RefID,
		"stageName":   target.Name,
		"status":      target.Status,
		"logs":        out,
	})
}

func (s *Server) emitStageEvent(exec model.Execution, stage model.StageExecution, eventType string) {
	if s.campanile.BaseURL == "" {
		return
	}
	instructions := strVal(stage.Context, "instructions", "")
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
				"stageId":          stage.ID,
				"stageName":        stage.Name,
				"stageType":        stage.Type,
				"status":           string(stage.Status),
				"instructions":     instructions,
				"error":            stage.Error,
				"notifications":    exec.Notifications,
			},
		}, nil)
	}()
}

func summarizeOutputs(outputs map[string]any) string {
	if len(outputs) == 0 {
		return ""
	}
	keys := make([]string, 0, len(outputs))
	for k := range outputs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return fmt.Sprintf("outputs=[%s]", strings.Join(keys, ", "))
}
