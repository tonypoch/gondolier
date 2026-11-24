package doge

import (
	"context"
	"log/slog"
	"time"

	"gondolier/fondamenta/metrics"
	"gondolier/fondamenta/model"
	"gondolier/fondamenta/storage"
)

// StartRecoveryLoop periodically scans shared storage for orphaned incomplete executions,
// acquires a distributed lease, and resumes them from their last completed stage.
func (s *Server) StartRecoveryLoop(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 1500 * time.Millisecond
	}
	s.RecoverExecutions(ctx)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			s.Shutdown()
			return
		case <-s.shutdownCtx.Done():
			return
		case <-ticker.C:
			s.RecoverExecutions(ctx)
		}
	}
}

// RecoverExecutions scans stored executions and resumes any unleased incomplete execution.
func (s *Server) RecoverExecutions(ctx context.Context) int {
	if s.shutdownCtx.Err() != nil || ctx.Err() != nil {
		return 0
	}
	recovered := 0
	for _, item := range s.executions.List() {
		if item.Status.IsComplete() || item.Canceled {
			continue
		}

		s.ctrlMu.Lock()
		_, localActive := s.controls[item.ID]
		s.ctrlMu.Unlock()
		if localActive {
			continue
		}

		leaseKey := "doge:exec:" + item.ID
		acquired, err := storage.TryAcquireLease(ctx, leaseKey, s.instanceID, s.leaseTTL)
		if err != nil || !acquired {
			continue
		}

		ex, ok := s.executions.Get(item.ID)
		if !ok || ex.Status.IsComplete() || ex.Canceled {
			storage.ReleaseLease(context.Background(), leaseKey, s.instanceID)
			continue
		}

		// Preserve completed stages and reset interrupted RUNNING stages so they safely re-run.
		for i := range ex.Stages {
			if ex.Stages[i].Status == model.StatusRunning {
				ex.Stages[i].Status = model.StatusNotStarted
				ex.Stages[i].EndTime = 0
				ex.Stages[i].Error = ""
			}
		}
		if ex.Status != model.StatusPaused {
			ex.Status = model.StatusRunning
		}
		s.saveExec(ex)

		execCtx, cancel := context.WithCancel(context.Background())
		ctrl := newExecControl(cancel)
		if ex.Status == model.StatusPaused {
			ctrl.paused = true
			ctrl.resumeCh = make(chan struct{})
		}

		s.ctrlMu.Lock()
		if _, dup := s.controls[ex.ID]; dup {
			s.ctrlMu.Unlock()
			cancel()
			continue
		}
		s.controls[ex.ID] = ctrl
		s.ctrlMu.Unlock()

		metrics.Default().IncCounter(
			"gondolier_doge_recovered_executions_total",
			"Total interrupted pipeline executions recovered and resumed by Doge.",
			map[string]string{"application": ex.Application},
			1,
		)
		slog.Info("recovered interrupted pipeline execution",
			"executionId", ex.ID,
			"application", ex.Application,
			"pipeline", ex.Name,
			"instance", s.instanceID,
		)
		go s.runExecution(execCtx, ex.ID, ctrl, true)
		recovered++
	}
	return recovered
}
