package doge

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gondolier/fondamenta/model"
)

func TestStageLogsCaptureCapFilterAndSSE(t *testing.T) {
	srv, err := New(Config{})
	if err != nil {
		t.Fatalf("new doge: %v", err)
	}
	defer srv.Shutdown()

	// Subscribe to SSE /stream before starting execution.
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	sseCtx, sseCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer sseCancel()
	sseReq, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, ts.URL+"/stream", nil)
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatalf("connect sse: %v", err)
	}
	defer sseResp.Body.Close()

	gotStageLogSSE := make(chan string, 10)
	go func() {
		sc := bufio.NewScanner(sseResp.Body)
		var evName string
		for sc.Scan() {
			line := sc.Text()
			if strings.HasPrefix(line, "event:") {
				evName = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			} else if strings.HasPrefix(line, "data:") && evName == "stage.log" {
				gotStageLogSSE <- strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			}
		}
	}()

	// Wait briefly for SSE connected frame.
	time.Sleep(30 * time.Millisecond)

	pipe := model.Pipeline{
		Name:        "log-test",
		Application: "demo",
		Stages: []model.StageConfig{
			{
				RefID:  "1",
				Type:   "wait",
				Name:   "Quick Wait",
				Config: map[string]any{"waitTime": 0.01},
			},
		},
	}
	exec := srv.startPipelineExecution(pipe, model.Trigger{Type: "manual"}, "tester")
	stageID := exec.Stages[0].ID

	// Wait for execution completion.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		cur, ok := srv.executions.Get(exec.ID)
		if ok && cur.Status.IsComplete() {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Verify SSE delivered at least one stage.log event.
	select {
	case data := <-gotStageLogSSE:
		if !strings.Contains(data, exec.ID) || !strings.Contains(data, stageID) {
			t.Fatalf("unexpected stage.log SSE payload: %s", data)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for stage.log SSE event")
	}

	// Verify GET /pipelines/{id}/stages/{stageId}/logs returns captured logs.
	resp, err := http.Get(fmt.Sprintf("%s/pipelines/%s/stages/%s/logs", ts.URL, exec.ID, stageID))
	if err != nil {
		t.Fatalf("get logs: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	var body struct {
		ExecutionID string           `json:"executionId"`
		StageID     string           `json:"stageId"`
		Logs        []model.StageLog `json:"logs"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode logs: %v", err)
	}
	if len(body.Logs) < 2 {
		t.Fatalf("expected at least 2 logs (start + finish), got %d: %+v", len(body.Logs), body.Logs)
	}

	// Test cap at maxStageLogs (500) and level filtering.
	for i := 0; i < 520; i++ {
		lvl := "INFO"
		if i == 519 {
			lvl = "ERROR"
		}
		srv.appendStageLog(exec.ID, stageID, lvl, fmt.Sprintf("line-%d", i), "t1")
	}
	cur, _ := srv.executions.Get(exec.ID)
	if len(cur.Stages[0].Logs) != maxStageLogs {
		t.Fatalf("expected logs capped at %d, got %d", maxStageLogs, len(cur.Stages[0].Logs))
	}
	if cur.Stages[0].Logs[len(cur.Stages[0].Logs)-1].Message != "line-519" {
		t.Fatalf("expected latest log line-519, got %q", cur.Stages[0].Logs[len(cur.Stages[0].Logs)-1].Message)
	}

	// Filter by level=ERROR.
	respErr, err := http.Get(fmt.Sprintf("%s/pipelines/%s/stages/%s/logs?level=ERROR", ts.URL, exec.ID, stageID))
	if err != nil {
		t.Fatalf("get error logs: %v", err)
	}
	defer respErr.Body.Close()
	var errBody struct {
		Logs []model.StageLog `json:"logs"`
	}
	_ = json.NewDecoder(respErr.Body).Decode(&errBody)
	if len(errBody.Logs) != 1 || errBody.Logs[0].Level != "ERROR" {
		t.Fatalf("expected 1 ERROR log, got %+v", errBody.Logs)
	}
}
