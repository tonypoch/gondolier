package doge_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"gondolier/fondamenta/model"
	"gondolier/services/doge"
)

func TestDogeMultiReplicaLeaseAndCrashRecovery(t *testing.T) {
	dataDir := t.TempDir()

	doge1, err := doge.New(doge.Config{DataDir: dataDir})
	if err != nil {
		t.Fatalf("doge1 init: %v", err)
	}
	doge1.SetLeaseTTL(400 * time.Millisecond)
	srv1 := httptest.NewServer(doge1.Handler())
	defer srv1.Close()

	// Start a 3-stage pipeline on doge1:
	// Stage 1 (evaluateVariables) -> Stage 2 (manualJudgment) -> Stage 3 (evaluateVariables using Stage 1 output)
	payload := map[string]any{
		"application": "payments",
		"name":        "Resilient Release",
		"stages": []map[string]any{
			{
				"refId": "1",
				"type":  "evaluateVariables",
				"name":  "Compute Tag",
				"config": map[string]any{
					"variables": []map[string]any{
						{"key": "releaseVersion", "value": "v3.2.1"},
					},
				},
			},
			{
				"refId":                "2",
				"requisiteStageRefIds": []string{"1"},
				"type":                 "manualJudgment",
				"name":                 "Approve Release",
				"config":               map[string]any{"instructions": "Verify canary"},
			},
			{
				"refId":                "3",
				"requisiteStageRefIds": []string{"2"},
				"type":                 "evaluateVariables",
				"name":                 "Finalize Release",
				"config": map[string]any{
					"variables": []map[string]any{
						{"key": "deployedTag", "value": "${ releaseVersion }"},
					},
				},
			},
		},
	}
	rawBody, _ := json.Marshal(payload)
	resp, err := http.Post(srv1.URL+"/orchestrate", "application/json", bytes.NewReader(rawBody))
	if err != nil {
		t.Fatalf("orchestrate post: %v", err)
	}
	defer resp.Body.Close()
	var startResp struct {
		ID string `json:"id"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&startResp)
	if startResp.ID == "" {
		t.Fatalf("missing execution id")
	}

	// Wait until Stage 1 is SUCCEEDED and Stage 2 is RUNNING on doge1.
	var stage2ID string
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		ex := fetchExec(t, srv1.URL, startResp.ID)
		if len(ex.Stages) == 3 && ex.Stages[0].Status == model.StatusSucceeded && ex.Stages[1].Status == model.StatusRunning {
			stage2ID = ex.Stages[1].ID
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if stage2ID == "" {
		t.Fatalf("pipeline did not reach manualJudgment stage on doge1")
	}

	// Spin up peer replica doge2 pointed at the shared dataDir.
	doge2, err := doge.New(doge.Config{DataDir: dataDir})
	if err != nil {
		t.Fatalf("doge2 init: %v", err)
	}
	doge2.SetLeaseTTL(400 * time.Millisecond)
	srv2 := httptest.NewServer(doge2.Handler())
	defer srv2.Close()
	defer doge2.Shutdown()

	// While doge1 is alive and holding the lease, doge2 MUST NOT steal the execution!
	if got := doge2.RecoverExecutions(context.Background()); got != 0 {
		t.Fatalf("expected 0 recovered executions while lease active, got %d", got)
	}

	// Simulate pod termination on doge1: Shutdown evicts in-flight goroutines without marking CANCELED.
	doge1.Shutdown()
	time.Sleep(50 * time.Millisecond)

	exMid := fetchExec(t, srv2.URL, startResp.ID)
	if exMid.Status == model.StatusCanceled {
		t.Fatalf("evicted execution must not be marked CANCELED")
	}

	// Reload a fresh replica (simulating restarted pod reading persisted disk/DB state) and recover!
	doge3, err := doge.New(doge.Config{DataDir: dataDir})
	if err != nil {
		t.Fatalf("doge3 init: %v", err)
	}
	doge3.SetLeaseTTL(400 * time.Millisecond)
	srv3 := httptest.NewServer(doge3.Handler())
	defer srv3.Close()
	defer doge3.Shutdown()

	if got := doge3.RecoverExecutions(context.Background()); got != 1 {
		t.Fatalf("expected doge3 to recover 1 execution, got %d", got)
	}

	// Wait for Stage 2 to re-enter RUNNING on doge3, while Stage 1 stays SUCCEEDED.
	deadline = time.Now().Add(3 * time.Second)
	readyForApproval := false
	for time.Now().Before(deadline) {
		ex := fetchExec(t, srv3.URL, startResp.ID)
		if ex.Stages[0].Status == model.StatusSucceeded && ex.Stages[1].Status == model.StatusRunning {
			readyForApproval = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !readyForApproval {
		t.Fatalf("recovered execution did not resume Stage 2 RUNNING")
	}

	// Approve Stage 2 and verify Stage 3 completes SUCCEEDED with Stage 1's variable preserved!
	patchBody, _ := json.Marshal(map[string]any{
		"judgmentStatus": "continue",
		"judgmentInput":  "Approved after pod recovery",
	})
	req, _ := http.NewRequest(http.MethodPatch, srv3.URL+"/pipelines/"+startResp.ID+"/stages/"+stage2ID, bytes.NewReader(patchBody))
	req.Header.Set("Content-Type", "application/json")
	pResp, err := http.DefaultClient.Do(req)
	if err != nil || pResp.StatusCode != http.StatusOK {
		t.Fatalf("patch manual judgment failed: %v", err)
	}
	_ = pResp.Body.Close()

	var finalExec model.Execution
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		finalExec = fetchExec(t, srv3.URL, startResp.ID)
		if finalExec.Status.IsComplete() {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if finalExec.Status != model.StatusSucceeded {
		t.Fatalf("expected recovered pipeline SUCCEEDED, got %s", finalExec.Status)
	}
	if got := finalExec.Stages[2].Outputs["deployedTag"]; got != "v3.2.1" {
		t.Fatalf("expected Stage 3 output deployedTag=v3.2.1 from preserved Stage 1 context, got %v", got)
	}
}

func fetchExec(t *testing.T, baseURL, id string) model.Execution {
	t.Helper()
	r, err := http.Get(baseURL + "/pipelines/" + id)
	if err != nil {
		t.Fatalf("get execution: %v", err)
	}
	defer r.Body.Close()
	var ex model.Execution
	if err := json.NewDecoder(r.Body).Decode(&ex); err != nil {
		t.Fatalf("decode execution: %v", err)
	}
	return ex
}
