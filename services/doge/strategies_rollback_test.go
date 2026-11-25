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
	"gondolier/services/vaporetto"
)

func runPipelineAndWait(t *testing.T, dogeURL string, payload map[string]any) model.Execution {
	t.Helper()
	raw, _ := json.Marshal(payload)
	resp, err := http.Post(dogeURL+"/orchestrate", "application/json", bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("POST /orchestrate: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /orchestrate status %d", resp.StatusCode)
	}
	var start struct {
		ID string `json:"id"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&start)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ex := fetchExec(t, dogeURL, start.ID)
		if ex.Status.IsComplete() {
			return ex
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("execution %s did not complete in time", start.ID)
	return model.Execution{}
}

func fetchServerGroups(t *testing.T, vapURL, app string) []model.ServerGroup {
	t.Helper()
	resp, err := http.Get(vapURL + "/applications/" + app + "/serverGroups")
	if err != nil {
		t.Fatalf("GET serverGroups: %v", err)
	}
	defer resp.Body.Close()
	var sgs []model.ServerGroup
	_ = json.NewDecoder(resp.Body).Decode(&sgs)
	return sgs
}

func TestServerGroupStrategies(t *testing.T) {
	vap, err := vaporetto.New("")
	if err != nil {
		t.Fatal(err)
	}
	vapSrv := httptest.NewServer(vap.Handler())
	defer vapSrv.Close()

	dg, err := doge.New(doge.Config{VaporettoURL: vapSrv.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer dg.Shutdown()
	dgSrv := httptest.NewServer(dg.Handler())
	defer dgSrv.Close()

	// 1. Unknown strategy -> validation error (TERMINAL)
	badEx := runPipelineAndWait(t, dgSrv.URL, map[string]any{
		"application": "stratapp",
		"name":        "Bad Strategy",
		"stages": []map[string]any{
			{"refId": "1", "type": "deploy", "name": "Deploy Bad", "config": map[string]any{
				"stack": "prod", "account": "local-dev", "region": "us-east-1", "strategy": "canary-magic", "desired": 2,
			}},
		},
	})
	if badEx.Status != model.StatusTerminal {
		t.Fatalf("expected TERMINAL for unknown strategy, got %s", badEx.Status)
	}

	// 2. Red/Black with maxRemainingAsgs=2, scaleDown=true, delayBeforeDisableSec=0.05
	for i := 0; i < 3; i++ {
		ex := runPipelineAndWait(t, dgSrv.URL, map[string]any{
			"application": "rbapp",
			"name":        "RB Deploy",
			"stages": []map[string]any{
				{"refId": "1", "type": "deploy", "name": "Deploy RB", "config": map[string]any{
					"stack": "prod", "account": "local-dev", "region": "us-east-1",
					"strategy": "redblack", "desired": 2, "maxRemainingAsgs": 2,
					"scaleDown": true, "delayBeforeDisableSec": 0.02,
				}},
			},
		})
		if ex.Status != model.StatusSucceeded {
			t.Fatalf("rb deploy %d failed: %+v", i, ex.Stages)
		}
	}
	rbSGs := fetchServerGroups(t, vapSrv.URL, "rbapp")
	if len(rbSGs) != 2 {
		t.Fatalf("expected maxRemainingAsgs=2 server groups, got %d (%+v)", len(rbSGs), rbSGs)
	}
	var enabledCount, scaledDownCount int
	for _, sg := range rbSGs {
		if !sg.Disabled && sg.Capacity.Desired == 2 {
			enabledCount++
		}
		if sg.Disabled && sg.Capacity.Desired == 0 {
			scaledDownCount++
		}
	}
	if enabledCount != 1 || scaledDownCount != 1 {
		t.Fatalf("expected 1 enabled (desired=2) and 1 disabled+scaledDown (desired=0), got %+v", rbSGs)
	}

	// 3. Highlander -> destroys all older groups
	for i := 0; i < 2; i++ {
		ex := runPipelineAndWait(t, dgSrv.URL, map[string]any{
			"application": "hlapp",
			"name":        "HL Deploy",
			"stages": []map[string]any{
				{"refId": "1", "type": "deploy", "name": "Deploy HL", "config": map[string]any{
					"stack": "prod", "account": "local-dev", "region": "us-east-1", "strategy": "highlander", "desired": 2,
				}},
			},
		})
		if ex.Status != model.StatusSucceeded {
			t.Fatalf("highlander deploy %d failed: %+v", i, ex.Stages)
		}
	}
	hlSGs := fetchServerGroups(t, vapSrv.URL, "hlapp")
	if len(hlSGs) != 1 || hlSGs[0].Name != "hlapp-prod-v001" || hlSGs[0].Disabled {
		t.Fatalf("expected only hlapp-prod-v001 enabled after highlander, got %+v", hlSGs)
	}

	// 4. Rolling Red/Black with targetPercentages [25, 50, 100]
	// Seed v000 with desired=4
	runPipelineAndWait(t, dgSrv.URL, map[string]any{
		"application": "rrbapp",
		"name":        "Initial",
		"stages": []map[string]any{
			{"refId": "1", "type": "deploy", "name": "Deploy v000", "config": map[string]any{
				"stack": "prod", "account": "local-dev", "region": "us-east-1", "strategy": "none", "desired": 4,
			}},
		},
	})
	rrbEx := runPipelineAndWait(t, dgSrv.URL, map[string]any{
		"application": "rrbapp",
		"name":        "Rolling RB",
		"stages": []map[string]any{
			{"refId": "1", "type": "deploy", "name": "Deploy Rolling", "config": map[string]any{
				"stack": "prod", "account": "local-dev", "region": "us-east-1",
				"strategy": "rollingredblack", "desired": 4,
				"targetPercentages": []int{25, 50, 100},
			}},
		},
	})
	if rrbEx.Status != model.StatusSucceeded {
		t.Fatalf("rollingredblack failed: %+v", rrbEx.Stages)
	}
	steps, _ := rrbEx.Stages[0].Outputs["strategySteps"].([]any)
	if len(steps) != 3 {
		t.Fatalf("expected 3 rollingredblack steps, got %+v", rrbEx.Stages[0].Outputs)
	}
	rrbSGs := fetchServerGroups(t, vapSrv.URL, "rrbapp")
	byName := map[string]model.ServerGroup{}
	for _, sg := range rrbSGs {
		byName[sg.Name] = sg
	}
	if byName["rrbapp-prod-v001"].Disabled || byName["rrbapp-prod-v001"].Capacity.Desired != 4 {
		t.Fatalf("expected v001 enabled with desired=4, got %+v", byName["rrbapp-prod-v001"])
	}
	if !byName["rrbapp-prod-v000"].Disabled {
		t.Fatalf("expected v000 disabled after rollingredblack, got %+v", byName["rrbapp-prod-v000"])
	}

	// 5. Blue/Green with manualCutover=true: old serves until judgment approved, then atomic cutover; also test delayBeforeCleanupSec.
	runPipelineAndWait(t, dgSrv.URL, map[string]any{
		"application": "bgapp",
		"name":        "Seed v000",
		"stages": []map[string]any{
			{"refId": "1", "type": "deploy", "name": "Deploy v000", "config": map[string]any{
				"stack": "prod", "account": "local-dev", "region": "us-east-1", "strategy": "none", "desired": 2,
			}},
		},
	})
	rawBG, _ := json.Marshal(map[string]any{
		"application": "bgapp",
		"name":        "BlueGreen Manual",
		"stages": []map[string]any{
			{"refId": "1", "type": "deploy", "name": "Deploy BG", "config": map[string]any{
				"stack": "prod", "account": "local-dev", "region": "us-east-1",
				"strategy": "bluegreen", "desired": 2, "manualCutover": true, "delayBeforeCleanupSec": 0.05,
			}},
		},
	})
	resp, err := http.Post(dgSrv.URL+"/orchestrate", "application/json", bytes.NewReader(rawBG))
	if err != nil {
		t.Fatal(err)
	}
	var startBG struct {
		ID string `json:"id"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&startBG)
	resp.Body.Close()

	// Wait until v001 is created disabled while v000 is still serving.
	var bgStageID string
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		sgs := fetchServerGroups(t, vapSrv.URL, "bgapp")
		if len(sgs) == 2 {
			ex := fetchExec(t, dgSrv.URL, startBG.ID)
			bgStageID = ex.Stages[0].ID
			m := map[string]model.ServerGroup{}
			for _, sg := range sgs {
				m[sg.Name] = sg
			}
			if m["bgapp-prod-v000"].Disabled {
				t.Fatalf("expected v000 to keep serving before bluegreen cutover")
			}
			if !m["bgapp-prod-v001"].Disabled {
				t.Fatalf("expected v001 to stay disabled before bluegreen cutover")
			}
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if bgStageID == "" {
		t.Fatalf("bluegreen stage did not create v001 in time")
	}

	// Approve cutover!
	patchBody, _ := json.Marshal(map[string]any{"judgmentStatus": "continue"})
	req, _ := http.NewRequest(http.MethodPatch, dgSrv.URL+"/pipelines/"+startBG.ID+"/stages/"+bgStageID, bytes.NewReader(patchBody))
	req.Header.Set("Content-Type", "application/json")
	pResp, err := http.DefaultClient.Do(req)
	if err != nil || pResp.StatusCode != http.StatusOK {
		t.Fatalf("patch bluegreen cutover failed: %v", err)
	}
	pResp.Body.Close()

	deadline = time.Now().Add(3 * time.Second)
	var finalBG model.Execution
	for time.Now().Before(deadline) {
		finalBG = fetchExec(t, dgSrv.URL, startBG.ID)
		if finalBG.Status.IsComplete() {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if finalBG.Status != model.StatusSucceeded {
		t.Fatalf("expected bluegreen SUCCEEDED, got %s", finalBG.Status)
	}
	// delayBeforeCleanupSec=0.05 should have cleaned up v000 after cutover.
	bgSGs := fetchServerGroups(t, vapSrv.URL, "bgapp")
	if len(bgSGs) != 1 || bgSGs[0].Name != "bgapp-prod-v001" || bgSGs[0].Disabled {
		t.Fatalf("expected only bgapp-prod-v001 enabled after cleanup, got %+v", bgSGs)
	}
}

func TestAutomaticRollbackOnCanaryPreconditionAndManualJudgment(t *testing.T) {
	vap, err := vaporetto.New("")
	if err != nil {
		t.Fatal(err)
	}
	vapSrv := httptest.NewServer(vap.Handler())
	defer vapSrv.Close()

	// Fake Vedetta returning a failing canary score.
	vedettaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"canaryExecutionId": "canary-fail-1",
			"execution": model.CanaryExecutionResponse{
				Complete: true,
				Status:   "TERMINAL",
				Result: &model.CanaryResult{
					Classification:       "Fail",
					ClassificationReason: "Score 20.0 below marginal threshold 50.0",
					JudgeResult: model.CanaryJudgeResult{
						Score: model.CanaryOverallScore{Score: 20.0, Classification: "Fail"},
					},
				},
			},
		})
	}))
	defer vedettaSrv.Close()

	dg, err := doge.New(doge.Config{
		VaporettoURL: vapSrv.URL,
		VedettaURL:   vedettaSrv.URL,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dg.Shutdown()
	dgSrv := httptest.NewServer(dg.Handler())
	defer dgSrv.Close()

	// Seed v000 so there is a previous version to roll back to.
	runPipelineAndWait(t, dgSrv.URL, map[string]any{
		"application": "checkout",
		"name":        "Seed v000",
		"stages": []map[string]any{
			{"refId": "1", "type": "deploy", "name": "Deploy v000", "config": map[string]any{
				"stack": "prod", "account": "local-dev", "region": "us-east-1", "strategy": "none", "desired": 2, "image": "checkout:v1",
			}},
		},
	})

	// 1. Canary failure -> automatic rollback
	canaryEx := runPipelineAndWait(t, dgSrv.URL, map[string]any{
		"application": "checkout",
		"name":        "Deploy + Canary",
		"stages": []map[string]any{
			{
				"refId": "1", "type": "deploy", "name": "Deploy BlueGreen",
				"config": map[string]any{
					"stack": "prod", "account": "local-dev", "region": "us-east-1",
					"strategy": "bluegreen", "desired": 2, "image": "checkout:v2",
					"rollback": map[string]any{"onCanaryFailure": true},
				},
			},
			{
				"refId": "2", "requisiteStageRefIds": []string{"1"},
				"type": "vedettaCanary", "name": "Canary Check",
				"config": map[string]any{"passThreshold": 75, "marginalThreshold": 50},
			},
		},
	})
	if canaryEx.Status != model.StatusTerminal || !canaryEx.RolledBack || canaryEx.RollbackReason == "" {
		t.Fatalf("expected TERMINAL + rolledBack=true + reason, got status=%s rolledBack=%v reason=%q", canaryEx.Status, canaryEx.RolledBack, canaryEx.RollbackReason)
	}
	foundSynth := false
	for _, st := range canaryEx.Stages {
		if st.Type == "rollback" && st.SyntheticStageOwner != "" && st.Status == model.StatusSucceeded {
			foundSynth = true
		}
	}
	if !foundSynth {
		t.Fatalf("expected visible synthetic rollback stage SUCCEEDED, got stages=%+v", canaryEx.Stages)
	}
	sgs := fetchServerGroups(t, vapSrv.URL, "checkout")
	byName := map[string]model.ServerGroup{}
	for _, sg := range sgs {
		byName[sg.Name] = sg
	}
	if byName["checkout-prod-v000"].Disabled {
		t.Fatalf("expected checkout-prod-v000 restored & serving, got %+v", byName["checkout-prod-v000"])
	}
	if !byName["checkout-prod-v001"].Disabled {
		t.Fatalf("expected checkout-prod-v001 disabled after rollback, got %+v", byName["checkout-prod-v001"])
	}

	// 2. Pipeline-level rollbackOnFailure + failed checkPreconditions + exprlang deployedServerGroups/previousVersion
	preEx := runPipelineAndWait(t, dgSrv.URL, map[string]any{
		"application":       "checkout",
		"name":              "Precondition Fail Rollback",
		"rollbackOnFailure": true,
		"stages": []map[string]any{
			{
				"refId": "1", "type": "deploy", "name": "Deploy v002",
				"config": map[string]any{
					"stack": "prod", "account": "local-dev", "region": "us-east-1",
					"strategy": "redblack", "desired": 2, "maxRemainingAsgs": 5, "image": "checkout:v3",
				},
			},
			{
				"refId": "2", "requisiteStageRefIds": []string{"1"},
				"type": "evaluateVariables", "name": "Capture Context",
				"config": map[string]any{
					"variables": []map[string]any{
						{"key": "newSG", "value": "${ deployedServerGroups[0].serverGroup }"},
						{"key": "prevVer", "value": "${ previousVersion }"},
					},
				},
			},
			{
				"refId": "3", "requisiteStageRefIds": []string{"2"},
				"type": "checkPreconditions", "name": "Verify Gate",
				"config": map[string]any{
					"preconditions": []map[string]any{
						{"type": "expression", "context": map[string]any{"expression": "1 == 2"}},
					},
				},
			},
		},
	})
	if preEx.Status != model.StatusTerminal || !preEx.RolledBack {
		t.Fatalf("expected TERMINAL + rolledBack=true on precondition failure, got %+v", preEx)
	}
	if got := preEx.Stages[1].Outputs["newSG"]; got != "checkout-prod-v002" {
		t.Fatalf("expected exprlang deployedServerGroups[0].serverGroup=checkout-prod-v002, got %v", got)
	}
	if got := preEx.Stages[1].Outputs["prevVer"]; got != "v001" {
		t.Fatalf("expected exprlang previousVersion=v001, got %v", got)
	}

	// 3. Manual judgment marked as rollback-trigger (rollbackOnStop: true)
	rawMJ, _ := json.Marshal(map[string]any{
		"application":       "checkout",
		"name":              "Manual Judgment Rollback",
		"rollbackOnFailure": true,
		"stages": []map[string]any{
			{
				"refId": "1", "type": "deploy", "name": "Deploy v003",
				"config": map[string]any{
					"stack": "prod", "account": "local-dev", "region": "us-east-1",
					"strategy": "bluegreen", "desired": 2, "image": "checkout:v4",
				},
			},
			{
				"refId": "2", "requisiteStageRefIds": []string{"1"},
				"type": "manualJudgment", "name": "Verify Release",
				"config": map[string]any{"rollbackOnStop": true},
			},
		},
	})
	mjResp, err := http.Post(dgSrv.URL+"/orchestrate", "application/json", bytes.NewReader(rawMJ))
	if err != nil {
		t.Fatal(err)
	}
	var startMJ struct {
		ID string `json:"id"`
	}
	_ = json.NewDecoder(mjResp.Body).Decode(&startMJ)
	mjResp.Body.Close()

	var mjStageID string
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		ex := fetchExec(t, dgSrv.URL, startMJ.ID)
		if len(ex.Stages) >= 2 && ex.Stages[1].Status == model.StatusRunning {
			mjStageID = ex.Stages[1].ID
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if mjStageID == "" {
		t.Fatalf("manualJudgment did not enter RUNNING")
	}
	stopPatch, _ := json.Marshal(map[string]any{"judgmentStatus": "stop"})
	req, _ := http.NewRequest(http.MethodPatch, dgSrv.URL+"/pipelines/"+startMJ.ID+"/stages/"+mjStageID, bytes.NewReader(stopPatch))
	req.Header.Set("Content-Type", "application/json")
	pResp, _ := http.DefaultClient.Do(req)
	pResp.Body.Close()

	var finalMJ model.Execution
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		finalMJ = fetchExec(t, dgSrv.URL, startMJ.ID)
		if finalMJ.Status.IsComplete() {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if finalMJ.Status != model.StatusTerminal || !finalMJ.RolledBack {
		t.Fatalf("expected TERMINAL + rolledBack=true after manualJudgment stop, got %+v", finalMJ)
	}
}

func TestAutomaticRollbackCrashRecovery(t *testing.T) {
	dataDir := t.TempDir()

	vap, err := vaporetto.New("")
	if err != nil {
		t.Fatal(err)
	}
	vapSrv := httptest.NewServer(vap.Handler())
	defer vapSrv.Close()

	// Fake Vedetta fails immediately.
	vedettaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"canaryExecutionId": "canary-fail-crash",
			"execution": model.CanaryExecutionResponse{
				Complete: true,
				Status:   "TERMINAL",
				Result: &model.CanaryResult{
					Classification:       "Fail",
					ClassificationReason: "high 5xx rate",
					JudgeResult:          model.CanaryJudgeResult{Score: model.CanaryOverallScore{Score: 10, Classification: "Fail"}},
				},
			},
		})
	}))
	defer vedettaSrv.Close()

	// Seed v000 via doge1
	doge1, err := doge.New(doge.Config{DataDir: dataDir, VaporettoURL: vapSrv.URL, VedettaURL: vedettaSrv.URL})
	if err != nil {
		t.Fatal(err)
	}
	doge1.SetLeaseTTL(300 * time.Millisecond)
	srv1 := httptest.NewServer(doge1.Handler())
	defer srv1.Close()

	runPipelineAndWait(t, srv1.URL, map[string]any{
		"application": "ledger",
		"name":        "Seed v000",
		"stages": []map[string]any{
			{"refId": "1", "type": "deploy", "name": "Deploy v000", "config": map[string]any{
				"stack": "prod", "account": "local-dev", "region": "us-east-1", "strategy": "none", "desired": 2,
			}},
		},
	})

	// Pipeline: Deploy BlueGreen (with rollback.onCanaryFailure) -> ManualJudgment -> Canary (fails)
	// Crash doge1 while waiting on ManualJudgment (after Deploy already persisted rollback state into exec.Context).
	rawPipe, _ := json.Marshal(map[string]any{
		"application": "ledger",
		"name":        "Crash Resilient Rollback",
		"stages": []map[string]any{
			{
				"refId": "1", "type": "deploy", "name": "Deploy v001",
				"config": map[string]any{
					"stack": "prod", "account": "local-dev", "region": "us-east-1",
					"strategy": "bluegreen", "desired": 2,
					"rollback": map[string]any{"onCanaryFailure": true},
				},
			},
			{
				"refId": "2", "requisiteStageRefIds": []string{"1"},
				"type": "manualJudgment", "name": "Proceed to Canary",
			},
			{
				"refId": "3", "requisiteStageRefIds": []string{"2"},
				"type": "vedettaCanary", "name": "Canary Check",
				"config": map[string]any{"passThreshold": 75, "marginalThreshold": 50},
			},
		},
	})
	resp, err := http.Post(srv1.URL+"/orchestrate", "application/json", bytes.NewReader(rawPipe))
	if err != nil {
		t.Fatal(err)
	}
	var start struct {
		ID string `json:"id"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&start)
	resp.Body.Close()

	var stage2ID string
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		ex := fetchExec(t, srv1.URL, start.ID)
		if len(ex.Stages) == 3 && ex.Stages[0].Status == model.StatusSucceeded && ex.Stages[1].Status == model.StatusRunning {
			stage2ID = ex.Stages[1].ID
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if stage2ID == "" {
		t.Fatalf("pipeline did not reach stage 2 on doge1")
	}

	// Simulate doge1 crash!
	doge1.Shutdown()
	time.Sleep(40 * time.Millisecond)

	// Start doge2 on shared dataDir and recover the execution.
	doge2, err := doge.New(doge.Config{DataDir: dataDir, VaporettoURL: vapSrv.URL, VedettaURL: vedettaSrv.URL})
	if err != nil {
		t.Fatal(err)
	}
	doge2.SetLeaseTTL(300 * time.Millisecond)
	defer doge2.Shutdown()
	srv2 := httptest.NewServer(doge2.Handler())
	defer srv2.Close()

	if got := doge2.RecoverExecutions(context.Background()); got != 1 {
		t.Fatalf("expected doge2 to recover 1 execution, got %d", got)
	}

	// Wait for stage 2 to be RUNNING on doge2, then approve it so stage 3 (canary) runs and fails -> auto-rollback!
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		ex := fetchExec(t, srv2.URL, start.ID)
		if ex.Stages[1].Status == model.StatusRunning {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	approveBody, _ := json.Marshal(map[string]any{"judgmentStatus": "continue"})
	req, _ := http.NewRequest(http.MethodPatch, srv2.URL+"/pipelines/"+start.ID+"/stages/"+stage2ID, bytes.NewReader(approveBody))
	req.Header.Set("Content-Type", "application/json")
	pResp, _ := http.DefaultClient.Do(req)
	pResp.Body.Close()

	var finalExec model.Execution
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		finalExec = fetchExec(t, srv2.URL, start.ID)
		if finalExec.Status.IsComplete() {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if finalExec.Status != model.StatusTerminal || !finalExec.RolledBack {
		t.Fatalf("expected recovered execution TERMINAL + rolledBack=true, got status=%s rolledBack=%v", finalExec.Status, finalExec.RolledBack)
	}
	sgs := fetchServerGroups(t, vapSrv.URL, "ledger")
	byName := map[string]model.ServerGroup{}
	for _, sg := range sgs {
		byName[sg.Name] = sg
	}
	if byName["ledger-prod-v000"].Disabled || !byName["ledger-prod-v001"].Disabled {
		t.Fatalf("expected v000 serving and v001 disabled after crash-recovered rollback, got %+v", sgs)
	}
}

func TestManifestAutoRollbackAndExplicitUndoStage(t *testing.T) {
	vap, err := vaporetto.New("")
	if err != nil {
		t.Fatal(err)
	}
	vapSrv := httptest.NewServer(vap.Handler())
	defer vapSrv.Close()

	vedettaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"canaryExecutionId": "canary-k8s-fail",
			"execution": model.CanaryExecutionResponse{
				Complete: true,
				Status:   "TERMINAL",
				Result: &model.CanaryResult{
					Classification:       "Fail",
					ClassificationReason: "latency regression",
					JudgeResult:          model.CanaryJudgeResult{Score: model.CanaryOverallScore{Score: 15, Classification: "Fail"}},
				},
			},
		})
	}))
	defer vedettaSrv.Close()

	dg, err := doge.New(doge.Config{VaporettoURL: vapSrv.URL, VedettaURL: vedettaSrv.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer dg.Shutdown()
	dgSrv := httptest.NewServer(dg.Handler())
	defer dgSrv.Close()

	// Deploy v001
	runPipelineAndWait(t, dgSrv.URL, map[string]any{
		"application": "k8sapp",
		"name":        "K8s v001",
		"stages": []map[string]any{
			{"refId": "1", "type": "deployManifest", "name": "Deploy K8s v001", "config": map[string]any{
				"account": "k8s-local", "namespace": "prod", "name": "k8sapp", "replicas": 2,
				"trafficManagement": map[string]any{
					"enabled": true, "services": []string{"service k8sapp-svc"}, "strategy": "bluegreen",
				},
			}},
		},
	})

	// Deploy v002 + failing canary -> automatic undoRolloutManifest!
	ex := runPipelineAndWait(t, dgSrv.URL, map[string]any{
		"application": "k8sapp",
		"name":        "K8s v002 + Canary",
		"stages": []map[string]any{
			{"refId": "1", "type": "deployManifest", "name": "Deploy K8s v002", "config": map[string]any{
				"account": "k8s-local", "namespace": "prod", "name": "k8sapp", "replicas": 2,
				"trafficManagement": map[string]any{
					"enabled": true, "services": []string{"service k8sapp-svc"}, "strategy": "bluegreen",
				},
				"rollback": map[string]any{"onCanaryFailure": true},
			}},
			{"refId": "2", "requisiteStageRefIds": []string{"1"}, "type": "vedettaCanary", "name": "Canary"},
		},
	})
	if ex.Status != model.StatusTerminal || !ex.RolledBack {
		t.Fatalf("expected TERMINAL + rolledBack=true for k8s manifest rollback, got %+v", ex)
	}

	// Verify explicit undoRolloutManifest stage also works directly.
	manualUndo := runPipelineAndWait(t, dgSrv.URL, map[string]any{
		"application": "k8sapp",
		"name":        "Manual Undo",
		"stages": []map[string]any{
			{"refId": "1", "type": "undoRolloutManifest", "name": "Undo K8s Rollout", "config": map[string]any{
				"account": "k8s-local", "namespace": "prod", "cluster": "k8sapp",
				"targetVersion": "v001", "failedVersion": "v002", "services": []string{"service k8sapp-svc"},
			}},
		},
	})
	if manualUndo.Status != model.StatusSucceeded {
		t.Fatalf("expected explicit undoRolloutManifest stage SUCCEEDED, got %+v", manualUndo.Stages)
	}
}
