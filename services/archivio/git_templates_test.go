package archivio

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"gondolier/fondamenta/model"
)

func TestPipelineAsCodeGitHubSyncAndManagedConflict(t *testing.T) {
	t.Setenv("GONDOLIER_EGRESS_ALLOW_CIDRS", "127.0.0.0/8,::1/128")
	t.Setenv("GONDOLIER_GIT_TOKEN_TEST_GH", "ghp_test_token")

	var mu sync.Mutex
	files := map[string]string{
		"deploy.json": `{"name":"Deploy Prod","stages":[{"refId":"1","type":"wait","name":"Wait","config":{"waitTime":0}}]}`,
		"canary.json": `{"name":"Canary Check","stages":[{"refId":"1","type":"wait","name":"Wait","config":{"waitTime":0}}]}`,
	}

	fakeGH := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer ghp_test_token" {
			http.Error(w, "missing token", http.StatusUnauthorized)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		var entries []map[string]any
		for name, content := range files {
			entries = append(entries, map[string]any{
				"name":     name,
				"path":     ".gondolier/pipelines/" + name,
				"type":     "file",
				"sha":      "sha-" + name,
				"encoding": "base64",
				"content":  base64.StdEncoding.EncodeToString([]byte(content)),
			})
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(entries)
	}))
	defer fakeGH.Close()

	srv, err := New("")
	if err != nil {
		t.Fatal(err)
	}

	// Register pipeline repo
	repoReq, _ := json.Marshal(model.PipelineRepository{
		Application: "billing",
		Provider:    "github",
		Slug:        "acme/billing",
		Branch:      "main",
		TokenRef:    "TEST_GH",
		APIBaseURL:  fakeGH.URL,
	})
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/pipelineRepos", bytes.NewReader(repoReq)))
	if rec.Code != http.StatusOK {
		t.Fatalf("save repo failed: %d %s", rec.Code, rec.Body.String())
	}
	var savedRepo model.PipelineRepository
	_ = json.Unmarshal(rec.Body.Bytes(), &savedRepo)

	// 1. First sync imports both pipelines as managedBy: "git"
	syncRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(syncRec, httptest.NewRequest(http.MethodPost, "/pipelineRepos/"+savedRepo.ID+"/sync", strings.NewReader(`{"commit":"commit-111"}`)))
	if syncRec.Code != http.StatusOK {
		t.Fatalf("sync failed: %d %s", syncRec.Code, syncRec.Body.String())
	}

	listRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(listRec, httptest.NewRequest(http.MethodGet, "/pipelines/billing", nil))
	var pipes []model.Pipeline
	_ = json.Unmarshal(listRec.Body.Bytes(), &pipes)
	if len(pipes) != 2 {
		t.Fatalf("expected 2 synced pipelines, got %d", len(pipes))
	}
	for _, p := range pipes {
		if p.ManagedBy != "git" || p.SourceCommit != "commit-111" || p.Disabled {
			t.Fatalf("unexpected synced pipeline: %+v", p)
		}
	}

	// 2. Manual edit of git-managed pipeline -> 409 Conflict
	editBody, _ := json.Marshal(model.Pipeline{Application: "billing", Name: "Deploy Prod", Description: "manual"})
	editRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(editRec, httptest.NewRequest(http.MethodPost, "/pipelines", bytes.NewReader(editBody)))
	if editRec.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict for manual edit of git-managed pipeline, got %d", editRec.Code)
	}

	// 3. Manual edit with ?force=true -> 200 OK
	forceRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(forceRec, httptest.NewRequest(http.MethodPost, "/pipelines?force=true", bytes.NewReader(editBody)))
	if forceRec.Code != http.StatusOK {
		t.Fatalf("expected 200 with ?force=true, got %d: %s", forceRec.Code, forceRec.Body.String())
	}

	// 4. Remove canary.json from repo and re-sync -> Canary Check becomes disabled
	mu.Lock()
	delete(files, "canary.json")
	mu.Unlock()
	syncRec2 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(syncRec2, httptest.NewRequest(http.MethodPost, "/pipelineRepos/"+savedRepo.ID+"/sync", strings.NewReader(`{"commit":"commit-222"}`)))
	if syncRec2.Code != http.StatusOK {
		t.Fatalf("second sync failed: %d %s", syncRec2.Code, syncRec2.Body.String())
	}

	getRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(getRec, httptest.NewRequest(http.MethodGet, "/pipelines/billing/Canary%20Check", nil))
	var canary model.Pipeline
	_ = json.Unmarshal(getRec.Body.Bytes(), &canary)
	if !canary.Disabled {
		t.Fatalf("expected removed pipeline to be disabled, got %+v", canary)
	}
}

func TestPipelineAsCodeGitLabSync(t *testing.T) {
	t.Setenv("GONDOLIER_EGRESS_ALLOW_CIDRS", "127.0.0.0/8,::1/128")
	t.Setenv("GONDOLIER_GIT_TOKEN_TEST_GL", "glpat-xyz")

	fakeGL := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("PRIVATE-TOKEN") != "glpat-xyz" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if strings.Contains(r.URL.Path, "/repository/tree") {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[{"id":"glblob1","name":"release.json","type":"blob","path":".gondolier/pipelines/release.json"}]`))
			return
		}
		if strings.Contains(r.URL.Path, "/repository/files/") {
			_, _ = w.Write([]byte(`{"name":"GitLab Release","stages":[{"refId":"1","type":"wait","name":"Pause"}]}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer fakeGL.Close()

	srv, err := New("")
	if err != nil {
		t.Fatal(err)
	}

	repoBody, _ := json.Marshal(model.PipelineRepository{
		Application: "orders",
		Provider:    "gitlab",
		Slug:        "group/orders",
		TokenRef:    "TEST_GL",
		APIBaseURL:  fakeGL.URL,
	})
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/pipelineRepos", bytes.NewReader(repoBody)))
	var repo model.PipelineRepository
	_ = json.Unmarshal(rec.Body.Bytes(), &repo)

	syncRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(syncRec, httptest.NewRequest(http.MethodPost, "/pipelineRepos/"+repo.ID+"/sync", nil))
	if syncRec.Code != http.StatusOK {
		t.Fatalf("gitlab sync failed: %d %s", syncRec.Code, syncRec.Body.String())
	}

	getRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(getRec, httptest.NewRequest(http.MethodGet, "/pipelines/orders/GitLab%20Release", nil))
	if getRec.Code != http.StatusOK {
		t.Fatalf("expected synced gitlab pipeline, got %d", getRec.Code)
	}
}

func TestPipelineTemplateCRUDAndPlan(t *testing.T) {
	srv, err := New("")
	if err != nil {
		t.Fatal(err)
	}

	tpl := model.PipelineTemplate{
		ID:      "std-k8s",
		Version: "v1",
		Variables: []model.TemplateVariable{
			{Name: "namespace", Type: "string", Required: true},
			{Name: "replicas", Type: "int", DefaultValue: 2},
		},
		Stages: []model.StageConfig{
			{
				RefID: "deploy",
				Type:  "deployManifest",
				Name:  "Deploy to ${ templateVariables.namespace }",
				Config: map[string]any{
					"namespace": "${ templateVariables.namespace }",
					"replicas":  "${ templateVariables.replicas }",
				},
			},
		},
	}
	b, _ := json.Marshal(tpl)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/pipelineTemplates", bytes.NewReader(b)))
	if rec.Code != http.StatusOK {
		t.Fatalf("save template failed: %d %s", rec.Code, rec.Body.String())
	}

	// Plan with valid variables
	planReq, _ := json.Marshal(model.Pipeline{
		Name:        "Prod Deploy",
		Application: "web",
		Type:        "templatedPipeline",
		Template:    &model.TemplateRef{ID: "std-k8s", Version: "v1"},
		Variables:   map[string]any{"namespace": "prod"},
	})
	planRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(planRec, httptest.NewRequest(http.MethodPost, "/pipelineTemplates/plan", bytes.NewReader(planReq)))
	if planRec.Code != http.StatusOK {
		t.Fatalf("plan failed: %d %s", planRec.Code, planRec.Body.String())
	}
	var plan model.TemplatePlanResult
	_ = json.Unmarshal(planRec.Body.Bytes(), &plan)
	if !plan.Valid || len(plan.Pipeline.Stages) != 1 || plan.Pipeline.Stages[0].Name != "Deploy to prod" {
		t.Fatalf("unexpected plan result: %+v", plan)
	}
}
