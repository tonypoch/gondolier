package doge

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"gondolier/fondamenta/model"
)

func waitForExecDone(t *testing.T, s *Server, id string) model.Execution {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if ex, ok := s.executions.Get(id); ok && ex.Status.IsComplete() {
			return ex
		}
		time.Sleep(15 * time.Millisecond)
	}
	ex, _ := s.executions.Get(id)
	t.Fatalf("execution %s did not complete (status=%s)", id, ex.Status)
	return ex
}

func TestExpectedArtifactBindingRulesAndRequiredFailure(t *testing.T) {
	srv, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}

	pipe := model.Pipeline{
		ID:          "pipe-art-1",
		Name:        "Artifact Pipeline",
		Application: "demo",
		ExpectedArtifacts: []model.ExpectedArtifact{
			{
				ID:          "docker-image",
				DisplayName: "app-image",
				MatchArtifact: model.Artifact{
					Type: "docker/image",
					Name: "registry.local/demo.*",
				},
				UsePriorArtifact: true,
				Required:         true,
			},
			{
				ID:          "config-art",
				DisplayName: "default-cfg",
				MatchArtifact: model.Artifact{
					Type: "file/object",
					Name: "config.yaml",
				},
				UseDefaultArtifact: true,
				DefaultArtifact: &model.Artifact{
					Type:      "file/object",
					Name:      "config.yaml",
					Reference: "s3://bucket/default-config.yaml",
				},
				Required: true,
			},
		},
		Stages: []model.StageConfig{
			{
				RefID: "1",
				Type:  "evaluateVariables",
				Name:  "Capture",
				Config: map[string]any{
					"variables": []any{
						map[string]any{"key": "imgRef", "value": "${ #artifact('docker-image').reference }"},
						map[string]any{"key": "cfgRef", "value": "${ #artifact('default-cfg').reference }"},
					},
				},
			},
		},
	}

	// 1. Missing required docker-image (no prior, no default) -> execution immediately TERMINAL with clear error
	failExec := srv.startPipelineExecution(pipe, model.Trigger{Type: "manual"}, "tester")
	if failExec.Status != model.StatusTerminal {
		t.Fatalf("expected TERMINAL for unresolved required artifact, got %s", failExec.Status)
	}
	if !strings.Contains(failExec.Error, "app-image") {
		t.Fatalf("expected clear error mentioning artifact name, got %q", failExec.Error)
	}

	// 2. Match incoming trigger artifact + default fallback for second artifact -> SUCCEEDED
	ex1 := srv.startPipelineExecution(pipe, model.Trigger{
		Type: "docker",
		Artifacts: []model.Artifact{
			{Type: "docker/image", Name: "registry.local/demo-svc", Version: "v1.2.3", Reference: "registry.local/demo-svc:v1.2.3"},
		},
	}, "tester")
	ex1 = waitForExecDone(t, srv, ex1.ID)
	if ex1.Status != model.StatusSucceeded {
		t.Fatalf("expected SUCCEEDED, got %s (err=%s)", ex1.Status, ex1.Error)
	}
	if ex1.Context["imgRef"] != "registry.local/demo-svc:v1.2.3" {
		t.Fatalf("expected #artifact('docker-image').reference bound, got %v", ex1.Context["imgRef"])
	}
	if ex1.Context["cfgRef"] != "s3://bucket/default-config.yaml" {
		t.Fatalf("expected default artifact bound, got %v", ex1.Context["cfgRef"])
	}

	// 3. Subsequent execution with no trigger artifacts uses prior execution artifact (usePriorArtifact=true)
	ex2 := srv.startPipelineExecution(pipe, model.Trigger{Type: "manual"}, "tester")
	ex2 = waitForExecDone(t, srv, ex2.ID)
	if ex2.Status != model.StatusSucceeded {
		t.Fatalf("expected SUCCEEDED using prior artifact, got %s (err=%s)", ex2.Status, ex2.Error)
	}
	if ex2.Context["imgRef"] != "registry.local/demo-svc:v1.2.3" {
		t.Fatalf("expected prior execution artifact reused, got %v", ex2.Context["imgRef"])
	}
}

func TestDeployManifestAndBakeManifestExpectedArtifactId(t *testing.T) {
	var (
		mu             sync.Mutex
		deployedImages []string
		bakedOverrides map[string]any
		bakedInputs    []model.Artifact
	)

	fakeVaporetto := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var ops []map[string]map[string]any
		_ = json.NewDecoder(r.Body).Decode(&ops)
		mu.Lock()
		for _, op := range ops {
			if dm, ok := op["deployManifest"]; ok {
				if manifests, ok := dm["manifests"].([]any); ok && len(manifests) > 0 {
					m0 := manifests[0].(map[string]any)
					spec := m0["spec"].(map[string]any)
					tmpl := spec["template"].(map[string]any)
					pspec := tmpl["spec"].(map[string]any)
					c0 := pspec["containers"].([]any)[0].(map[string]any)
					deployedImages = append(deployedImages, c0["image"].(string))
				}
			}
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"task-1","task":{"id":"task-1","status":{"completed":true,"failed":false,"status":"SUCCEEDED"}}}`))
	}))
	defer fakeVaporetto.Close()

	fakeMurano := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req model.ManifestBakeRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		bakedOverrides = req.Overrides
		bakedInputs = req.InputArtifacts
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(model.Artifact{Type: "embedded/base64", Name: req.OutputName, Reference: "e30="})
	}))
	defer fakeMurano.Close()

	srv, err := New(Config{VaporettoURL: fakeVaporetto.URL, MuranoURL: fakeMurano.URL})
	if err != nil {
		t.Fatal(err)
	}

	pipe := model.Pipeline{
		ID:          "pipe-stages",
		Name:        "BakeAndDeploy",
		Application: "checkout",
		ExpectedArtifacts: []model.ExpectedArtifact{
			{
				ID:            "img-art",
				MatchArtifact: model.Artifact{Type: "docker/image", Name: "reg/checkout"},
				Required:      true,
			},
		},
		Stages: []model.StageConfig{
			{
				RefID: "1",
				Type:  "bakeManifest",
				Name:  "Bake",
				Config: map[string]any{
					"templateRenderer":   "HELM3",
					"outputName":         "checkout",
					"expectedArtifactId": "img-art",
				},
			},
			{
				RefID:                "2",
				RequisiteStageRefIds: []string{"1"},
				Type:                 "deployManifest",
				Name:                 "Deploy",
				Config: map[string]any{
					"expectedArtifactId": "img-art",
					"manifests": []any{
						map[string]any{
							"apiVersion": "apps/v1",
							"kind":       "Deployment",
							"metadata":   map[string]any{"name": "checkout"},
							"spec": map[string]any{
								"template": map[string]any{
									"spec": map[string]any{
										"containers": []any{
											map[string]any{"name": "checkout", "image": "reg/checkout:old"},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}

	ex := srv.startPipelineExecution(pipe, model.Trigger{
		Type: "docker",
		Artifacts: []model.Artifact{
			{Type: "docker/image", Name: "reg/checkout", Version: "v9", Reference: "reg/checkout:v9"},
		},
	}, "tester")
	ex = waitForExecDone(t, srv, ex.ID)
	if ex.Status != model.StatusSucceeded {
		t.Fatalf("expected SUCCEEDED, got %s (stages=%+v)", ex.Status, ex.Stages)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(bakedInputs) != 1 || bakedInputs[0].Reference != "reg/checkout:v9" || bakedOverrides["image"] != "reg/checkout:v9" {
		t.Fatalf("expected bakeManifest to receive expectedArtifactId input, inputs=%+v overrides=%+v", bakedInputs, bakedOverrides)
	}
	if len(deployedImages) != 1 || deployedImages[0] != "reg/checkout:v9" {
		t.Fatalf("expected deployManifest image substituted to reg/checkout:v9, got %v", deployedImages)
	}
}
