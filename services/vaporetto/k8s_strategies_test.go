package vaporetto

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"gondolier/fondamenta/model"
)

type fakeK8sDep struct {
	Name          string
	Namespace     string
	Replicas      int
	ReadyReplicas int
	Labels        map[string]string
	Annotations   map[string]string
	Image         string
}

type fakeK8sServer struct {
	mu           sync.Mutex
	deployments  map[string]*fakeK8sDep
	services     map[string]map[string]string // svcName -> selector
	readyChecks  map[string]int               // depName -> GET count
	readyAfterN  int                          // return ready after N GETs
	patchHistory []string
}

func newFakeK8sServer(readyAfterN int) *fakeK8sServer {
	return &fakeK8sServer{
		deployments: map[string]*fakeK8sDep{},
		services: map[string]map[string]string{
			"web-svc": {"app": "web"},
		},
		readyChecks: map[string]int{},
		readyAfterN: readyAfterN,
	}
}

func (f *fakeK8sServer) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		f.mu.Lock()
		defer f.mu.Unlock()

		path := r.URL.Path

		// Namespace ensure
		if r.Method == http.MethodPatch && strings.HasPrefix(path, "/api/v1/namespaces/") && !strings.Contains(strings.TrimPrefix(path, "/api/v1/namespaces/"), "/") {
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok"})
			return
		}

		// List deployments
		if r.Method == http.MethodGet && path == "/apis/apps/v1/namespaces/prod/deployments" {
			items := make([]any, 0, len(f.deployments))
			for _, d := range f.deployments {
				items = append(items, map[string]any{
					"metadata": map[string]any{
						"name":        d.Name,
						"namespace":   d.Namespace,
						"generation":  1,
						"labels":      d.Labels,
						"annotations": d.Annotations,
					},
					"spec": map[string]any{
						"replicas": d.Replicas,
						"selector": map[string]any{"matchLabels": d.Labels},
						"template": map[string]any{
							"spec": map[string]any{
								"containers": []map[string]any{{"name": "web", "image": d.Image}},
							},
						},
					},
				})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
			return
		}

		// Deployment scale subresource
		if r.Method == http.MethodPatch && strings.HasPrefix(path, "/apis/apps/v1/namespaces/prod/deployments/") && strings.HasSuffix(path, "/scale") {
			name := strings.TrimSuffix(strings.TrimPrefix(path, "/apis/apps/v1/namespaces/prod/deployments/"), "/scale")
			var body struct {
				Spec struct {
					Replicas int `json:"replicas"`
				} `json:"spec"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			if d, ok := f.deployments[name]; ok {
				d.Replicas = body.Spec.Replicas
				d.ReadyReplicas = body.Spec.Replicas
			}
			f.patchHistory = append(f.patchHistory, "scale:"+name)
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "scaled"})
			return
		}

		// Deployment SSA apply / GET / DELETE
		if strings.HasPrefix(path, "/apis/apps/v1/namespaces/prod/deployments/") {
			name := strings.TrimPrefix(path, "/apis/apps/v1/namespaces/prod/deployments/")
			switch r.Method {
			case http.MethodPatch:
				var obj map[string]any
				_ = json.NewDecoder(r.Body).Decode(&obj)
				meta, _ := obj["metadata"].(map[string]any)
				spec, _ := obj["spec"].(map[string]any)
				labels := map[string]string{}
				if lm, ok := meta["labels"].(map[string]any); ok {
					for k, v := range lm {
						labels[k], _ = v.(string)
					}
				}
				anns := map[string]string{}
				if am, ok := meta["annotations"].(map[string]any); ok {
					for k, v := range am {
						anns[k], _ = v.(string)
					}
				}
				reps := intVal(spec, "replicas", 2)
				f.deployments[name] = &fakeK8sDep{
					Name:        name,
					Namespace:   "prod",
					Replicas:    reps,
					Labels:      labels,
					Annotations: anns,
					Image:       "web:latest",
				}
				f.patchHistory = append(f.patchHistory, "apply:"+name)
				_ = json.NewEncoder(w).Encode(map[string]any{"status": "applied"})
				return

			case http.MethodGet:
				d, ok := f.deployments[name]
				if !ok {
					http.Error(w, "not found", http.StatusNotFound)
					return
				}
				f.readyChecks[name]++
				ready := 0
				if f.readyChecks[name] >= f.readyAfterN {
					ready = d.Replicas
					d.ReadyReplicas = d.Replicas
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"metadata": map[string]any{"name": d.Name, "namespace": d.Namespace, "labels": d.Labels, "annotations": d.Annotations},
					"spec":     map[string]any{"replicas": d.Replicas},
					"status":   map[string]any{"replicas": d.Replicas, "readyReplicas": ready, "availableReplicas": ready},
				})
				return

			case http.MethodDelete:
				delete(f.deployments, name)
				f.patchHistory = append(f.patchHistory, "delete:"+name)
				_ = json.NewEncoder(w).Encode(map[string]any{"status": "deleted"})
				return
			}
		}

		// Service PATCH selector
		if r.Method == http.MethodPatch && strings.HasPrefix(path, "/api/v1/namespaces/prod/services/") {
			svcName := strings.TrimPrefix(path, "/api/v1/namespaces/prod/services/")
			var body struct {
				Spec struct {
					Selector map[string]string `json:"selector"`
				} `json:"spec"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			if f.services[svcName] == nil {
				f.services[svcName] = map[string]string{}
			}
			for k, v := range body.Spec.Selector {
				f.services[svcName][k] = v
			}
			f.patchHistory = append(f.patchHistory, "svc:"+svcName+"="+body.Spec.Selector[labelVersion])
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "patched"})
			return
		}

		// List services / pods
		if r.Method == http.MethodGet && path == "/api/v1/namespaces/prod/services" {
			items := make([]any, 0, len(f.services))
			for name, sel := range f.services {
				items = append(items, map[string]any{
					"metadata": map[string]any{"name": name, "namespace": "prod", "labels": sel},
					"spec":     map[string]any{"type": "ClusterIP", "clusterIP": "10.43.0.10", "ports": []map[string]int{{"port": 80}}},
				})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
			return
		}

		_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
	})
}

func TestK8sTrafficManagementRedBlackBlueGreenHighlanderAndUndo(t *testing.T) {
	fake := newFakeK8sServer(2) // become ready on 2nd readiness poll
	k8sAPI := httptest.NewServer(fake.handler())
	defer k8sAPI.Close()

	srv, err := New("")
	if err != nil {
		t.Fatal(err)
	}
	acc := model.Account{
		Name:           "k8s-prod",
		Type:           "kubernetes",
		CloudProvider:  "kubernetes",
		Namespaces:     []string{"prod"},
		Regions:        []string{"prod"},
		LiveKubernetes: true,
		APIServerURL:   k8sAPI.URL,
	}
	_ = srv.accounts.PutNoHistory(acc.Name, acc)
	ctx := context.Background()

	deploy := func(strategy string, scaleDown bool, maxRem int) *model.VaporettoTask {
		task := &model.VaporettoTask{}
		err := srv.opDeployManifest(ctx, map[string]any{
			"account":     "k8s-prod",
			"application": "web",
			"namespace":   "prod",
			"name":        "web",
			"replicas":    2,
			"image":       "web:v1",
			"trafficManagement": map[string]any{
				"enabled":          true,
				"services":         []any{"service web-svc"},
				"strategy":         strategy,
				"scaleDown":        scaleDown,
				"maxRemainingAsgs": maxRem,
			},
		}, task)
		if err != nil {
			t.Fatalf("deploy (%s) failed: %v", strategy, err)
		}
		return task
	}

	// 1. Deploy v001 (redblack)
	t1 := deploy("redblack", true, 2)
	if got := t1.ResultObjects[0]["deployedVersion"]; got != "v001" {
		t.Fatalf("expected v001, got %v", got)
	}
	if fake.readyChecks["web-v001"] < 2 {
		t.Fatalf("expected readiness polling >= 2 checks, got %d", fake.readyChecks["web-v001"])
	}
	if fake.services["web-svc"][labelVersion] != "v001" {
		t.Fatalf("expected service selector v001, got %v", fake.services["web-svc"])
	}

	// 2. Deploy v002 (redblack with scaleDown=true) -> v001 scaled to 0, Service -> v002
	t2 := deploy("redblack", true, 2)
	if got := t2.ResultObjects[0]["deployedVersion"]; got != "v002" {
		t.Fatalf("expected v002, got %v", got)
	}
	if got := t2.ResultObjects[0]["previousVersion"]; got != "v001" {
		t.Fatalf("expected previousVersion v001, got %v", got)
	}
	if fake.services["web-svc"][labelVersion] != "v002" {
		t.Fatalf("expected service selector v002, got %v", fake.services["web-svc"])
	}
	if fake.deployments["web-v001"].Replicas != 0 {
		t.Fatalf("expected web-v001 scaled down to 0, got %d", fake.deployments["web-v001"].Replicas)
	}

	// 3. Undo rollout -> restores web-v001 (scales back up to 2), switches Service back to v001, scales web-v002 to 0
	undoTask := &model.VaporettoTask{}
	if err := srv.opUndoRolloutManifest(ctx, map[string]any{
		"account":       "k8s-prod",
		"namespace":     "prod",
		"cluster":       "web",
		"targetVersion": "v001",
		"failedVersion": "v002",
		"services":      []any{"service web-svc"},
	}, undoTask); err != nil {
		t.Fatalf("undoRolloutManifest failed: %v", err)
	}
	if fake.services["web-svc"][labelVersion] != "v001" {
		t.Fatalf("expected service selector restored to v001, got %v", fake.services["web-svc"])
	}
	if fake.deployments["web-v001"].Replicas != 2 {
		t.Fatalf("expected web-v001 restored to 2 replicas, got %d", fake.deployments["web-v001"].Replicas)
	}
	if fake.deployments["web-v002"].Replicas != 0 {
		t.Fatalf("expected web-v002 scaled to 0, got %d", fake.deployments["web-v002"].Replicas)
	}

	// Idempotent second undo call must also succeed cleanly.
	if err := srv.opUndoRolloutManifest(ctx, map[string]any{
		"account":       "k8s-prod",
		"namespace":     "prod",
		"cluster":       "web",
		"targetVersion": "v001",
		"failedVersion": "v002",
		"services":      []any{"service web-svc"},
	}, &model.VaporettoTask{}); err != nil {
		t.Fatalf("idempotent second undoRolloutManifest failed: %v", err)
	}

	// 4. Deploy v003 (highlander) -> deletes v001 and v002, Service -> v003
	deploy("highlander", false, 2)
	if len(fake.deployments) != 1 || fake.deployments["web-v003"] == nil {
		t.Fatalf("expected only web-v003 after highlander, got %+v", fake.deployments)
	}
	if fake.services["web-svc"][labelVersion] != "v003" {
		t.Fatalf("expected service selector v003, got %v", fake.services["web-svc"])
	}

	// 5. Unknown strategy -> validation error
	err = srv.opDeployManifest(ctx, map[string]any{
		"account":   "k8s-prod",
		"namespace": "prod",
		"name":      "web",
		"trafficManagement": map[string]any{
			"enabled":  true,
			"strategy": "bogus",
		},
	}, &model.VaporettoTask{})
	if err == nil {
		t.Fatalf("expected validation error for unknown trafficManagement strategy")
	}
}

func TestK8sSimulatedTrafficManagementAndUndo(t *testing.T) {
	srv, err := New("")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	for i := 0; i < 2; i++ {
		if err := srv.opDeployManifest(ctx, map[string]any{
			"account":     "k8s-local",
			"application": "api",
			"namespace":   "staging",
			"name":        "api",
			"replicas":    2,
			"trafficManagement": map[string]any{
				"enabled":  true,
				"services": []any{"service api-svc"},
				"strategy": "bluegreen",
			},
		}, &model.VaporettoTask{}); err != nil {
			t.Fatalf("sim deploy %d failed: %v", i+1, err)
		}
	}

	lb, ok := srv.loadBalancers.Get("k8s-local/staging/service api-svc")
	if !ok || lb.Metadata[labelVersion] != "v002" {
		t.Fatalf("expected simulated service pointing to v002, got %+v", lb)
	}

	if err := srv.opUndoRolloutManifest(ctx, map[string]any{
		"account":       "k8s-local",
		"namespace":     "staging",
		"cluster":       "api",
		"targetVersion": "v001",
		"failedVersion": "v002",
		"services":      []any{"service api-svc"},
	}, &model.VaporettoTask{}); err != nil {
		t.Fatalf("sim undo failed: %v", err)
	}

	lb, _ = srv.loadBalancers.Get("k8s-local/staging/service api-svc")
	if lb.Metadata[labelVersion] != "v001" {
		t.Fatalf("expected simulated service restored to v001, got %+v", lb)
	}
}

func TestServerGroupDirectStrategyValidation(t *testing.T) {
	srv, err := New("")
	if err != nil {
		t.Fatal(err)
	}
	err = srv.opCreateServerGroup(context.Background(), "local", map[string]any{
		"application": "demo",
		"strategy":    "invalid-strategy",
	}, &model.VaporettoTask{})
	if err == nil {
		t.Fatalf("expected validation error for unknown strategy")
	}
}
