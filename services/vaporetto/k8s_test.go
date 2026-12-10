package vaporetto

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"gondolier/fondamenta/model"
)

func TestLiveKubernetesSyncAndMutations(t *testing.T) {
	var (
		mu       sync.Mutex
		replicas = 2
		deleted  = false
		applied  []string
	)

	// Mock Kubernetes API server
	k8sAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-sa-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")

		mu.Lock()
		defer mu.Unlock()

		switch {
		case r.Method == http.MethodPatch && r.URL.Path == "/apis/apps/v1/namespaces/staging/deployments/payments":
			raw, _ := io.ReadAll(r.Body)
			applied = append(applied, string(raw))
			deleted = false
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "applied"})

		case r.Method == http.MethodPatch && r.URL.Path == "/api/v1/namespaces/staging":
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok"})

		case r.Method == http.MethodPatch && r.URL.Path == "/apis/apps/v1/namespaces/staging/deployments/payments/scale":
			var body struct {
				Spec struct {
					Replicas int `json:"replicas"`
				} `json:"spec"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			replicas = body.Spec.Replicas
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "scaled"})

		case r.Method == http.MethodDelete && r.URL.Path == "/apis/apps/v1/namespaces/staging/deployments/payments":
			deleted = true
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "deleted"})

		case r.Method == http.MethodGet && r.URL.Path == "/apis/apps/v1/namespaces/staging/deployments":
			if deleted {
				_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []any{
					map[string]any{
						"metadata": map[string]any{
							"name":        "payments",
							"namespace":   "staging",
							"generation":  3,
							"labels":      map[string]string{"app": "payments"},
							"annotations": map[string]string{"deployment.kubernetes.io/revision": "3"},
						},
						"spec": map[string]any{
							"replicas": replicas,
							"selector": map[string]any{"matchLabels": map[string]string{"app": "payments"}},
							"template": map[string]any{
								"spec": map[string]any{
									"containers": []map[string]any{{"name": "payments", "image": "registry.local/payments:v1.2.0"}},
								},
							},
						},
					},
				},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/staging/pods":
			if deleted {
				_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
				return
			}
			pods := []any{
				map[string]any{
					"metadata": map[string]any{"name": "payments-pod-1", "namespace": "staging", "labels": map[string]string{"app": "payments"}},
					"spec":     map[string]any{"nodeName": "k3d-agent-0"},
					"status": map[string]any{
						"phase":      "Running",
						"podIP":      "10.42.1.15",
						"conditions": []map[string]string{{"type": "Ready", "status": "True"}},
					},
				},
				map[string]any{
					"metadata": map[string]any{"name": "payments-pod-2", "namespace": "staging", "labels": map[string]string{"app": "payments"}},
					"spec":     map[string]any{"nodeName": "k3d-agent-1"},
					"status": map[string]any{
						"phase": "Pending",
						"podIP": "10.42.2.19",
						"containerStatuses": []map[string]any{
							{"restartCount": 4, "state": map[string]any{"waiting": map[string]string{"reason": "CrashLoopBackOff"}}},
						},
					},
				},
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": pods})

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/staging/services":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []any{
					map[string]any{
						"metadata": map[string]any{"name": "payments-svc", "namespace": "staging"},
						"spec":     map[string]any{"type": "ClusterIP", "clusterIP": "10.43.10.20", "ports": []map[string]int{{"port": 80}}},
					},
				},
			})

		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		}
	}))
	defer k8sAPI.Close()

	srv, err := New("")
	if err != nil {
		t.Fatal(err)
	}
	acc := model.Account{
		Name:           "k8s-test",
		Type:           "kubernetes",
		CloudProvider:  "kubernetes",
		Namespaces:     []string{"staging"},
		Regions:        []string{"staging"},
		LiveKubernetes: true,
		APIServerURL:   k8sAPI.URL,
		BearerToken:    "test-sa-token",
	}
	_ = srv.accounts.PutNoHistory(acc.Name, acc)

	ctx := context.Background()
	task := &model.VaporettoTask{}

	// 1. Deploy raw multi-document YAML via Server-Side Apply
	rawYAML := `---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: payments
  namespace: staging
spec:
  replicas: 2
`
	if err := srv.opDeployManifest(ctx, map[string]any{
		"account":     "k8s-test",
		"application": "payments",
		"namespace":   "staging",
		"rawYaml":     rawYAML,
	}, task); err != nil {
		t.Fatalf("opDeployManifest failed: %v", err)
	}

	sg, ok := srv.serverGroups.Get("k8s-test/staging/deployment payments")
	if !ok {
		t.Fatalf("expected synced server group in cache")
	}
	if sg.InstanceCounts.Up != 1 || sg.InstanceCounts.Down != 1 {
		t.Fatalf("expected 1 Up and 1 Down (CrashLoopBackOff) pod, got %+v", sg.InstanceCounts)
	}
	if sg.Instances[0].PrivateIP != "10.42.1.15" || sg.Instances[0].Zone != "k3d-agent-0" {
		t.Fatalf("unexpected pod metadata: %+v", sg.Instances[0])
	}

	// 2. Scale manifest via /scale subresource
	if err := srv.opScaleManifest(ctx, map[string]any{
		"account":      "k8s-test",
		"namespace":    "staging",
		"manifestName": "deployment payments",
		"replicas":     5,
	}, task); err != nil {
		t.Fatalf("opScaleManifest failed: %v", err)
	}
	sg, _ = srv.serverGroups.Get("k8s-test/staging/deployment payments")
	if sg.Capacity.Desired != 5 {
		t.Fatalf("expected desired=5 after scale, got %d", sg.Capacity.Desired)
	}

	// 3. Delete manifest and verify stale ServerGroup is pruned on sync
	if err := srv.opDeleteManifest(ctx, map[string]any{
		"account":      "k8s-test",
		"namespace":    "staging",
		"manifestName": "deployment payments",
	}, task); err != nil {
		t.Fatalf("opDeleteManifest failed: %v", err)
	}
	if _, stillThere := srv.serverGroups.Get("k8s-test/staging/deployment payments"); stillThere {
		t.Fatalf("expected deleted Kubernetes deployment to be pruned from Vaporetto cache")
	}
}

func TestK8sClientCacheReusesTransportAndInvalidatesOnChange(t *testing.T) {
	srv, err := New(t.TempDir())
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	acc := model.Account{
		Name:           "k8s-cache-test",
		Type:           "kubernetes",
		CloudProvider:  "kubernetes",
		APIServerURL:   "https://127.0.0.1:6443",
		BearerToken:    "token-v1",
		LiveKubernetes: true,
	}

	c1, err := srv.getK8sClient(acc)
	if err != nil {
		t.Fatalf("getK8sClient #1 failed: %v", err)
	}
	if c1.transport == nil || c1.transport.IdleConnTimeout <= 0 {
		t.Fatalf("expected transport with positive IdleConnTimeout, got %+v", c1.transport)
	}

	c2, err := srv.getK8sClient(acc)
	if err != nil {
		t.Fatalf("getK8sClient #2 failed: %v", err)
	}
	if c1 != c2 || c1.transport != c2.transport {
		t.Fatalf("expected identical cached k8sClient and transport across calls")
	}

	// Rotating token must replace cached client cleanly.
	acc.BearerToken = "token-v2"
	c3, err := srv.getK8sClient(acc)
	if err != nil {
		t.Fatalf("getK8sClient #3 failed: %v", err)
	}
	if c3 == c1 || c3.transport == c1.transport {
		t.Fatalf("expected new k8sClient when account credentials changed")
	}

	srv.invalidateK8sClient(acc.Name)
	c4, err := srv.getK8sClient(acc)
	if err != nil {
		t.Fatalf("getK8sClient #4 failed: %v", err)
	}
	if c4 == c3 {
		t.Fatalf("expected new k8sClient after explicit invalidation")
	}
}
