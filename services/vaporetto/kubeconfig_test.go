package vaporetto

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"gondolier/fondamenta/model"
)

func TestParseKubeconfigYAMLJSONAndBase64(t *testing.T) {
	caB64 := base64.StdEncoding.EncodeToString([]byte("-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"))
	kcYAML := `apiVersion: v1
kind: Config
current-context: dev-ctx
clusters:
  - name: dev-cluster
    cluster:
      server: https://dev.k8s.local:6443
      certificate-authority-data: ` + caB64 + `
  - name: prod-cluster
    cluster:
      server: https://prod.k8s.local:6443
      insecure-skip-tls-verify: true
contexts:
  - name: dev-ctx
    context:
      cluster: dev-cluster
      user: dev-user
      namespace: dev
  - name: prod-ctx
    context:
      cluster: prod-cluster
      user: prod-user
      namespace: prod
users:
  - name: dev-user
    user:
      token: dev-secret-token
  - name: prod-user
    user:
      token: prod-secret-token
`

	// Default current-context -> dev-ctx.
	pkDev, err := parseKubeconfig(kcYAML, "")
	if err != nil {
		t.Fatalf("parseKubeconfig(dev): %v", err)
	}
	if pkDev.Server != "https://dev.k8s.local:6443" || pkDev.Token != "dev-secret-token" || pkDev.DefaultNamespace != "dev" {
		t.Fatalf("unexpected dev parsed kubeconfig: %+v", pkDev)
	}

	// Explicit context override -> prod-ctx.
	pkProd, err := parseKubeconfig(kcYAML, "prod-ctx")
	if err != nil {
		t.Fatalf("parseKubeconfig(prod): %v", err)
	}
	if pkProd.Server != "https://prod.k8s.local:6443" || pkProd.Token != "prod-secret-token" || !pkProd.InsecureSkipVerify {
		t.Fatalf("unexpected prod parsed kubeconfig: %+v", pkProd)
	}

	// Base64-encoded kubeconfig.
	pkB64, err := parseKubeconfig(base64.StdEncoding.EncodeToString([]byte(kcYAML)), "prod-ctx")
	if err != nil {
		t.Fatalf("parseKubeconfig(base64): %v", err)
	}
	if pkB64.Server != "https://prod.k8s.local:6443" {
		t.Fatalf("expected prod server from base64 kubeconfig, got %q", pkB64.Server)
	}

	// Missing context must fail.
	if _, err := parseKubeconfig(kcYAML, "nonexistent"); err == nil {
		t.Fatalf("expected error for nonexistent context")
	}
}

func TestMultiClusterRoutingEncryptionAndNamespaceIsolation(t *testing.T) {
	// Enable AES-256-GCM at-rest encryption for stored kubeconfigs.
	t.Setenv("GONDOLIER_ENCRYPTION_KEY", base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef")))
	t.Setenv("GONDOLIER_DISABLE_INCLUSTER_K8S", "true")

	var devHits, prodHits atomic.Int32
	makeMockCluster := func(expectedToken string, hits *atomic.Int32) *httptest.Server {
		return httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer "+expectedToken {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.Method == http.MethodPatch && strings.Contains(r.URL.Path, "/deployments/"):
				hits.Add(1)
				_, _ = w.Write([]byte(`{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"web"}}`))
			case r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/"):
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Namespace"}`))
			default:
				_, _ = w.Write([]byte(`{"items":[]}`))
			}
		}))
	}

	clusterDev := makeMockCluster("tok-dev-cluster", &devHits)
	defer clusterDev.Close()
	clusterProd := makeMockCluster("tok-prod-cluster", &prodHits)
	defer clusterProd.Close()

	caB64 := func(srv *httptest.Server) string {
		pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
		return base64.StdEncoding.EncodeToString(pemBytes)
	}

	kcDev := "apiVersion: v1\nkind: Config\ncurrent-context: dev\nclusters:\n- name: dev\n  cluster:\n    server: " + clusterDev.URL + "\n    certificate-authority-data: " + caB64(clusterDev) + "\ncontexts:\n- name: dev\n  context:\n    cluster: dev\n    user: dev\nusers:\n- name: dev\n  user:\n    token: tok-dev-cluster\n"
	kcProd := "apiVersion: v1\nkind: Config\ncurrent-context: prod\nclusters:\n- name: prod\n  cluster:\n    server: " + clusterProd.URL + "\n    certificate-authority-data: " + caB64(clusterProd) + "\ncontexts:\n- name: prod\n  context:\n    cluster: prod\n    user: prod\nusers:\n- name: prod\n  user:\n    token: tok-prod-cluster\n"

	srv, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	upsert := func(acc model.Account) {
		t.Helper()
		b, _ := json.Marshal(acc)
		req := httptest.NewRequest(http.MethodPost, "/credentials", bytes.NewReader(b))
		w := httptest.NewRecorder()
		srv.Handler().ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("POST /credentials %s failed (%d): %s", acc.Name, w.Code, w.Body.String())
		}
		if strings.Contains(w.Body.String(), "tok-") {
			t.Fatalf("POST /credentials leaked raw token in response: %s", w.Body.String())
		}
	}

	upsert(model.Account{
		Name:              "k8s-dev",
		Type:              "kubernetes",
		CloudProvider:     "kubernetes",
		Environment:       "dev",
		Kubeconfig:        kcDev,
		Namespaces:        []string{"dev"},
		AllowedNamespaces: []string{"dev", "qa"},
		Permissions:       model.Permissions{model.AuthRead: {"developers"}, model.AuthWrite: {"developers"}},
	})
	upsert(model.Account{
		Name:              "k8s-prod",
		Type:              "kubernetes",
		CloudProvider:     "kubernetes",
		Environment:       "prod",
		Kubeconfig:        kcProd,
		Namespaces:        []string{"prod"},
		AllowedNamespaces: []string{"prod"},
		Permissions:       model.Permissions{model.AuthRead: {"developers", "ops"}, model.AuthWrite: {"ops"}},
	})

	// Verify stored kubeconfig is encrypted at rest.
	storedDev, ok := srv.accounts.Get("k8s-dev")
	if !ok || !strings.HasPrefix(storedDev.Kubeconfig, "enc:v1:") {
		t.Fatalf("expected encrypted kubeconfig at rest, got %q", storedDev.Kubeconfig)
	}

	// 1. Deploy to k8s-dev (namespace=dev) -> hits clusterDev only.
	task := &model.VaporettoTask{ID: "t1"}
	_, err = srv.applyLiveManifests(context.Background(), storedDev, "web", "dev", map[string]any{
		"manifests": []any{map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "Deployment",
			"metadata":   map[string]any{"name": "web", "namespace": "dev"},
		}},
	}, task)
	if err != nil {
		t.Fatalf("deploy to k8s-dev failed: %v", err)
	}
	if devHits.Load() != 1 || prodHits.Load() != 0 {
		t.Fatalf("expected devHits=1 prodHits=0, got dev=%d prod=%d", devHits.Load(), prodHits.Load())
	}

	// 2. Deploy to k8s-dev targeting forbidden namespace "prod" -> MUST FAIL!
	_, err = srv.applyLiveManifests(context.Background(), storedDev, "web", "prod", map[string]any{
		"manifests": []any{map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "Deployment",
			"metadata":   map[string]any{"name": "web", "namespace": "prod"},
		}},
	}, task)
	if err == nil || !strings.Contains(err.Error(), "not permitted for account") {
		t.Fatalf("expected namespace isolation error for k8s-dev -> prod, got: %v", err)
	}

	// 3. Deploy to k8s-prod (namespace=prod) -> hits clusterProd only.
	storedProd, _ := srv.accounts.Get("k8s-prod")
	_, err = srv.applyLiveManifests(context.Background(), storedProd, "web", "prod", map[string]any{
		"manifests": []any{map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "Deployment",
			"metadata":   map[string]any{"name": "web", "namespace": "prod"},
		}},
	}, task)
	if err != nil {
		t.Fatalf("deploy to k8s-prod failed: %v", err)
	}
	if devHits.Load() != 1 || prodHits.Load() != 1 {
		t.Fatalf("expected devHits=1 prodHits=1, got dev=%d prod=%d", devHits.Load(), prodHits.Load())
	}
}
