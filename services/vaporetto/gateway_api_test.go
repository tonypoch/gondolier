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

func TestGatewayAPIHTTPRouteTrafficSplit(t *testing.T) {
	t.Setenv("GONDOLIER_DISABLE_INCLUSTER_K8S", "true")

	var mu sync.Mutex
	var storedRoute map[string]any

	mockK8s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/apis/gateway.networking.k8s.io/v1/namespaces/prod/httproutes/checkout-route" {
			http.NotFound(w, r)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodGet:
			if storedRoute == nil {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(storedRoute)
		case http.MethodPatch:
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if storedRoute == nil {
				storedRoute = body
			} else {
				// Merge spec.rules while preserving existing parentRefs & hostnames.
				if newSpec, ok := body["spec"].(map[string]any); ok {
					curSpec := storedRoute["spec"].(map[string]any)
					curSpec["rules"] = newSpec["rules"]
				}
			}
			_ = json.NewEncoder(w).Encode(storedRoute)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	defer mockK8s.Close()

	srv, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	acc := model.Account{
		Name:              "k8s-gw",
		Type:              "kubernetes",
		CloudProvider:     "kubernetes",
		LiveKubernetes:    true,
		APIServerURL:      mockK8s.URL,
		AllowedNamespaces: []string{"prod"},
	}
	_ = srv.accounts.PutNoHistory(acc.Name, acc)

	// 1. Create HTTPRoute with initial 90/10 canary split.
	task := &model.VaporettoTask{ID: "gw-1"}
	err = srv.opTrafficSplit(context.Background(), map[string]any{
		"account":     "k8s-gw",
		"namespace":   "prod",
		"routeName":   "checkout-route",
		"gatewayName": "prod-gateway",
		"hostname":    "checkout.example.com",
		"backends": []any{
			map[string]any{"name": "checkout-stable", "port": 80, "weight": 90},
			map[string]any{"name": "checkout-canary", "port": 80, "weight": 10},
		},
	}, task)
	if err != nil {
		t.Fatalf("initial 90/10 trafficSplit failed: %v", err)
	}

	mu.Lock()
	raw1, _ := json.Marshal(storedRoute)
	mu.Unlock()
	if !strings.Contains(string(raw1), `"weight":90`) || !strings.Contains(string(raw1), `"weight":10`) || !strings.Contains(string(raw1), `"prod-gateway"`) {
		t.Fatalf("unexpected created HTTPRoute: %s", string(raw1))
	}

	// 2. Progressive shift to 0/100 (canary promotion) patches existing HTTPRoute.
	err = srv.opTrafficSplit(context.Background(), map[string]any{
		"account":   "k8s-gw",
		"namespace": "prod",
		"routeName": "checkout-route",
		"backends": []any{
			map[string]any{"name": "checkout-stable", "port": 80, "weight": 0},
			map[string]any{"name": "checkout-canary", "port": 80, "weight": 100},
		},
	}, task)
	if err != nil {
		t.Fatalf("0/100 promotion trafficSplit failed: %v", err)
	}
	mu.Lock()
	raw2, _ := json.Marshal(storedRoute)
	mu.Unlock()
	if !strings.Contains(string(raw2), `"weight":100`) || !strings.Contains(string(raw2), `"prod-gateway"`) {
		t.Fatalf("unexpected promoted HTTPRoute: %s", string(raw2))
	}

	// 3. Forbidden namespace must be rejected by AllowedNamespaces.
	err = srv.opTrafficSplit(context.Background(), map[string]any{
		"account":   "k8s-gw",
		"namespace": "kube-system",
		"routeName": "checkout-route",
		"backends":  []any{map[string]any{"name": "svc", "port": 80, "weight": 100}},
	}, task)
	if err == nil || !strings.Contains(err.Error(), "not permitted for account") {
		t.Fatalf("expected namespace isolation error, got: %v", err)
	}

	// 4. All-zero weights must be rejected.
	err = srv.opTrafficSplit(context.Background(), map[string]any{
		"account":   "k8s-gw",
		"namespace": "prod",
		"routeName": "checkout-route",
		"backends":  []any{map[string]any{"name": "svc", "port": 80, "weight": 0}},
	}, task)
	if err == nil || !strings.Contains(err.Error(), "total weight") {
		t.Fatalf("expected total weight validation error, got: %v", err)
	}
}
