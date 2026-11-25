package ancora

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"gondolier/fondamenta/model"
)

func TestAncoraReconcileDetectsDriftAndPauseResumes(t *testing.T) {
	var opsTriggered atomic.Int32
	vaporettoSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/applications/shop/serverGroups":
			// Return empty serverGroups so Ancora detects drift and actuates.
			_, _ = w.Write([]byte(`[]`))
		case r.Method == http.MethodPost && r.URL.Path == "/ops":
			opsTriggered.Add(1)
			_, _ = w.Write([]byte(`{"id":"task-1","status":{"status":"COMPLETED"}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer vaporettoSrv.Close()

	srv, err := New("", "", vaporettoSrv.URL, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	h := srv.Handler()

	// Save a DeliveryConfig for "shop".
	cfg := model.DeliveryConfig{
		Name:        "shop-manifest",
		Application: "shop",
		Environments: []model.DeliveryEnvironment{
			{
				Name: "prod",
				Resources: []model.ManagedResource{
					{
						Kind: "cluster@v1",
						Metadata: map[string]any{
							"id": "cluster:shop-prod",
						},
						Spec: map[string]any{
							"moniker": map[string]any{"app": "shop", "stack": "prod"},
							"account": "local-dev",
							"region":  "us-east-1",
							"capacity": map[string]any{
								"desired": 2,
							},
						},
					},
				},
			},
		},
	}
	raw, _ := json.Marshal(cfg)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/delivery-configs", bytes.NewReader(raw)))
	if w.Code != http.StatusOK {
		t.Fatalf("POST /delivery-configs status=%d body=%s", w.Code, w.Body.String())
	}

	// Pause shop -> reconcile must not actuate.
	pw := httptest.NewRecorder()
	h.ServeHTTP(pw, httptest.NewRequest(http.MethodPost, "/application/shop/pause", nil))
	if pw.Code != http.StatusOK {
		t.Fatalf("pause status=%d", pw.Code)
	}
	rw1 := httptest.NewRecorder()
	h.ServeHTTP(rw1, httptest.NewRequest(http.MethodPost, "/reconcile", nil))
	if opsTriggered.Load() != 0 {
		t.Fatalf("expected 0 ops while paused, got %d", opsTriggered.Load())
	}

	// Resume shop -> reconcile actuates drift via Vaporetto /ops.
	resW := httptest.NewRecorder()
	h.ServeHTTP(resW, httptest.NewRequest(http.MethodDelete, "/application/shop/pause", nil))
	if resW.Code != http.StatusOK {
		t.Fatalf("resume status=%d", resW.Code)
	}
	rw2 := httptest.NewRecorder()
	h.ServeHTTP(rw2, httptest.NewRequest(http.MethodPost, "/reconcile", nil))
	if rw2.Code != http.StatusOK {
		t.Fatalf("reconcile status=%d", rw2.Code)
	}
	if opsTriggered.Load() < 1 {
		t.Fatalf("expected >=1 actuation op after resume, got %d", opsTriggered.Load())
	}
}
