package dogana

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"gondolier/fondamenta/config"
	"gondolier/fondamenta/model"
)

func TestNotificationLogAndHistoryRoutes(t *testing.T) {
	campanileSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/notifications/test" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"n1","status":"SENT"}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer campanileSrv.Close()

	dogeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/pipelines/ex1/stages/st1/logs" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"executionId":"ex1","stageId":"st1","logs":[{"level":"INFO","message":"ok"}]}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer dogeSrv.Close()

	archivioSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/pipelines/demo/deploy":
			_ = json.NewEncoder(w).Encode(model.Pipeline{ID: "pipe-42", Application: "demo", Name: "deploy", Version: 2})
		case "/pipelines/pipe-42/history":
			_ = json.NewEncoder(w).Encode([]model.Pipeline{
				{ID: "pipe-42", Application: "demo", Name: "deploy", Version: 2},
				{ID: "pipe-42", Application: "demo", Name: "deploy", Version: 1},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer archivioSrv.Close()

	cfg := config.Default()
	cfg.ConsiglioEnabled = false
	cfg.CampanileURL = campanileSrv.URL
	cfg.DogeURL = dogeSrv.URL
	cfg.ArchivioURL = archivioSrv.URL
	gw := New(cfg)

	// 1. POST /notifications/test
	req1 := httptest.NewRequest(http.MethodPost, "/notifications/test", bytes.NewBufferString(`{"type":"slack","address":"#ops"}`))
	w1 := httptest.NewRecorder()
	gw.Handler().ServeHTTP(w1, req1)
	if w1.Code != http.StatusOK {
		t.Fatalf("POST /notifications/test status=%d body=%s", w1.Code, w1.Body.String())
	}

	// 2. GET /pipelines/{id}/stages/{stageId}/logs
	req2 := httptest.NewRequest(http.MethodGet, "/pipelines/ex1/stages/st1/logs?level=INFO", nil)
	w2 := httptest.NewRecorder()
	gw.Handler().ServeHTTP(w2, req2)
	if w2.Code != http.StatusOK {
		t.Fatalf("GET stage logs status=%d body=%s", w2.Code, w2.Body.String())
	}

	// 3. GET /pipelines/{app}/{name}/history
	req3 := httptest.NewRequest(http.MethodGet, "/pipelines/demo/deploy/history?limit=10", nil)
	w3 := httptest.NewRecorder()
	gw.Handler().ServeHTTP(w3, req3)
	if w3.Code != http.StatusOK {
		t.Fatalf("GET pipeline history status=%d body=%s", w3.Code, w3.Body.String())
	}
	var hist []model.Pipeline
	if err := json.Unmarshal(w3.Body.Bytes(), &hist); err != nil || len(hist) != 2 {
		t.Fatalf("expected 2 revisions, got err=%v len=%d", err, len(hist))
	}
}
