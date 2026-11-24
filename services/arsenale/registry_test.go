package arsenale

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"gondolier/fondamenta/model"
)

func TestDockerRegistryV2PollerAndCampanileEvent(t *testing.T) {
	var (
		mu              sync.Mutex
		tags            = []string{"v1.0.0"}
		digest          = "sha256:1111"
		campanileEvents []model.Event
	)

	regSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.URL.Path == "/v2/_catalog":
			_ = json.NewEncoder(w).Encode(map[string]any{"repositories": []string{"orders"}})
		case r.URL.Path == "/v2/orders/tags/list":
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "orders", "tags": tags})
		case r.Method == http.MethodHead && r.URL.Path == "/v2/orders/manifests/v1.0.0":
			w.Header().Set("Docker-Content-Digest", "sha256:1111")
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodHead && r.URL.Path == "/v2/orders/manifests/v1.1.0":
			w.Header().Set("Docker-Content-Digest", digest)
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer regSrv.Close()

	campanileSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var ev model.Event
		_ = json.NewDecoder(r.Body).Decode(&ev)
		mu.Lock()
		campanileEvents = append(campanileEvents, ev)
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
	}))
	defer campanileSrv.Close()

	srv, err := New("", campanileSrv.URL, RegistryInit{
		Address:       regSrv.URL,
		ClientAddress: "localhost:5111",
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	// 1. Initial baseline poll indexes v1.0.0 without emitting Campanile event
	arts, err := srv.PollRegistries(ctx, false)
	if err != nil {
		t.Fatalf("baseline poll error: %v", err)
	}
	if len(arts) != 0 {
		t.Fatalf("expected 0 emitted events on baseline poll, got %d", len(arts))
	}

	// 2. Push new tag v1.1.0 -> delta poll discovers it and emits Campanile event!
	mu.Lock()
	tags = []string{"v1.0.0", "v1.1.0"}
	digest = "sha256:2222"
	mu.Unlock()

	arts, err = srv.PollRegistries(ctx, true)
	if err != nil {
		t.Fatalf("delta poll error: %v", err)
	}
	if len(arts) != 1 || arts[0].Reference != "localhost:5111/orders:v1.1.0" {
		t.Fatalf("expected 1 new artifact localhost:5111/orders:v1.1.0, got %+v", arts)
	}

	mu.Lock()
	evCount := len(campanileEvents)
	mu.Unlock()
	if evCount != 1 {
		t.Fatalf("expected 1 Campanile docker event, got %d", evCount)
	}
}
