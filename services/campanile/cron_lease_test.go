package campanile

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gondolier/fondamenta/model"
)

func TestCronDistributedLeasePreventsDuplicateFiringAcrossReplicas(t *testing.T) {
	archivioSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/pipelines" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]model.Pipeline{
				{
					ID:          "p-cron-1",
					Name:        "Nightly Build",
					Application: "demo",
					Triggers: []model.Trigger{
						{Type: "cron", CronExpression: "* * * * *", Enabled: true},
					},
				},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer archivioSrv.Close()

	var orchestrateCount atomic.Int32
	dogeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/orchestrate" {
			orchestrateCount.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"exec-1"}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer dogeSrv.Close()

	rep1, err := New("", archivioSrv.URL, dogeSrv.URL)
	if err != nil {
		t.Fatal(err)
	}
	rep2, err := New("", archivioSrv.URL, dogeSrv.URL)
	if err != nil {
		t.Fatal(err)
	}

	// Use a unique synthetic minute so other tests never collide on the lease key.
	tick := time.Date(2099, 1, 2, 3, 4, 0, 0, time.UTC)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		rep1.evaluateCronTriggers(context.Background(), tick)
	}()
	go func() {
		defer wg.Done()
		rep2.evaluateCronTriggers(context.Background(), tick)
	}()
	wg.Wait()

	if got := orchestrateCount.Load(); got != 1 {
		t.Fatalf("expected exactly 1 cron trigger execution across 2 replicas, got %d", got)
	}
}
