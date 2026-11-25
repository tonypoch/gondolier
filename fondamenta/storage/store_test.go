package storage

import (
	"context"
	"sync"
	"testing"
	"time"
)

type sampleDoc struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Rev  int    `json:"rev"`
}

func TestStorePersistenceHistoryAllKeysAndConcurrency(t *testing.T) {
	dir := t.TempDir()
	st, err := New[sampleDoc](dir, "docs.json")
	if err != nil {
		t.Fatal(err)
	}

	if err := st.Put("b", sampleDoc{ID: "b", Name: "beta", Rev: 1}); err != nil {
		t.Fatal(err)
	}
	if err := st.Put("a", sampleDoc{ID: "a", Name: "alpha", Rev: 1}); err != nil {
		t.Fatal(err)
	}
	if err := st.Put("a", sampleDoc{ID: "a", Name: "alpha-v2", Rev: 2}); err != nil {
		t.Fatal(err)
	}

	got, ok := st.Get("a")
	if !ok || got.Rev != 2 || got.Name != "alpha-v2" {
		t.Fatalf("unexpected Get(a): ok=%v val=%+v", ok, got)
	}
	if keys := st.Keys(); len(keys) != 2 || keys[0] != "a" || keys[1] != "b" {
		t.Fatalf("expected sorted keys [a b], got %v", keys)
	}
	if all := st.All(); len(all) != 2 || all["b"].Name != "beta" {
		t.Fatalf("unexpected All(): %+v", all)
	}
	hist := st.History("a", 10)
	if len(hist) != 2 || hist[0].Rev != 2 || hist[1].Rev != 1 {
		t.Fatalf("expected newest-first history [2,1], got %+v", hist)
	}

	// Reload from disk into a fresh Store instance.
	reloaded, err := New[sampleDoc](dir, "docs.json")
	if err != nil {
		t.Fatal(err)
	}
	if reloaded.Count() != 2 {
		t.Fatalf("expected 2 reloaded items, got %d", reloaded.Count())
	}
	rGot, ok := reloaded.Get("a")
	if !ok || rGot.Rev != 2 {
		t.Fatalf("unexpected reloaded item: ok=%v val=%+v", ok, rGot)
	}

	// Delete and verify persistence.
	if err := reloaded.Delete("b"); err != nil {
		t.Fatal(err)
	}
	if reloaded.Count() != 1 {
		t.Fatalf("expected 1 item after delete, got %d", reloaded.Count())
	}

	// Concurrent reads and writes under -race.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			_ = reloaded.PutNoHistory("concurrent", sampleDoc{ID: "c", Rev: n})
			_ = reloaded.List()
			_, _ = reloaded.Get("concurrent")
		}(i)
	}
	wg.Wait()
}

func TestInMemoryLeasesAcquireRenewExpireAndRelease(t *testing.T) {
	ctx := context.Background()
	key := "test:lease:" + time.Now().Format(time.RFC3339Nano)

	ok, err := TryAcquireLease(ctx, key, "holder-1", 80*time.Millisecond)
	if err != nil || !ok {
		t.Fatalf("holder-1 should acquire lease: ok=%v err=%v", ok, err)
	}
	ok, err = TryAcquireLease(ctx, key, "holder-2", 80*time.Millisecond)
	if err != nil || ok {
		t.Fatalf("holder-2 must not acquire active lease: ok=%v err=%v", ok, err)
	}
	// Holder-1 can renew its own lease.
	ok, err = TryAcquireLease(ctx, key, "holder-1", 80*time.Millisecond)
	if err != nil || !ok {
		t.Fatalf("holder-1 should renew own lease: ok=%v err=%v", ok, err)
	}
	// Release allows immediate takeover.
	ReleaseLease(ctx, key, "holder-1")
	ok, err = TryAcquireLease(ctx, key, "holder-2", 50*time.Millisecond)
	if err != nil || !ok {
		t.Fatalf("holder-2 should acquire after release: ok=%v err=%v", ok, err)
	}
	// Wait for TTL expiry -> holder-1 can take over.
	time.Sleep(70 * time.Millisecond)
	ok, err = TryAcquireLease(ctx, key, "holder-1", 50*time.Millisecond)
	if err != nil || !ok {
		t.Fatalf("holder-1 should acquire after expiry: ok=%v err=%v", ok, err)
	}
	ReleaseLease(ctx, key, "holder-1")
}
