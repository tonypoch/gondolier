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

func TestStorePruneAgeCountAndProtectedItems(t *testing.T) {
	type timedDoc struct {
		ID     string `json:"id"`
		TS     int64  `json:"ts"`
		Active bool   `json:"active"`
	}
	st, err := New[timedDoc](t.TempDir(), "timed.json")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().UnixMilli()
	old := now - int64((48*time.Hour)/time.Millisecond)

	_ = st.PutNoHistory("old-done", timedDoc{ID: "old-done", TS: old, Active: false})
	_ = st.PutNoHistory("old-active", timedDoc{ID: "old-active", TS: old, Active: true})
	_ = st.PutNoHistory("new-1", timedDoc{ID: "new-1", TS: now - 3000, Active: false})
	_ = st.PutNoHistory("new-2", timedDoc{ID: "new-2", TS: now - 2000, Active: false})
	_ = st.PutNoHistory("new-3", timedDoc{ID: "new-3", TS: now - 1000, Active: false})

	deleted := st.Prune(3, 24*time.Hour, func(d timedDoc) int64 { return d.TS }, func(d timedDoc) bool { return d.Active })
	if deleted != 2 {
		t.Fatalf("expected 2 deleted (old-done by age + new-1 by count), got %d", deleted)
	}
	if _, ok := st.Get("old-active"); !ok {
		t.Fatalf("protected active item must never be pruned")
	}
	if _, ok := st.Get("old-done"); ok {
		t.Fatalf("expired inactive item should be pruned")
	}
	if _, ok := st.Get("new-1"); ok {
		t.Fatalf("oldest inactive item beyond maxEntries=3 should be pruned")
	}
	if st.Count() != 3 {
		t.Fatalf("expected 3 remaining items, got %d", st.Count())
	}
}
