package storage

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"time"

	"gondolier/fondamenta/postgres"
)

var (
	pgMu      sync.RWMutex
	globalPG  *postgres.Pool
	memLeases = make(map[string]leaseEntry)
)

type leaseEntry struct {
	holder    string
	expiresAt int64
}

// InitPostgres configures the process-wide shared PostgreSQL storage pool.
func InitPostgres(ctx context.Context, dsn string) error {
	if dsn == "" {
		return nil
	}
	pool, err := postgres.Connect(ctx, dsn, 12)
	if err != nil {
		return err
	}
	pgMu.Lock()
	if globalPG != nil {
		globalPG.Close()
	}
	globalPG = pool
	pgMu.Unlock()
	return nil
}

// SetPostgresPool sets or clears the active PostgreSQL pool (useful in tests).
func SetPostgresPool(pool *postgres.Pool) {
	pgMu.Lock()
	globalPG = pool
	pgMu.Unlock()
}

// ClosePostgres cleanly closes the shared PostgreSQL pool if initialized.
func ClosePostgres() {
	pgMu.Lock()
	if globalPG != nil {
		globalPG.Close()
		globalPG = nil
	}
	pgMu.Unlock()
}

// PostgresActive returns true when shared PostgreSQL persistence is enabled.
func PostgresActive() bool {
	pgMu.RLock()
	defer pgMu.RUnlock()
	return globalPG != nil
}

func getPG() *postgres.Pool {
	pgMu.RLock()
	defer pgMu.RUnlock()
	return globalPG
}

// TryAcquireLease atomically acquires or renews a distributed lease in PostgreSQL (or process memory when no DB is configured).
func TryAcquireLease(ctx context.Context, leaseKey, holderID string, ttl time.Duration) (bool, error) {
	now := time.Now().UnixMilli()
	exp := now + ttl.Milliseconds()

	if pg := getPG(); pg != nil {
		rows, err := pg.Query(ctx,
			`INSERT INTO gondolier_leases (lease_key, holder_id, expires_at)
			 VALUES ($1::text, $2::text, $3::bigint)
			 ON CONFLICT (lease_key) DO UPDATE
			 SET holder_id = EXCLUDED.holder_id, expires_at = EXCLUDED.expires_at
			 WHERE gondolier_leases.expires_at < $4::bigint OR gondolier_leases.holder_id = EXCLUDED.holder_id
			 RETURNING holder_id`,
			leaseKey, holderID, strconv.FormatInt(exp, 10), strconv.FormatInt(now, 10),
		)
		if err != nil {
			return false, err
		}
		return len(rows) > 0 && len(rows[0]) > 0 && rows[0][0] == holderID, nil
	}

	pgMu.Lock()
	defer pgMu.Unlock()
	cur, exists := memLeases[leaseKey]
	if !exists || cur.expiresAt < now || cur.holder == holderID {
		memLeases[leaseKey] = leaseEntry{holder: holderID, expiresAt: exp}
		return true, nil
	}
	return false, nil
}

// ReleaseLease releases a distributed lease if currently owned by holderID.
func ReleaseLease(ctx context.Context, leaseKey, holderID string) {
	if pg := getPG(); pg != nil {
		_, _ = pg.Exec(ctx,
			`DELETE FROM gondolier_leases WHERE lease_key = $1::text AND holder_id = $2::text`,
			leaseKey, holderID,
		)
		return
	}
	pgMu.Lock()
	if cur, ok := memLeases[leaseKey]; ok && cur.holder == holderID {
		delete(memLeases, leaseKey)
	}
	pgMu.Unlock()
}

// Store is a thread-safe, versioned generic document store backed by PostgreSQL, JSON disk files, or memory.
type Store[T any] struct {
	mu        sync.RWMutex
	path      string
	namespace string
	usePG     bool
	items     map[string]T
	history   map[string][]T
}

type persistedState[T any] struct {
	Items   map[string]T   `json:"items"`
	History map[string][]T `json:"history,omitempty"`
}

// New creates or loads a Store. When dir != "" and PostgreSQL is configured, items persist in PostgreSQL.
func New[T any](dir, filename string) (*Store[T], error) {
	s := &Store[T]{
		items:     make(map[string]T),
		history:   make(map[string][]T),
		namespace: filepath.Base(dir) + "/" + filename,
	}
	if dir != "" && getPG() != nil {
		s.usePG = true
		return s, nil
	}
	if dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
		s.path = filepath.Join(dir, filename)
		if data, err := os.ReadFile(s.path); err == nil && len(data) > 0 {
			var ps persistedState[T]
			if err := json.Unmarshal(data, &ps); err == nil {
				if ps.Items != nil {
					s.items = ps.Items
				}
				if ps.History != nil {
					s.history = ps.History
				}
			}
		}
	}
	return s, nil
}

// Put stores an item under key, appending the new revision to its version history.
func (s *Store[T]) Put(key string, val T) error {
	if s.usePG {
		if pg := getPG(); pg != nil {
			b, err := json.Marshal(val)
			if err != nil {
				return err
			}
			now := strconv.FormatInt(time.Now().UnixMilli(), 10)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if _, err := pg.Exec(ctx,
				`INSERT INTO gondolier_kv (namespace, item_key, payload, updated_at)
				 VALUES ($1::text, $2::text, $3::jsonb, $4::bigint)
				 ON CONFLICT (namespace, item_key) DO UPDATE
				 SET payload = EXCLUDED.payload, updated_at = EXCLUDED.updated_at`,
				s.namespace, key, string(b), now,
			); err != nil {
				return err
			}
			_, _ = pg.Exec(ctx,
				`INSERT INTO gondolier_kv_history (namespace, item_key, payload, created_at)
				 VALUES ($1::text, $2::text, $3::jsonb, $4::bigint)`,
				s.namespace, key, string(b), now,
			)
			_, _ = pg.Exec(ctx,
				`DELETE FROM gondolier_kv_history
				 WHERE namespace = $1::text AND item_key = $2::text
				   AND id NOT IN (
				     SELECT id FROM gondolier_kv_history
				     WHERE namespace = $1::text AND item_key = $2::text
				     ORDER BY id DESC LIMIT 50
				   )`,
				s.namespace, key,
			)
			return nil
		}
	}

	cloned := cloneValue(val)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.items[key] = cloned
	s.history[key] = append(s.history[key], cloneValue(cloned))
	if len(s.history[key]) > 50 {
		s.history[key] = s.history[key][len(s.history[key])-50:]
	}
	return s.flushLocked()
}

// PutNoHistory stores an item without growing history (useful for rapidly mutating runtime executions).
func (s *Store[T]) PutNoHistory(key string, val T) error {
	if s.usePG {
		if pg := getPG(); pg != nil {
			b, err := json.Marshal(val)
			if err != nil {
				return err
			}
			now := strconv.FormatInt(time.Now().UnixMilli(), 10)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, err = pg.Exec(ctx,
				`INSERT INTO gondolier_kv (namespace, item_key, payload, updated_at)
				 VALUES ($1::text, $2::text, $3::jsonb, $4::bigint)
				 ON CONFLICT (namespace, item_key) DO UPDATE
				 SET payload = EXCLUDED.payload, updated_at = EXCLUDED.updated_at`,
				s.namespace, key, string(b), now,
			)
			return err
		}
	}

	cloned := cloneValue(val)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.items[key] = cloned
	return s.flushLocked()
}

// Get retrieves an isolated copy of an item by key.
func (s *Store[T]) Get(key string) (T, bool) {
	var zero T
	if s.usePG {
		if pg := getPG(); pg != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			rows, err := pg.Query(ctx,
				`SELECT payload::text FROM gondolier_kv WHERE namespace = $1::text AND item_key = $2::text`,
				s.namespace, key,
			)
			if err != nil || len(rows) == 0 || len(rows[0]) == 0 {
				return zero, false
			}
			var out T
			if err := json.Unmarshal([]byte(rows[0][0]), &out); err != nil {
				return zero, false
			}
			return out, true
		}
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.items[key]
	if !ok {
		return zero, false
	}
	return cloneValue(v), true
}

// Delete removes an item by key.
func (s *Store[T]) Delete(key string) error {
	if s.usePG {
		if pg := getPG(); pg != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			_, err := pg.Exec(ctx,
				`DELETE FROM gondolier_kv WHERE namespace = $1::text AND item_key = $2::text`,
				s.namespace, key,
			)
			return err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.items, key)
	return s.flushLocked()
}

// List returns isolated copies of all items sorted by key.
func (s *Store[T]) List() []T {
	if s.usePG {
		if pg := getPG(); pg != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			rows, err := pg.Query(ctx,
				`SELECT payload::text FROM gondolier_kv WHERE namespace = $1::text ORDER BY item_key ASC`,
				s.namespace,
			)
			if err != nil {
				return []T{}
			}
			out := make([]T, 0, len(rows))
			for _, r := range rows {
				if len(r) == 0 {
					continue
				}
				var v T
				if json.Unmarshal([]byte(r[0]), &v) == nil {
					out = append(out, v)
				}
			}
			return out
		}
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	keys := make([]string, 0, len(s.items))
	for k := range s.items {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]T, 0, len(keys))
	for _, k := range keys {
		out = append(out, cloneValue(s.items[k]))
	}
	return out
}

// All returns isolated copies of all items keyed by their store key.
func (s *Store[T]) All() map[string]T {
	if s.usePG {
		if pg := getPG(); pg != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			rows, err := pg.Query(ctx,
				`SELECT item_key, payload::text FROM gondolier_kv WHERE namespace = $1::text ORDER BY item_key ASC`,
				s.namespace,
			)
			if err != nil {
				return map[string]T{}
			}
			out := make(map[string]T, len(rows))
			for _, r := range rows {
				if len(r) < 2 {
					continue
				}
				var v T
				if json.Unmarshal([]byte(r[1]), &v) == nil {
					out[r[0]] = v
				}
			}
			return out
		}
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string]T, len(s.items))
	for k, v := range s.items {
		out[k] = cloneValue(v)
	}
	return out
}

// Keys returns all keys in the store sorted lexicographically.
func (s *Store[T]) Keys() []string {
	all := s.All()
	keys := make([]string, 0, len(all))
	for k := range all {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// History returns isolated copies of the revision history for a key (newest first, matching Archivio).
func (s *Store[T]) History(key string, limit int) []T {
	if limit <= 0 {
		limit = 20
	}
	if s.usePG {
		if pg := getPG(); pg != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			rows, err := pg.Query(ctx,
				`SELECT payload::text FROM gondolier_kv_history
				 WHERE namespace = $1::text AND item_key = $2::text
				 ORDER BY id DESC LIMIT $3::int`,
				s.namespace, key, strconv.Itoa(limit),
			)
			if err != nil {
				return nil
			}
			out := make([]T, 0, len(rows))
			for _, r := range rows {
				if len(r) == 0 {
					continue
				}
				var v T
				if json.Unmarshal([]byte(r[0]), &v) == nil {
					out = append(out, v)
				}
			}
			return out
		}
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	h := s.history[key]
	if len(h) == 0 {
		return nil
	}
	n := len(h)
	if limit < n {
		n = limit
	}
	out := make([]T, 0, n)
	for i := len(h) - 1; i >= len(h)-n; i-- {
		out = append(out, cloneValue(h[i]))
	}
	return out
}

// Count returns the number of stored items.
func (s *Store[T]) Count() int {
	if s.usePG {
		if pg := getPG(); pg != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			rows, err := pg.Query(ctx,
				`SELECT COUNT(*)::text FROM gondolier_kv WHERE namespace = $1::text`,
				s.namespace,
			)
			if err == nil && len(rows) > 0 && len(rows[0]) > 0 {
				n, _ := strconv.Atoi(rows[0][0])
				return n
			}
			return 0
		}
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.items)
}

func cloneValue[T any](v T) T {
	b, err := json.Marshal(v)
	if err != nil {
		return v
	}
	var out T
	if err := json.Unmarshal(b, &out); err != nil {
		return v
	}
	return out
}

func (s *Store[T]) flushLocked() error {
	if s.path == "" {
		return nil
	}
	data, err := json.MarshalIndent(persistedState[T]{
		Items:   s.items,
		History: s.history,
	}, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}
