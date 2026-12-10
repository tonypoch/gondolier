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

// Namespace returns the store's storage namespace (e.g. "dogana/audit.json").
func (s *Store[T]) Namespace() string {
	return s.namespace
}

// UsingPostgres reports whether this store persists directly in PostgreSQL.
func (s *Store[T]) UsingPostgres() bool {
	return s.usePG && getPG() != nil
}

// AppendAuditChainPG atomically reserves the next monotonic sequence number and previous hash
// in PostgreSQL (safe across concurrent multi-replica pods), builds the record payload, inserts it
// into gondolier_kv, and advances gondolier_audit_head inside a single database transaction.
// Returns usedPG=false when PostgreSQL is not active.
func (s *Store[T]) AppendAuditChainPG(
	ctx context.Context,
	itemKey string,
	timestampMs int64,
	genesisHash string,
	build func(seq int64, prevHash string) (payload []byte, hash string, err error),
) (seq int64, prevHash, hash string, usedPG bool, err error) {
	if !s.usePG {
		return 0, "", "", false, nil
	}
	pg := getPG()
	if pg == nil {
		return 0, "", "", false, nil
	}
	nowStr := strconv.FormatInt(timestampMs, 10)
	err = pg.WithTx(ctx, func(tx *postgres.Tx) error {
		if _, txErr := tx.Exec(ctx,
			`INSERT INTO gondolier_audit_head (id, seq, last_hash, updated_at)
			 VALUES (1, 0, $1::text, $2::bigint)
			 ON CONFLICT (id) DO NOTHING`,
			genesisHash, nowStr,
		); txErr != nil {
			return txErr
		}
		rows, txErr := tx.Query(ctx, `SELECT seq::text, last_hash FROM gondolier_audit_head WHERE id = 1 FOR UPDATE`)
		if txErr != nil {
			return txErr
		}
		var curSeq int64
		curHash := genesisHash
		if len(rows) > 0 && len(rows[0]) >= 2 {
			curSeq, _ = strconv.ParseInt(rows[0][0], 10, 64)
			if rows[0][1] != "" {
				curHash = rows[0][1]
			}
		}
		// Seed head from existing pre-migration records if audit_head starts at 0.
		if curSeq == 0 {
			seedRows, seedErr := tx.Query(ctx,
				`SELECT (payload->>'seq')::bigint::text, COALESCE(payload->>'hash', '')
				 FROM gondolier_kv
				 WHERE namespace = $1::text AND payload ? 'seq'
				 ORDER BY (payload->>'seq')::bigint DESC
				 LIMIT 1`,
				s.namespace,
			)
			if seedErr == nil && len(seedRows) > 0 && len(seedRows[0]) >= 2 {
				if existingSeq, parseErr := strconv.ParseInt(seedRows[0][0], 10, 64); parseErr == nil && existingSeq > 0 {
					curSeq = existingSeq
					if seedRows[0][1] != "" {
						curHash = seedRows[0][1]
					}
				}
			}
		}

		nextSeq := curSeq + 1
		payload, nextHash, bErr := build(nextSeq, curHash)
		if bErr != nil {
			return bErr
		}
		if _, txErr := tx.Exec(ctx,
			`INSERT INTO gondolier_kv (namespace, item_key, payload, updated_at)
			 VALUES ($1::text, $2::text, $3::jsonb, $4::bigint)
			 ON CONFLICT (namespace, item_key) DO UPDATE
			 SET payload = EXCLUDED.payload, updated_at = EXCLUDED.updated_at`,
			s.namespace, itemKey, string(payload), nowStr,
		); txErr != nil {
			return txErr
		}
		if _, txErr := tx.Exec(ctx,
			`UPDATE gondolier_audit_head
			 SET seq = $1::bigint, last_hash = $2::text, updated_at = $3::bigint
			 WHERE id = 1`,
			strconv.FormatInt(nextSeq, 10), nextHash, nowStr,
		); txErr != nil {
			return txErr
		}
		seq = nextSeq
		prevHash = curHash
		hash = nextHash
		return nil
	})
	return seq, prevHash, hash, true, err
}

// Prune deletes items older than maxAge and trims the oldest items beyond maxEntries.
// When keep != nil, items for which keep(item) returns true are never deleted.
// On PostgreSQL with keep == nil, pruning runs natively in SQL without loading rows into memory.
func (s *Store[T]) Prune(maxEntries int, maxAge time.Duration, tsOf func(T) int64, keep func(T) bool) int {
	now := time.Now().UTC()
	var cutoff int64
	if maxAge > 0 {
		cutoff = now.Add(-maxAge).UnixMilli()
	}

	if s.usePG {
		if pg := getPG(); pg != nil {
			if keep == nil {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				deleted := 0
				if cutoff > 0 {
					if tag, err := pg.Exec(ctx,
						`DELETE FROM gondolier_kv WHERE namespace = $1::text AND updated_at < $2::bigint`,
						s.namespace, strconv.FormatInt(cutoff, 10),
					); err == nil {
						deleted += parseDeleteTag(tag)
					}
				}
				if maxEntries > 0 {
					if tag, err := pg.Exec(ctx,
						`DELETE FROM gondolier_kv
						 WHERE namespace = $1::text
						   AND item_key NOT IN (
						     SELECT item_key FROM gondolier_kv
						     WHERE namespace = $1::text
						     ORDER BY updated_at DESC, item_key DESC
						     LIMIT $2::int
						   )`,
						s.namespace, strconv.Itoa(maxEntries),
					); err == nil {
						deleted += parseDeleteTag(tag)
					}
				}
				return deleted
			}

			// Filtered PostgreSQL pruning (e.g., protect active executions).
			all := s.All()
			type cand struct {
				key string
				ts  int64
			}
			var prunable []cand
			protected := 0
			deleted := 0
			for k, v := range all {
				if keep(v) {
					protected++
					continue
				}
				ts := int64(0)
				if tsOf != nil {
					ts = tsOf(v)
				}
				if cutoff > 0 && ts > 0 && ts < cutoff {
					if err := s.Delete(k); err == nil {
						deleted++
					}
					continue
				}
				prunable = append(prunable, cand{key: k, ts: ts})
			}
			if maxEntries > 0 && protected+len(prunable) > maxEntries {
				sort.Slice(prunable, func(i, j int) bool {
					if prunable[i].ts != prunable[j].ts {
						return prunable[i].ts < prunable[j].ts
					}
					return prunable[i].key < prunable[j].key
				})
				excess := protected + len(prunable) - maxEntries
				if excess > len(prunable) {
					excess = len(prunable)
				}
				for i := 0; i < excess; i++ {
					if err := s.Delete(prunable[i].key); err == nil {
						deleted++
					}
				}
			}
			return deleted
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	type cand struct {
		key string
		ts  int64
	}
	var prunable []cand
	protected := 0
	deleted := 0
	for k, v := range s.items {
		if keep != nil && keep(v) {
			protected++
			continue
		}
		ts := int64(0)
		if tsOf != nil {
			ts = tsOf(v)
		}
		if cutoff > 0 && ts > 0 && ts < cutoff {
			delete(s.items, k)
			deleted++
			continue
		}
		prunable = append(prunable, cand{key: k, ts: ts})
	}
	if maxEntries > 0 && protected+len(prunable) > maxEntries {
		sort.Slice(prunable, func(i, j int) bool {
			if prunable[i].ts != prunable[j].ts {
				return prunable[i].ts < prunable[j].ts
			}
			return prunable[i].key < prunable[j].key
		})
		excess := protected + len(prunable) - maxEntries
		if excess > len(prunable) {
			excess = len(prunable)
		}
		for i := 0; i < excess; i++ {
			delete(s.items, prunable[i].key)
			deleted++
		}
	}
	if deleted > 0 {
		_ = s.flushLocked()
	}
	return deleted
}

func parseDeleteTag(tag string) int {
	// PostgreSQL DELETE tag format: "DELETE <count>"
	if len(tag) > 7 && tag[:7] == "DELETE " {
		if n, err := strconv.Atoi(tag[7:]); err == nil {
			return n
		}
	}
	return 0
}

// RetentionPruner throttles retention pruning on high-write stores so pruning runs at most
// once per interval or every N writes.
type RetentionPruner[T any] struct {
	mu          sync.Mutex
	store       *Store[T]
	maxEntries  int
	maxAge      time.Duration
	interval    time.Duration
	everyWrites int
	writes      int
	lastPrune   time.Time
	tsOf        func(T) int64
	keep        func(T) bool
}

// NewRetentionPruner constructs a throttled retention pruner for store.
func NewRetentionPruner[T any](store *Store[T], maxEntries int, maxAge time.Duration, tsOf func(T) int64, keep func(T) bool) *RetentionPruner[T] {
	return &RetentionPruner[T]{
		store:       store,
		maxEntries:  maxEntries,
		maxAge:      maxAge,
		interval:    5 * time.Minute,
		everyWrites: 100,
		lastPrune:   time.Now().UTC(),
		tsOf:        tsOf,
		keep:        keep,
	}
}

// RecordWrite increments the write counter and triggers pruning if the write or time threshold is reached.
func (p *RetentionPruner[T]) RecordWrite() int {
	if p == nil || p.store == nil || (p.maxEntries <= 0 && p.maxAge <= 0) {
		return 0
	}
	now := time.Now().UTC()
	p.mu.Lock()
	p.writes++
	due := p.writes >= p.everyWrites || now.Sub(p.lastPrune) >= p.interval
	if !due {
		p.mu.Unlock()
		return 0
	}
	p.writes = 0
	p.lastPrune = now
	p.mu.Unlock()
	return p.store.Prune(p.maxEntries, p.maxAge, p.tsOf, p.keep)
}

// EnvInt returns a positive integer from env var name or def when unset/invalid.
func EnvInt(name string, def int) int {
	if raw := os.Getenv(name); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			return n
		}
	}
	return def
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
