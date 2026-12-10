package postgres

import (
	"context"
	"fmt"
	"strconv"
	"time"
)

// Migration represents a versioned, forward-only PostgreSQL schema migration.
type Migration struct {
	Version int
	Name    string
	Stmts   []string
}

// SchemaMigrations is the ordered list of Gondolier database migrations.
var SchemaMigrations = []Migration{
	{
		Version: 1,
		Name:    "create_gondolier_kv",
		Stmts: []string{
			`CREATE TABLE IF NOT EXISTS gondolier_kv (
				namespace  TEXT NOT NULL,
				item_key   TEXT NOT NULL,
				payload    JSONB NOT NULL,
				updated_at BIGINT NOT NULL,
				PRIMARY KEY (namespace, item_key)
			)`,
		},
	},
	{
		Version: 2,
		Name:    "create_gondolier_kv_history",
		Stmts: []string{
			`CREATE TABLE IF NOT EXISTS gondolier_kv_history (
				id         BIGSERIAL PRIMARY KEY,
				namespace  TEXT NOT NULL,
				item_key   TEXT NOT NULL,
				payload    JSONB NOT NULL,
				created_at BIGINT NOT NULL
			)`,
			`CREATE INDEX IF NOT EXISTS idx_gondolier_kv_hist_ns_key ON gondolier_kv_history (namespace, item_key, id DESC)`,
		},
	},
	{
		Version: 3,
		Name:    "create_gondolier_leases",
		Stmts: []string{
			`CREATE TABLE IF NOT EXISTS gondolier_leases (
				lease_key  TEXT PRIMARY KEY,
				holder_id  TEXT NOT NULL,
				expires_at BIGINT NOT NULL
			)`,
		},
	},
	{
		Version: 4,
		Name:    "create_gondolier_audit_head",
		Stmts: []string{
			`CREATE TABLE IF NOT EXISTS gondolier_audit_head (
				id         INT PRIMARY KEY,
				seq        BIGINT NOT NULL,
				last_hash  TEXT NOT NULL,
				updated_at BIGINT NOT NULL
			)`,
		},
	},
	{
		Version: 5,
		Name:    "index_gondolier_kv_ns_updated",
		Stmts: []string{
			`CREATE INDEX IF NOT EXISTS idx_gondolier_kv_ns_updated ON gondolier_kv (namespace, updated_at DESC, item_key DESC)`,
		},
	},
}

// ApplyMigrations creates the migration tracking table and applies any pending SchemaMigrations in order.
func (p *Pool) ApplyMigrations(ctx context.Context) error {
	if _, err := p.Exec(ctx, `CREATE TABLE IF NOT EXISTS gondolier_schema_migrations (
		version    INT PRIMARY KEY,
		name       TEXT NOT NULL,
		applied_at BIGINT NOT NULL
	)`); err != nil {
		return fmt.Errorf("create schema migrations table: %w", err)
	}

	applied := make(map[int]bool)
	rows, err := p.Query(ctx, `SELECT version::text FROM gondolier_schema_migrations`)
	if err != nil {
		return fmt.Errorf("query applied migrations: %w", err)
	}
	for _, r := range rows {
		if len(r) == 0 {
			continue
		}
		if v, convErr := strconv.Atoi(r[0]); convErr == nil {
			applied[v] = true
		}
	}

	for _, m := range SchemaMigrations {
		if applied[m.Version] {
			continue
		}
		for _, stmt := range m.Stmts {
			if _, err := p.Exec(ctx, stmt); err != nil {
				return fmt.Errorf("migration v%d (%s): %w", m.Version, m.Name, err)
			}
		}
		if _, err := p.Exec(ctx,
			`INSERT INTO gondolier_schema_migrations (version, name, applied_at)
			 VALUES ($1::int, $2::text, $3::bigint)
			 ON CONFLICT (version) DO NOTHING`,
			strconv.Itoa(m.Version), m.Name, strconv.FormatInt(time.Now().UnixMilli(), 10),
		); err != nil {
			return fmt.Errorf("record migration v%d (%s): %w", m.Version, m.Name, err)
		}
	}
	return nil
}
