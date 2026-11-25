package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"
)

// BackupKVRow represents one row from gondolier_kv.
type BackupKVRow struct {
	Namespace string          `json:"namespace"`
	ItemKey   string          `json:"itemKey"`
	Payload   json.RawMessage `json:"payload"`
	UpdatedAt int64           `json:"updatedAt"`
}

// BackupHistoryRow represents one row from gondolier_kv_history.
type BackupHistoryRow struct {
	Namespace string          `json:"namespace"`
	ItemKey   string          `json:"itemKey"`
	Payload   json.RawMessage `json:"payload"`
	CreatedAt int64           `json:"createdAt"`
}

// BackupDump holds a portable JSON dump of all Gondolier PostgreSQL tables.
type BackupDump struct {
	Version    string             `json:"version"`
	ExportedAt string             `json:"exportedAt"`
	KV         []BackupKVRow      `json:"kv"`
	History    []BackupHistoryRow `json:"history"`
}

// BackupRestoreStats reports how many rows were restored into PostgreSQL.
type BackupRestoreStats struct {
	KVRows      int  `json:"kvRows"`
	HistoryRows int  `json:"historyRows"`
	Replaced    bool `json:"replaced"`
}

// ExportBackup reads all rows from gondolier_kv and gondolier_kv_history into a portable JSON structure.
func (p *Pool) ExportBackup(ctx context.Context) (BackupDump, error) {
	dump := BackupDump{
		Version:    "1",
		ExportedAt: time.Now().UTC().Format(time.RFC3339),
		KV:         make([]BackupKVRow, 0),
		History:    make([]BackupHistoryRow, 0),
	}

	kvRows, err := p.Query(ctx, `SELECT namespace, item_key, payload::text, updated_at::text FROM gondolier_kv ORDER BY namespace, item_key`)
	if err != nil {
		return dump, fmt.Errorf("export gondolier_kv: %w", err)
	}
	for _, r := range kvRows {
		if len(r) < 4 {
			continue
		}
		ts, _ := strconv.ParseInt(r[3], 10, 64)
		dump.KV = append(dump.KV, BackupKVRow{
			Namespace: r[0],
			ItemKey:   r[1],
			Payload:   json.RawMessage(r[2]),
			UpdatedAt: ts,
		})
	}

	histRows, err := p.Query(ctx, `SELECT namespace, item_key, payload::text, created_at::text FROM gondolier_kv_history ORDER BY id ASC`)
	if err != nil {
		return dump, fmt.Errorf("export gondolier_kv_history: %w", err)
	}
	for _, r := range histRows {
		if len(r) < 4 {
			continue
		}
		ts, _ := strconv.ParseInt(r[3], 10, 64)
		dump.History = append(dump.History, BackupHistoryRow{
			Namespace: r[0],
			ItemKey:   r[1],
			Payload:   json.RawMessage(r[2]),
			CreatedAt: ts,
		})
	}
	return dump, nil
}

// RestoreBackup writes a BackupDump into PostgreSQL. When replace is true, existing KV and history rows are cleared first.
func (p *Pool) RestoreBackup(ctx context.Context, dump BackupDump, replace bool) (BackupRestoreStats, error) {
	stats := BackupRestoreStats{Replaced: replace}
	if replace {
		if _, err := p.Exec(ctx, `DELETE FROM gondolier_kv`); err != nil {
			return stats, fmt.Errorf("clear gondolier_kv: %w", err)
		}
		if _, err := p.Exec(ctx, `DELETE FROM gondolier_kv_history`); err != nil {
			return stats, fmt.Errorf("clear gondolier_kv_history: %w", err)
		}
	}
	for _, row := range dump.KV {
		_, err := p.Exec(ctx,
			`INSERT INTO gondolier_kv (namespace, item_key, payload, updated_at)
			 VALUES ($1::text, $2::text, $3::jsonb, $4::bigint)
			 ON CONFLICT (namespace, item_key) DO UPDATE
			 SET payload = EXCLUDED.payload, updated_at = EXCLUDED.updated_at`,
			row.Namespace, row.ItemKey, string(row.Payload), strconv.FormatInt(row.UpdatedAt, 10),
		)
		if err != nil {
			return stats, fmt.Errorf("restore kv %s/%s: %w", row.Namespace, row.ItemKey, err)
		}
		stats.KVRows++
	}
	for _, row := range dump.History {
		_, err := p.Exec(ctx,
			`INSERT INTO gondolier_kv_history (namespace, item_key, payload, created_at)
			 VALUES ($1::text, $2::text, $3::jsonb, $4::bigint)`,
			row.Namespace, row.ItemKey, string(row.Payload), strconv.FormatInt(row.CreatedAt, 10),
		)
		if err != nil {
			return stats, fmt.Errorf("restore history %s/%s: %w", row.Namespace, row.ItemKey, err)
		}
		stats.HistoryRows++
	}
	return stats, nil
}
