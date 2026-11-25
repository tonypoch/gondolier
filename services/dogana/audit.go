package dogana

import (
	"fmt"
	"log/slog"
	"net/http"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/storage"
)

const defaultAuditMaxEntries = 10000

// AuditRecord captures a security-relevant event in Dogana without storing request bodies or secrets.
type AuditRecord struct {
	ID        string   `json:"id"`
	Time      string   `json:"time"`
	Timestamp int64    `json:"timestamp"`
	User      string   `json:"user"`
	Roles     []string `json:"roles,omitempty"`
	SourceIP  string   `json:"sourceIp"`
	Method    string   `json:"method"`
	Route     string   `json:"route"`
	Resource  string   `json:"resource,omitempty"`
	Status    int      `json:"status"`
	Result    string   `json:"result"` // allow, deny, login, logout, error
	RequestID string   `json:"requestId,omitempty"`
}

type auditLogger struct {
	mu            sync.Mutex
	store         *storage.Store[AuditRecord]
	retentionDays int
	maxEntries    int
}

func newAuditLogger(dataDir string, retentionDays int) *auditLogger {
	dir := ""
	if dataDir != "" {
		dir = filepath.Join(dataDir, "dogana")
	}
	if retentionDays <= 0 {
		retentionDays = 30
	}
	st, err := storage.New[AuditRecord](dir, "audit.json")
	if err != nil {
		// Fall back to in-memory store if disk path is unavailable.
		st, _ = storage.New[AuditRecord]("", "audit.json")
	}
	return &auditLogger{
		store:         st,
		retentionDays: retentionDays,
		maxEntries:    defaultAuditMaxEntries,
	}
}

func (a *auditLogger) Record(rec AuditRecord) {
	if a == nil || a.store == nil {
		return
	}
	now := time.Now().UTC()
	if rec.Timestamp == 0 {
		rec.Timestamp = now.UnixMilli()
	}
	if rec.Time == "" {
		rec.Time = now.Format(time.RFC3339Nano)
	}
	if rec.ID == "" {
		rec.ID = fmt.Sprintf("%020d-%s", now.UnixNano(), httpx.NewID()[:8])
	}

	a.mu.Lock()
	_ = a.store.PutNoHistory(rec.ID, rec)
	a.pruneLocked(now)
	a.mu.Unlock()

	slog.Info("audit",
		"audit_id", rec.ID,
		"user", rec.User,
		"roles", rec.Roles,
		"source_ip", rec.SourceIP,
		"method", rec.Method,
		"route", rec.Route,
		"resource", rec.Resource,
		"status", rec.Status,
		"result", rec.Result,
		"request_id", rec.RequestID,
	)
}

func (a *auditLogger) pruneLocked(now time.Time) {
	cutoff := now.Add(-time.Duration(a.retentionDays) * 24 * time.Hour).UnixMilli()
	all := a.store.List()
	if len(all) == 0 {
		return
	}
	// Remove records older than retention window.
	kept := make([]AuditRecord, 0, len(all))
	for _, r := range all {
		if r.Timestamp < cutoff {
			_ = a.store.Delete(r.ID)
			continue
		}
		kept = append(kept, r)
	}
	// Enforce max entries cap (oldest first since IDs are timestamp-prefixed).
	if len(kept) > a.maxEntries {
		excess := len(kept) - a.maxEntries
		for i := 0; i < excess; i++ {
			_ = a.store.Delete(kept[i].ID)
		}
	}
}

func (a *auditLogger) Query(app, user string, sinceMs int64, limit int) []AuditRecord {
	if a == nil || a.store == nil {
		return []AuditRecord{}
	}
	if limit <= 0 || limit > 1000 {
		limit = 200
	}
	all := a.store.List()
	// Sort newest first.
	sort.Slice(all, func(i, j int) bool {
		if all[i].Timestamp != all[j].Timestamp {
			return all[i].Timestamp > all[j].Timestamp
		}
		return all[i].ID > all[j].ID
	})

	out := make([]AuditRecord, 0, min(limit, len(all)))
	for _, r := range all {
		if app != "" && !strings.EqualFold(r.Resource, app) {
			continue
		}
		if user != "" && r.User != user {
			continue
		}
		if sinceMs > 0 && r.Timestamp < sinceMs {
			continue
		}
		out = append(out, r)
		if len(out) >= limit {
			break
		}
	}
	return out
}

func (s *Server) handleListAudit(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	app := strings.TrimSpace(q.Get("app"))
	user := strings.TrimSpace(q.Get("user"))
	var sinceMs int64
	if raw := strings.TrimSpace(q.Get("since")); raw != "" {
		if t, err := time.Parse(time.RFC3339, raw); err == nil {
			sinceMs = t.UnixMilli()
		} else if ms, err := strconv.ParseInt(raw, 10, 64); err == nil {
			sinceMs = ms
		}
	}
	limit := 200
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			limit = n
		}
	}
	httpx.WriteJSON(w, http.StatusOK, s.audit.Query(app, user, sinceMs, limit))
}

func (s *Server) recordAudit(r *http.Request, roles []string, route, resource string, status int, result string) {
	if s.audit == nil {
		return
	}
	reqID := r.Header.Get(httpx.HeaderRequestID)
	s.audit.Record(AuditRecord{
		User:      httpx.UserFromRequest(r),
		Roles:     roles,
		SourceIP:  httpx.ClientIP(r),
		Method:    r.Method,
		Route:     route,
		Resource:  resource,
		Status:    status,
		Result:    result,
		RequestID: reqID,
	})
}
