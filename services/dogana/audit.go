package dogana

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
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

const (
	defaultAuditMaxEntries    = 10000
	defaultAuditPruneInterval = 5 * time.Minute
	auditPruneBatchSlack      = 100
	auditGenesisHash          = "0000000000000000000000000000000000000000000000000000000000000000"
)

// AuditRecord captures a security-relevant event in Dogana without storing request bodies or secrets.
// Seq, PrevHash, and Hash form a tamper-evident SHA-256 hash chain.
type AuditRecord struct {
	ID        string   `json:"id"`
	Seq       int64    `json:"seq"`
	PrevHash  string   `json:"prevHash"`
	Hash      string   `json:"hash"`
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

// AuditVerifyResult reports the integrity status of the audit hash chain.
type AuditVerifyResult struct {
	Valid       bool   `json:"valid"`
	Total       int    `json:"total"`
	LastSeq     int64  `json:"lastSeq"`
	LastHash    string `json:"lastHash,omitempty"`
	BrokenAtSeq int64  `json:"brokenAtSeq,omitempty"`
	Error       string `json:"error,omitempty"`
}

type auditLogger struct {
	mu            sync.Mutex
	store         *storage.Store[AuditRecord]
	retentionDays int
	maxEntries    int
	pruneInterval time.Duration
	lastSeq       int64
	lastHash      string
	count         int
	lastPrune     time.Time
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
	al := &auditLogger{
		store:         st,
		retentionDays: retentionDays,
		maxEntries:    defaultAuditMaxEntries,
		pruneInterval: defaultAuditPruneInterval,
		lastHash:      auditGenesisHash,
		lastPrune:     time.Now().UTC(),
	}
	existing := st.List()
	al.count = len(existing)
	for _, r := range existing {
		if r.Seq > al.lastSeq {
			al.lastSeq = r.Seq
			if r.Hash != "" {
				al.lastHash = r.Hash
			}
		}
	}
	return al
}

func computeAuditHash(r AuditRecord) string {
	h := sha256.New()
	fmt.Fprintf(h, "%d|%d|%s|%s|%s|%s|%d|%s|%s|%s",
		r.Seq, r.Timestamp, r.User, r.Method, r.Route, r.Resource, r.Status, r.Result, r.RequestID, r.PrevHash)
	return hex.EncodeToString(h.Sum(nil))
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

	if a.store.UsingPostgres() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		seq, prevHash, hash, usedPG, err := a.store.AppendAuditChainPG(
			ctx, rec.ID, rec.Timestamp, auditGenesisHash,
			func(nextSeq int64, pHash string) ([]byte, string, error) {
				rec.Seq = nextSeq
				rec.PrevHash = pHash
				rec.Hash = computeAuditHash(rec)
				b, mErr := json.Marshal(rec)
				return b, rec.Hash, mErr
			},
		)
		cancel()
		if usedPG && err == nil {
			rec.Seq = seq
			rec.PrevHash = prevHash
			rec.Hash = hash
			a.mu.Lock()
			if seq > a.lastSeq {
				a.lastSeq = seq
				a.lastHash = hash
			}
			a.count++
			if a.shouldPruneLocked(now) {
				a.pruneLocked(now)
			}
			a.mu.Unlock()
		} else {
			// Fallback to local mutex path if PG unexpectedly failed.
			a.recordLocal(&rec, now)
		}
	} else {
		a.recordLocal(&rec, now)
	}

	slog.Info("audit",
		"audit_id", rec.ID,
		"seq", rec.Seq,
		"hash", rec.Hash,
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

// VerifyChain validates the SHA-256 hash chain across all retained audit records.
func (a *auditLogger) VerifyChain() AuditVerifyResult {
	if a == nil || a.store == nil {
		return AuditVerifyResult{Valid: true}
	}
	a.mu.Lock()
	all := a.store.List()
	a.mu.Unlock()

	sort.Slice(all, func(i, j int) bool {
		return all[i].Seq < all[j].Seq
	})
	res := AuditVerifyResult{Valid: true, Total: len(all)}
	for i, r := range all {
		expected := computeAuditHash(r)
		if r.Hash != expected {
			return AuditVerifyResult{
				Valid:       false,
				Total:       len(all),
				BrokenAtSeq: r.Seq,
				Error:       fmt.Sprintf("hash mismatch at seq %d", r.Seq),
			}
		}
		if i > 0 && r.Seq == all[i-1].Seq+1 && r.PrevHash != all[i-1].Hash {
			return AuditVerifyResult{
				Valid:       false,
				Total:       len(all),
				BrokenAtSeq: r.Seq,
				Error:       fmt.Sprintf("broken chain link between seq %d and %d", all[i-1].Seq, r.Seq),
			}
		}
		res.LastSeq = r.Seq
		res.LastHash = r.Hash
	}
	return res
}

func (a *auditLogger) shouldPruneLocked(now time.Time) bool {
	interval := a.pruneInterval
	if interval <= 0 {
		interval = defaultAuditPruneInterval
	}
	if now.Sub(a.lastPrune) >= interval {
		return true
	}
	if a.maxEntries > 0 {
		slack := 0
		if a.maxEntries >= 1000 {
			slack = auditPruneBatchSlack
		}
		if a.count > a.maxEntries+slack {
			return true
		}
	}
	return false
}

func (a *auditLogger) recordLocal(rec *AuditRecord, now time.Time) {
	a.mu.Lock()
	a.lastSeq++
	rec.Seq = a.lastSeq
	rec.PrevHash = a.lastHash
	rec.Hash = computeAuditHash(*rec)
	a.lastHash = rec.Hash
	_ = a.store.PutNoHistory(rec.ID, *rec)
	a.count++
	if a.shouldPruneLocked(now) {
		a.pruneLocked(now)
	}
	a.mu.Unlock()
}

func (a *auditLogger) pruneLocked(now time.Time) {
	a.lastPrune = now
	maxAge := time.Duration(a.retentionDays) * 24 * time.Hour
	deleted := a.store.Prune(a.maxEntries, maxAge, func(r AuditRecord) int64 { return r.Timestamp }, nil)
	if deleted > 0 {
		if a.count > deleted {
			a.count -= deleted
		} else {
			a.count = a.store.Count()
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

func (s *Server) handleVerifyAudit(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, s.audit.VerifyChain())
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
