package archivio

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"time"

	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
)

// BackupSnapshot represents a full portable JSON backup of Archivio metadata.
type BackupSnapshot struct {
	Version           string                              `json:"version"`
	ExportedAt        string                              `json:"exportedAt"`
	Signature         string                              `json:"signature,omitempty"`
	Applications      map[string]model.Application        `json:"applications"`
	Pipelines         map[string]model.Pipeline           `json:"pipelines"`
	Projects          map[string]model.Project            `json:"projects"`
	ServiceAccounts   map[string]model.ServiceAccount     `json:"serviceAccounts"`
	Notifications     map[string][]model.Notification     `json:"notifications"`
	CanaryConfigs     map[string]model.CanaryConfig       `json:"canaryConfigs"`
	Deliveries        map[string]model.DeliveryConfig     `json:"deliveries"`
	PipelineTemplates map[string]model.PipelineTemplate   `json:"pipelineTemplates"`
	PipelineRepos     map[string]model.PipelineRepository `json:"pipelineRepos"`
}

func backupSigningKey() string {
	if k := strings.TrimSpace(os.Getenv("GONDOLIER_BACKUP_SIGNING_KEY")); k != "" {
		return k
	}
	return strings.TrimSpace(os.Getenv("GONDOLIER_ENCRYPTION_KEY"))
}

func computeBackupSignature(snap BackupSnapshot, key string) (string, error) {
	snap.Signature = ""
	raw, err := json.Marshal(snap)
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, []byte(key))
	mac.Write(raw)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil)), nil
}

// BackupRestoreResult summarizes the outcome of a restore or dry-run.
type BackupRestoreResult struct {
	Mode     string         `json:"mode"`
	DryRun   bool           `json:"dryRun"`
	Restored map[string]int `json:"restored"`
}

func (s *Server) registerBackupRoutes() {
	s.mux.HandleFunc("GET /backup/export", s.handleBackupExport)
	s.mux.HandleFunc("POST /backup/restore", s.handleBackupRestore)
}

func (s *Server) handleBackupExport(w http.ResponseWriter, r *http.Request) {
	snap := BackupSnapshot{
		Version:           "1",
		ExportedAt:        time.Now().UTC().Format(time.RFC3339),
		Applications:      s.apps.All(),
		Pipelines:         s.pipelines.All(),
		Projects:          s.projects.All(),
		ServiceAccounts:   s.serviceAccounts.All(),
		Notifications:     s.notifications.All(),
		CanaryConfigs:     s.canaryConfigs.All(),
		Deliveries:        s.deliveries.All(),
		PipelineTemplates: s.pipelineTemplates.All(),
		PipelineRepos:     s.pipelineRepos.All(),
	}
	if key := backupSigningKey(); key != "" {
		if sig, err := computeBackupSignature(snap, key); err == nil {
			snap.Signature = sig
		}
	}
	httpx.WriteJSON(w, http.StatusOK, snap)
}

func (s *Server) handleBackupRestore(w http.ResponseWriter, r *http.Request) {
	mode := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("mode")))
	if mode == "" {
		mode = "merge"
	}
	if mode != "merge" && mode != "replace" {
		httpx.WriteError(w, http.StatusBadRequest, "mode must be merge or replace")
		return
	}
	dryRun := strings.EqualFold(r.URL.Query().Get("dryRun"), "true") || r.URL.Query().Get("dryRun") == "1"

	var snap BackupSnapshot
	if err := httpx.DecodeJSON(r, &snap); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid backup snapshot: "+err.Error())
		return
	}
	if snap.Version == "" {
		httpx.WriteError(w, http.StatusBadRequest, "backup snapshot missing version field")
		return
	}
	if key := backupSigningKey(); key != "" {
		expected, err := computeBackupSignature(snap, key)
		if err != nil || snap.Signature == "" || !hmac.Equal([]byte(snap.Signature), []byte(expected)) {
			httpx.WriteError(w, http.StatusBadRequest, "backup snapshot HMAC signature missing or invalid")
			return
		}
	}

	counts := map[string]int{
		"applications":      len(snap.Applications),
		"pipelines":         len(snap.Pipelines),
		"projects":          len(snap.Projects),
		"serviceAccounts":   len(snap.ServiceAccounts),
		"notifications":     len(snap.Notifications),
		"canaryConfigs":     len(snap.CanaryConfigs),
		"deliveries":        len(snap.Deliveries),
		"pipelineTemplates": len(snap.PipelineTemplates),
		"pipelineRepos":     len(snap.PipelineRepos),
	}
	if dryRun {
		httpx.WriteJSON(w, http.StatusOK, BackupRestoreResult{Mode: mode, DryRun: true, Restored: counts})
		return
	}

	if mode == "replace" {
		clearStore(s.apps)
		clearStore(s.pipelines)
		clearStore(s.projects)
		clearStore(s.serviceAccounts)
		clearStore(s.notifications)
		clearStore(s.canaryConfigs)
		clearStore(s.deliveries)
		clearStore(s.pipelineTemplates)
		clearStore(s.pipelineRepos)
	}

	for k, v := range snap.Applications {
		if err := s.apps.Put(k, v); err != nil {
			httpx.WriteError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}
	for k, v := range snap.Pipelines {
		if err := s.pipelines.Put(k, v); err != nil {
			httpx.WriteError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}
	for k, v := range snap.Projects {
		if err := s.projects.Put(k, v); err != nil {
			httpx.WriteError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}
	for k, v := range snap.ServiceAccounts {
		if err := s.serviceAccounts.Put(k, v); err != nil {
			httpx.WriteError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}
	for k, v := range snap.Notifications {
		if err := s.notifications.Put(k, v); err != nil {
			httpx.WriteError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}
	for k, v := range snap.CanaryConfigs {
		if err := s.canaryConfigs.Put(k, v); err != nil {
			httpx.WriteError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}
	for k, v := range snap.Deliveries {
		if err := s.deliveries.Put(k, v); err != nil {
			httpx.WriteError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}
	for k, v := range snap.PipelineTemplates {
		if err := s.pipelineTemplates.Put(k, v); err != nil {
			httpx.WriteError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}
	for k, v := range snap.PipelineRepos {
		if err := s.pipelineRepos.Put(k, v); err != nil {
			httpx.WriteError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}

	httpx.WriteJSON(w, http.StatusOK, BackupRestoreResult{Mode: mode, DryRun: false, Restored: counts})
}

func clearStore(st interface {
	Keys() []string
	Delete(string) error
}) {
	for _, k := range st.Keys() {
		_ = st.Delete(k)
	}
}
