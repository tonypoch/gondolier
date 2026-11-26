package archivio

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"gondolier/fondamenta/model"
)

func TestBackupExportAndRestore(t *testing.T) {
	src, err := New("")
	if err != nil {
		t.Fatal(err)
	}
	_ = src.apps.Put("billing", model.Application{Name: "billing", Email: "ops@example.com"})
	_ = src.pipelines.Put("p1", model.Pipeline{ID: "p1", Name: "deploy", Application: "billing"})
	_ = src.pipelineTemplates.Put("tpl-v1", model.PipelineTemplate{ID: "tpl", Version: "v1"})

	// Export from src
	expReq := httptest.NewRequest(http.MethodGet, "/backup/export", nil)
	expW := httptest.NewRecorder()
	src.Handler().ServeHTTP(expW, expReq)
	if expW.Code != http.StatusOK {
		t.Fatalf("export status=%d body=%s", expW.Code, expW.Body.String())
	}
	var snap BackupSnapshot
	if err := json.Unmarshal(expW.Body.Bytes(), &snap); err != nil {
		t.Fatalf("unmarshal export: %v", err)
	}
	if snap.Version != "1" || len(snap.Applications) != 1 || len(snap.Pipelines) != 1 || len(snap.PipelineTemplates) != 1 {
		t.Fatalf("unexpected backup snapshot: %+v", snap)
	}

	// Restore into dst with dryRun=true first
	dst, err := New("")
	if err != nil {
		t.Fatal(err)
	}
	_ = dst.apps.Put("stale", model.Application{Name: "stale"})

	dryReq := httptest.NewRequest(http.MethodPost, "/backup/restore?mode=replace&dryRun=true", bytes.NewReader(expW.Body.Bytes()))
	dryW := httptest.NewRecorder()
	dst.Handler().ServeHTTP(dryW, dryReq)
	if dryW.Code != http.StatusOK {
		t.Fatalf("dryRun status=%d body=%s", dryW.Code, dryW.Body.String())
	}
	if _, ok := dst.apps.Get("stale"); !ok {
		t.Fatalf("dryRun must not mutate existing data")
	}

	// Actual restore in replace mode
	resReq := httptest.NewRequest(http.MethodPost, "/backup/restore?mode=replace", bytes.NewReader(expW.Body.Bytes()))
	resW := httptest.NewRecorder()
	dst.Handler().ServeHTTP(resW, resReq)
	if resW.Code != http.StatusOK {
		t.Fatalf("restore status=%d body=%s", resW.Code, resW.Body.String())
	}
	if _, ok := dst.apps.Get("stale"); ok {
		t.Fatalf("replace mode should remove stale app")
	}
	if _, ok := dst.apps.Get("billing"); !ok {
		t.Fatalf("expected billing app restored")
	}
	if _, ok := dst.pipelines.Get("p1"); !ok {
		t.Fatalf("expected pipeline p1 restored")
	}
}

func TestBackupHMACSigningDetectsTampering(t *testing.T) {
	t.Setenv("GONDOLIER_BACKUP_SIGNING_KEY", "backup-hmac-secret-123")
	src, err := New("")
	if err != nil {
		t.Fatal(err)
	}
	_ = src.apps.Put("billing", model.Application{Name: "billing", Email: "ops@example.com"})

	expW := httptest.NewRecorder()
	src.Handler().ServeHTTP(expW, httptest.NewRequest(http.MethodGet, "/backup/export", nil))
	if expW.Code != http.StatusOK {
		t.Fatalf("export status=%d", expW.Code)
	}
	var snap BackupSnapshot
	if err := json.Unmarshal(expW.Body.Bytes(), &snap); err != nil {
		t.Fatal(err)
	}
	if snap.Signature == "" {
		t.Fatal("expected HMAC signature on exported backup")
	}

	// Valid signature restores cleanly.
	dst, _ := New("")
	okW := httptest.NewRecorder()
	dst.Handler().ServeHTTP(okW, httptest.NewRequest(http.MethodPost, "/backup/restore", bytes.NewReader(expW.Body.Bytes())))
	if okW.Code != http.StatusOK {
		t.Fatalf("expected signed restore 200, got %d body=%s", okW.Code, okW.Body.String())
	}

	// Tampering with payload invalidates HMAC -> 400.
	tampered := bytes.ReplaceAll(expW.Body.Bytes(), []byte("ops@example.com"), []byte("evil@attacker.io"))
	badW := httptest.NewRecorder()
	dst.Handler().ServeHTTP(badW, httptest.NewRequest(http.MethodPost, "/backup/restore", bytes.NewReader(tampered)))
	if badW.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for tampered backup, got %d", badW.Code)
	}
}
