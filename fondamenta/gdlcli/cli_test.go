package gdlcli

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gondolier/fondamenta/config"
)

func TestCLIConfigContextsAuditRolesLogsAndTableOutput(t *testing.T) {
	cfgFile := filepath.Join(t.TempDir(), "config.json")
	t.Setenv("GONDOLIER_CLI_CONFIG", cfgFile)
	t.Setenv("GONDOLIER_DOGANA_URL", "")
	t.Setenv("GONDOLIER_AUTH_TOKEN", "")
	t.Setenv("GONDOLIER_USER", "")

	var lastAuth string
	doganaMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/system/services":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"service": "doge", "status": "UP", "url": "http://127.0.0.1:7102"},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/audit":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"seq": 1, "time": "2026-11-26T10:00:00Z", "user": "admin", "method": "POST", "route": "POST /applications", "status": 200, "result": "allow"},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/audit/verify":
			_ = json.NewEncoder(w).Encode(map[string]any{"valid": true, "total": 1, "lastSeq": 1})
		case r.Method == http.MethodGet && r.URL.Path == "/roles":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"user": "alice", "admin": false, "roles": []string{"developers"}},
			})
		case r.Method == http.MethodPut && r.URL.Path == "/roles/bob":
			_ = json.NewEncoder(w).Encode(map[string]any{"user": "bob", "admin": true, "roles": []string{"ops"}})
		case r.Method == http.MethodGet && r.URL.Path == "/pipelines/ex1/stages/st1/logs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"logs": []map[string]any{
					{"timestamp": 1700000000000, "level": "INFO", "message": "stage started"},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer doganaMock.Close()

	run := func(args ...string) string {
		t.Helper()
		var buf bytes.Buffer
		if err := Run(config.Default(), args, Options{ProgramName: "gdl", Stdout: &buf}); err != nil {
			t.Fatalf("gdl %v failed: %v", args, err)
		}
		return buf.String()
	}

	// 1. Set context and verify 0600 file permissions.
	run("config", "set-context", "prod", "--url="+doganaMock.URL, "--token=tok-123", "--user=admin")
	info, err := os.Stat(cfgFile)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 config permissions, got %o", info.Mode().Perm())
	}
	outCtx := run("config", "get-contexts", "-o", "table")
	if !strings.Contains(outCtx, "prod") || !strings.Contains(outCtx, "*") {
		t.Fatalf("unexpected contexts table:\n%s", outCtx)
	}

	// 2. Health in table format uses saved context token.
	outHealth := run("health", "-o", "table")
	if !strings.Contains(outHealth, "SERVICE") || !strings.Contains(outHealth, "doge") {
		t.Fatalf("unexpected health table:\n%s", outHealth)
	}
	if lastAuth != "Bearer tok-123" {
		t.Fatalf("expected Bearer token from context, got %q", lastAuth)
	}

	// 3. Audit list (table) & verify.
	outAudit := run("audit", "-o", "table")
	if !strings.Contains(outAudit, "POST /applications") {
		t.Fatalf("unexpected audit table:\n%s", outAudit)
	}
	outVerify := run("audit", "verify")
	if !strings.Contains(outVerify, `"valid": true`) {
		t.Fatalf("unexpected audit verify:\n%s", outVerify)
	}

	// 4. Roles list & set.
	outRoles := run("roles", "list", "-o", "table")
	if !strings.Contains(outRoles, "alice") {
		t.Fatalf("unexpected roles table:\n%s", outRoles)
	}
	outSet := run("roles", "set", "bob", "ops", "--admin")
	if !strings.Contains(outSet, `"admin": true`) {
		t.Fatalf("unexpected roles set output:\n%s", outSet)
	}

	// 5. Pipeline stage logs.
	outLogs := run("pipeline", "logs", "ex1", "st1", "-o", "table")
	if !strings.Contains(outLogs, "stage started") {
		t.Fatalf("unexpected stage logs:\n%s", outLogs)
	}
}
