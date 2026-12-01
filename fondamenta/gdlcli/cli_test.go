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

func TestCLIInitTemplatesAndOverwriteProtection(t *testing.T) {
	for _, tmpl := range []string{"basic", "canary", "bluegreen"} {
		dir := filepath.Join(t.TempDir(), tmpl)
		var buf bytes.Buffer
		err := Run(config.Default(), []string{
			"init",
			"--app=checkout",
			"--image=ghcr.io/acme/checkout:v1.2.3",
			"--namespace=prod",
			"--template=" + tmpl,
			"--dir=" + dir,
		}, Options{ProgramName: "gdl", Stdout: &buf})
		if err != nil {
			t.Fatalf("init %s failed: %v", tmpl, err)
		}
		if !strings.Contains(buf.String(), `"template": "`+tmpl+`"`) {
			t.Fatalf("expected JSON summary for %s, got:\n%s", tmpl, buf.String())
		}

		// Verify generated pipeline.json is valid JSON referencing app and image.
		raw, err := os.ReadFile(filepath.Join(dir, "pipeline.json"))
		if err != nil {
			t.Fatalf("read pipeline.json (%s): %v", tmpl, err)
		}
		var pipe map[string]any
		if err := json.Unmarshal(raw, &pipe); err != nil {
			t.Fatalf("invalid pipeline.json (%s): %v", tmpl, err)
		}
		if pipe["application"] != "checkout" {
			t.Fatalf("expected application checkout, got %v", pipe["application"])
		}
		if !strings.Contains(string(raw), "ghcr.io/acme/checkout:v1.2.3") {
			t.Fatalf("expected image in pipeline.json (%s)", tmpl)
		}

		// Second run without --force must fail.
		buf.Reset()
		if err := Run(config.Default(), []string{"init", "--dir=" + dir}, Options{ProgramName: "gdl", Stdout: &buf}); err == nil {
			t.Fatalf("expected overwrite error without --force for %s", tmpl)
		}
		// With --force and -o table it must succeed.
		buf.Reset()
		if err := Run(config.Default(), []string{"-o", "table", "init", "--dir=" + dir, "--template=" + tmpl, "--force"}, Options{ProgramName: "gdl", Stdout: &buf}); err != nil {
			t.Fatalf("expected --force to succeed for %s: %v", tmpl, err)
		}
		if !strings.Contains(buf.String(), "Next steps:") {
			t.Fatalf("expected table next steps output, got:\n%s", buf.String())
		}
	}
}

func TestCLIDoctorHealthyAndDegraded(t *testing.T) {
	cfgFile := filepath.Join(t.TempDir(), "config.json")
	t.Setenv("GONDOLIER_CLI_CONFIG", cfgFile)
	t.Setenv("GONDOLIER_DOGANA_URL", "")
	t.Setenv("GONDOLIER_AUTH_TOKEN", "")
	t.Setenv("GONDOLIER_USER", "")

	degraded := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/health":
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "UP"})
		case "/system/services":
			st := "UP"
			if degraded {
				st = "DOWN"
			}
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"service": "doge", "status": st, "url": "http://doge:7102"},
				{"service": "vaporetto", "status": "UP", "url": "http://vaporetto:7103"},
			})
		case "/audit/verify":
			_ = json.NewEncoder(w).Encode(map[string]any{"valid": true, "total": 42, "lastSeq": 42})
		case "/credentials":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"name": "k8s-local", "type": "kubernetes"}})
		case "/v2/canaryConfig":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"id": "c1", "name": "http-slo"}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// Healthy cluster (table output).
	var buf bytes.Buffer
	if err := Run(config.Default(), []string{"-o", "table", "--dogana-url=" + srv.URL, "doctor"}, Options{ProgramName: "gdl", Stdout: &buf}); err != nil {
		t.Fatalf("expected healthy doctor to succeed, got: %v\n%s", err, buf.String())
	}
	if !strings.Contains(buf.String(), "6 passed, 0 warnings, 0 failed") {
		t.Fatalf("unexpected doctor table output:\n%s", buf.String())
	}

	// Degraded cluster (JSON output) must return an error.
	degraded = true
	buf.Reset()
	err := Run(config.Default(), []string{"--dogana-url=" + srv.URL, "doctor"}, Options{ProgramName: "gdl", Stdout: &buf})
	if err == nil {
		t.Fatalf("expected doctor to return error when service is DOWN, output:\n%s", buf.String())
	}
	if !strings.Contains(buf.String(), `"ok": false`) || !strings.Contains(buf.String(), "doge=DOWN") {
		t.Fatalf("unexpected degraded doctor JSON:\n%s", buf.String())
	}
}
