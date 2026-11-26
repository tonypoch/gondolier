package murano

import (
	"strings"
	"testing"
)

func TestMuranoSandboxEnvAndValidation(t *testing.T) {
	t.Setenv("GONDOLIER_AUTH_TOKEN", "top-secret-token")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "aws-secret")

	env := isolatedExecEnv("/tmp/test-murano")
	for _, kv := range env {
		if strings.Contains(kv, "top-secret-token") || strings.Contains(kv, "aws-secret") || strings.HasPrefix(kv, "GONDOLIER_") {
			t.Fatalf("secret leaked into isolated subprocess env: %q", kv)
		}
	}

	// Local chartPath rejected by default.
	if err := validateLocalChartPath("/etc/passwd"); err == nil {
		t.Fatal("expected local chartPath to be rejected by default")
	}

	// Allowed only within base dir when explicitly enabled.
	t.Setenv("GONDOLIER_MURANO_ALLOW_LOCAL_PATHS", "true")
	t.Setenv("GONDOLIER_MURANO_ALLOWED_BASE_DIR", "/srv/charts")
	if err := validateLocalChartPath("/srv/charts/app"); err != nil {
		t.Fatalf("expected valid path under base dir, got %v", err)
	}
	if err := validateLocalChartPath("/srv/charts/../../etc/passwd"); err == nil {
		t.Fatal("expected traversal path to be rejected")
	}

	// Override key validation prevents flag injection.
	if err := validateOverrideKey("--post-renderer"); err == nil {
		t.Fatal("expected flag-like override key to be rejected")
	}
	if err := validateOverrideKey("image.tag"); err != nil {
		t.Fatalf("expected normal override key accepted, got %v", err)
	}

	// Repo URL SSRF check.
	if err := validateHelmRepoURL("file:///etc/passwd"); err == nil {
		t.Fatal("expected file:// repo URL to be rejected")
	}
}
