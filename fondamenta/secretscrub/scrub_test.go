package secretscrub

import (
	"strings"
	"testing"
)

func TestScrubMasksPatternsAndEnvSecrets(t *testing.T) {
	t.Setenv("GONDOLIER_OIDC_CLIENT_SECRET", "super-oidc-secret-value")

	in := "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig; postgres://admin:dbpass99@pg:5432/gdl; token=ghp_1234567890abcdef1234567890; env=super-oidc-secret-value"
	got := Scrub(in)
	for _, leak := range []string{"eyJhbGciOiJIUzI1NiJ9", "dbpass99", "ghp_1234567890abcdef1234567890", "super-oidc-secret-value"} {
		if strings.Contains(got, leak) {
			t.Fatalf("secret %q leaked in scrubbed output: %s", leak, got)
		}
	}
	if !strings.Contains(got, Redacted) {
		t.Fatalf("expected %s marker in output: %s", Redacted, got)
	}
}

func TestScrubMapMasksSensitiveKeys(t *testing.T) {
	m := map[string]any{
		"image":       "app:v1",
		"bearerToken": "secret-jwt-token",
		"nested": map[string]any{
			"kubeconfig": "apiVersion: v1",
			"note":       "connected to postgres://u:mysecret@db:5432/g",
		},
	}
	got := ScrubMap(m)
	if got["image"] != "app:v1" {
		t.Fatalf("non-sensitive field altered: %v", got["image"])
	}
	if got["bearerToken"] != Redacted {
		t.Fatalf("bearerToken not redacted: %v", got["bearerToken"])
	}
	nested := got["nested"].(map[string]any)
	if nested["kubeconfig"] != Redacted {
		t.Fatalf("kubeconfig not redacted: %v", nested["kubeconfig"])
	}
	if strings.Contains(nested["note"].(string), "mysecret") {
		t.Fatalf("nested DSN password leaked: %v", nested["note"])
	}
}
