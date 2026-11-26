package secretscrub

import (
	"os"
	"regexp"
	"strings"
)

const Redacted = "[REDACTED]"

var secretPatterns = []*regexp.Regexp{
	// Bearer / Basic Authorization tokens
	regexp.MustCompile(`(?i)(authorization\s*[:=]\s*(?:bearer|basic)\s+)[^\s"',;]+`),
	regexp.MustCompile(`(?i)(\bbearer\s+)[A-Za-z0-9._~+/=-]{8,}`),
	// GitHub, GitLab, AWS, Slack tokens
	regexp.MustCompile(`\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{16,}\b`),
	regexp.MustCompile(`\bglpat-[A-Za-z0-9_-]{12,}\b`),
	regexp.MustCompile(`\bAKIA[0-9A-Z]{16}\b`),
	regexp.MustCompile(`\bxox[baprs]-[A-Za-z0-9-]{10,}\b`),
	// PEM private keys
	regexp.MustCompile(`(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----`),
	// URLs with embedded credentials (postgres://user:pass@host, https://user:pass@host)
	regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://[^/\s:@]+:)([^/\s@]+)(@)`),
	// Key=value or JSON-like secret assignments
	regexp.MustCompile(`(?i)((?:password|passwd|secret|api[_-]?key|access[_-]?token|bearer[_-]?token|client[_-]?secret|bot[_-]?token)["']?\s*[:=]\s*["']?)([^\s"',;}]{4,})`),
}

var sensitiveFieldNames = []string{
	"password", "passwd", "secret", "token", "kubeconfig",
	"authorization", "apikey", "api_key", "privatekey", "private_key",
}

// Scrub masks known secret patterns and active sensitive GONDOLIER_* environment values in text.
func Scrub(text string) string {
	if text == "" {
		return ""
	}
	out := text
	// Mask exact values of sensitive GONDOLIER_* env vars (>= 6 chars to avoid false positives).
	for _, kv := range os.Environ() {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || len(v) < 6 {
			continue
		}
		uk := strings.ToUpper(k)
		if !strings.HasPrefix(uk, "GONDOLIER_") {
			continue
		}
		if strings.Contains(uk, "SECRET") || strings.Contains(uk, "TOKEN") ||
			strings.Contains(uk, "PASSWORD") || strings.Contains(uk, "KEY") ||
			uk == "GONDOLIER_POSTGRES_URL" {
			out = strings.ReplaceAll(out, v, Redacted)
		}
	}

	out = secretPatterns[0].ReplaceAllString(out, "${1}"+Redacted)
	out = secretPatterns[1].ReplaceAllString(out, "${1}"+Redacted)
	for _, re := range secretPatterns[2:7] {
		out = re.ReplaceAllString(out, Redacted)
	}
	out = secretPatterns[7].ReplaceAllString(out, "${1}"+Redacted+"${3}")
	out = secretPatterns[8].ReplaceAllString(out, "${1}"+Redacted)
	return out
}

// ScrubMap returns a deep copy of m with sensitive keys and secret patterns masked.
func ScrubMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		if isSensitiveKey(k) {
			out[k] = Redacted
			continue
		}
		out[k] = scrubAny(v)
	}
	return out
}

func scrubAny(v any) any {
	switch tv := v.(type) {
	case string:
		return Scrub(tv)
	case map[string]any:
		return ScrubMap(tv)
	case []any:
		res := make([]any, len(tv))
		for i, item := range tv {
			res[i] = scrubAny(item)
		}
		return res
	default:
		return v
	}
}

func isSensitiveKey(k string) bool {
	lk := strings.ToLower(strings.TrimSpace(k))
	for _, s := range sensitiveFieldNames {
		if strings.Contains(lk, s) {
			return true
		}
	}
	return false
}
