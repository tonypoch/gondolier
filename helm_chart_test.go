package gondolier_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"text/template"
)

// TestHelmChartRendersCleanly verifies that charts/gondolier templates parse and render
// cleanly across distributed, monolith, dev, and prod configurations.
func TestHelmChartRendersCleanly(t *testing.T) {
	chartDir := filepath.Join("charts", "gondolier")
	if _, err := os.Stat(filepath.Join(chartDir, "Chart.yaml")); err != nil {
		t.Fatalf("missing Chart.yaml: %v", err)
	}

	tmpl := template.New("helm")
	funcs := template.FuncMap{
		"default": func(def, val any) any {
			if val == nil || val == "" || val == false || val == 0 {
				return def
			}
			return val
		},
		"trunc": func(n int, s string) string {
			if len(s) <= n {
				return s
			}
			return s[:n]
		},
		"trimSuffix": func(suf, s string) string {
			return strings.TrimSuffix(s, suf)
		},
		"contains": func(sub, s string) bool {
			return strings.Contains(s, sub)
		},
		"quote": func(v any) string {
			return fmt.Sprintf("%q", fmt.Sprintf("%v", v))
		},
		"toYaml": func(v any) string {
			b, _ := json.Marshal(v)
			return string(b)
		},
		"nindent": func(spaces int, s string) string {
			pad := strings.Repeat(" ", spaces)
			lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
			return "\n" + pad + strings.Join(lines, "\n"+pad)
		},
		"list": func(items ...string) []string {
			return items
		},
	}
	funcs["include"] = func(name string, data any) (string, error) {
		var buf bytes.Buffer
		err := tmpl.ExecuteTemplate(&buf, name, data)
		return buf.String(), err
	}
	tmpl.Funcs(funcs)

	// Load all templates under charts/gondolier/templates
	var files []string
	err := filepath.Walk(filepath.Join(chartDir, "templates"), func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return err
		}
		files = append(files, path)
		return nil
	})
	if err != nil {
		t.Fatalf("walk templates: %v", err)
	}
	if len(files) < 10 {
		t.Fatalf("expected >=10 helm template files, found %d", len(files))
	}
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tmpl.New(filepath.Base(f)).Parse(string(raw)); err != nil {
			t.Fatalf("parse helm template %s: %v", f, err)
		}
	}

	makeValues := func(mode string, ha bool) map[string]any {
		svcs := map[string]any{}
		ports := map[string]int{
			"archivio": 7104, "vaporetto": 7103, "consiglio": 7108, "murano": 7107,
			"arsenale": 7106, "campanile": 7105, "vedetta": 7109, "doge": 7102,
			"ancora": 7110, "dogana": 7101, "piazza": 7100,
		}
		for name, p := range ports {
			svcs[name] = map[string]any{
				"enabled":     true,
				"port":        p,
				"replicas":    1,
				"stateful":    name == "archivio" || name == "vaporetto" || name == "doge",
				"serviceType": "ClusterIP",
				"resources":   map[string]any{"limits": map[string]any{"cpu": "500m"}},
			}
		}
		return map[string]any{
			"Chart": map[string]any{
				"Name":       "gondolier",
				"Version":    "0.1.0",
				"AppVersion": "1.0.0",
			},
			"Release": map[string]any{
				"Name":      "prod-cd",
				"Namespace": "gondolier",
				"Service":   "Helm",
			},
			"Values": map[string]any{
				"mode":             mode,
				"nameOverride":     "",
				"fullnameOverride": "",
				"image":            map[string]any{"repository": "gondolier", "tag": "1.0.0", "pullPolicy": "IfNotPresent"},
				"serviceAccount":   map[string]any{"create": true, "name": "", "annotations": map[string]any{}},
				"rbac":             map[string]any{"create": true, "clusterWide": ha},
				"globalConfig":     map[string]any{"logFormat": "json", "logLevel": "info", "consiglioEnabled": true, "authEnabled": ha, "authToken": "tok", "sessionSecret": "sess-sec", "trustUserHeader": false, "anonymousRole": "", "auditRetentionDays": 30, "corsAllowedOrigins": "https://cd.local", "egressAllowCidrs": "", "egressAllowHosts": "", "ancoraIntervalMs": 5000},
				"monitoring": map[string]any{
					"serviceMonitor":   map[string]any{"enabled": ha, "interval": "15s", "scrapeTimeout": "10s", "insecureSkipVerify": false, "labels": nil},
					"prometheusRule":   map[string]any{"enabled": ha, "labels": nil},
					"grafanaDashboard": map[string]any{"enabled": ha, "labels": nil},
				},
				"backup": map[string]any{
					"enabled":       ha,
					"schedule":      "0 2 * * *",
					"retentionDays": 14,
					"persistence":   map[string]any{"enabled": ha, "storageClass": "", "size": "5Gi"},
				},
				"secrets":             map[string]any{"existingSecret": "", "gitWebhookSecret": "gh-sec", "smtpPassword": "smtp-pw", "telegramBotToken": "tg-tok"},
				"externalSecrets":     map[string]any{"enabled": false, "refreshInterval": "1h", "secretStoreRef": map[string]any{"name": "vault-store", "kind": "ClusterSecretStore"}, "data": nil},
				"tls":                 map[string]any{"enabled": ha, "clientAuth": "require", "existingSecret": "", "certManager": map[string]any{"enabled": ha, "issuerName": "", "issuerKind": "Issuer"}},
				"oidc":                map[string]any{"enabled": ha, "providerType": "oidc", "issuerUrl": "https://idp.local", "clientId": "gondolier", "clientSecret": "oidc-sec", "redirectUrl": "", "scopes": "openid email groups", "groupsClaim": "groups", "adminGroup": "admin"},
				"dockerRegistry":      map[string]any{"url": "http://registry:5000", "pullHost": "localhost:5111", "pollIntervalSec": 3},
				"prometheus":          map[string]any{"enabled": ha, "image": "prom/prometheus:v2.55.1", "port": 9090, "scrapeInterval": "3s", "externalUrl": ""},
				"postgresql":          map[string]any{"enabled": ha, "image": "postgres:16-alpine", "port": 5432, "database": "gondolier", "username": "gondolier", "password": "secret", "externalUrl": "", "persistence": map[string]any{"enabled": ha, "storageClass": "", "size": "5Gi"}},
				"persistence":         map[string]any{"enabled": true, "storageClass": "", "accessMode": "ReadWriteOnce", "size": "5Gi"},
				"seedDemo":            map[string]any{"enabled": true},
				"services":            svcs,
				"ingress":             map[string]any{"enabled": ha, "className": "nginx", "uiHost": "cd.local", "apiHost": "api.cd.local", "annotations": nil, "tls": nil},
				"autoscaling":         map[string]any{"enabled": ha, "minReplicas": 2, "maxReplicas": 5, "targetCPUUtilizationPercentage": 70},
				"podDisruptionBudget": map[string]any{"enabled": ha, "minAvailable": 1},
				"networkPolicy":       map[string]any{"enabled": ha},
			},
		}
	}

	for _, tc := range []struct {
		name string
		ctx  map[string]any
		want []string
	}{
		{
			"distributed-ha-tls",
			makeValues("distributed", true),
			[]string{
				"prod-cd-gondolier-doge",
				"runAsNonRoot: true",
				"readOnlyRootFilesystem: true",
				"type: RuntimeDefault",
				"GONDOLIER_OIDC_CLIENT_SECRET",
				"GONDOLIER_TLS_CERT_FILE",
				"kind: Certificate",
				"https://prod-cd-gondolier-archivio:7104",
				"scheme: HTTPS",
				"prod-cd-gondolier-edge-ingress",
				"kind: ServiceMonitor",
				"kind: PrometheusRule",
				"GondolierServiceDown",
				"GondolierHighHTTPLatency",
				"GondolierPipelineSuccessSLOBreach",
				"GondolierDogeRecoverySpike",
				"GondolierBackupCronJobFailed",
				"alerts.yml",
				"grafana_dashboard: \"1\"",
				"gondolier_vedetta_runs_total",
				"by (classification)",
				"kind: CronJob",
				"gondolier cli backup export",
			},
		},
		{
			"monolith",
			makeValues("monolith", false),
			[]string{
				"app.kubernetes.io/component: monolith",
				"runAsNonRoot: true",
				"readOnlyRootFilesystem: true",
			},
		},
	} {
		var rendered strings.Builder
		var configMapRendered string
		for _, f := range files {
			base := filepath.Base(f)
			if strings.HasPrefix(base, "_") {
				continue
			}
			var buf bytes.Buffer
			if err := tmpl.ExecuteTemplate(&buf, base, tc.ctx); err != nil {
				t.Fatalf("[%s] execute %s failed: %v", tc.name, base, err)
			}
			if base == "configmap.yaml" {
				configMapRendered = buf.String()
			}
			rendered.WriteString(buf.String())
		}
		out := rendered.String()
		for _, w := range tc.want {
			if !strings.Contains(out, w) {
				t.Fatalf("[%s] expected rendered output to contain %q", tc.name, w)
			}
		}
		// Secrets must never appear in ConfigMap.
		for _, forbidden := range []string{"GONDOLIER_AUTH_TOKEN", "GONDOLIER_OIDC_CLIENT_SECRET", "GONDOLIER_SESSION_SECRET", "oidc-sec", "smtp-pw"} {
			if strings.Contains(configMapRendered, forbidden) {
				t.Fatalf("[%s] secret %q must not be rendered in ConfigMap", tc.name, forbidden)
			}
		}
	}

	// Verify ExternalSecret + existingSecret mode renders ExternalSecret and omits inline Secret.
	extCtx := makeValues("distributed", true)
	vals := extCtx["Values"].(map[string]any)
	vals["externalSecrets"].(map[string]any)["enabled"] = true
	vals["secrets"].(map[string]any)["existingSecret"] = "corp-gondolier-secrets"
	vals["tls"].(map[string]any)["existingSecret"] = "corp-gondolier-tls"

	var extBuf, secBuf, depBuf bytes.Buffer
	if err := tmpl.ExecuteTemplate(&extBuf, "externalsecret.yaml", extCtx); err != nil {
		t.Fatalf("externalsecret.yaml failed: %v", err)
	}
	if !strings.Contains(extBuf.String(), "kind: ExternalSecret") || !strings.Contains(extBuf.String(), "corp-gondolier-secrets") {
		t.Fatalf("expected ExternalSecret targeting corp-gondolier-secrets, got:\n%s", extBuf.String())
	}
	if err := tmpl.ExecuteTemplate(&secBuf, "secret.yaml", extCtx); err != nil {
		t.Fatalf("secret.yaml failed: %v", err)
	}
	if strings.TrimSpace(secBuf.String()) != "" {
		t.Fatalf("expected secret.yaml to be empty when existingSecret/externalSecrets is enabled, got:\n%s", secBuf.String())
	}
	if err := tmpl.ExecuteTemplate(&depBuf, "deployments.yaml", extCtx); err != nil {
		t.Fatalf("deployments.yaml failed: %v", err)
	}
	if !strings.Contains(depBuf.String(), "name: corp-gondolier-secrets") || !strings.Contains(depBuf.String(), "secretName: corp-gondolier-tls") {
		t.Fatalf("expected deployments to reference existing secrets")
	}
}
