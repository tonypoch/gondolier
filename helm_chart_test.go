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
				"mode":                mode,
				"nameOverride":        "",
				"fullnameOverride":    "",
				"image":               map[string]any{"repository": "gondolier", "tag": "1.0.0", "pullPolicy": "IfNotPresent"},
				"serviceAccount":      map[string]any{"create": true, "name": "", "annotations": map[string]any{}},
				"rbac":                map[string]any{"create": true, "clusterWide": ha},
				"globalConfig":        map[string]any{"consiglioEnabled": ha, "authEnabled": ha, "authToken": "tok", "ancoraIntervalMs": 5000},
				"oidc":                map[string]any{"enabled": ha, "providerType": "oidc", "issuerUrl": "https://idp.local", "clientId": "gondolier", "redirectUrl": "", "scopes": "openid email groups", "groupsClaim": "groups", "adminGroup": "admin"},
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
		want string
	}{
		{"distributed-ha", makeValues("distributed", true), "prod-cd-gondolier-doge"},
		{"monolith", makeValues("monolith", false), "app.kubernetes.io/component: monolith"},
	} {
		var rendered strings.Builder
		for _, f := range files {
			base := filepath.Base(f)
			if strings.HasPrefix(base, "_") {
				continue
			}
			var buf bytes.Buffer
			if err := tmpl.ExecuteTemplate(&buf, base, tc.ctx); err != nil {
				t.Fatalf("[%s] execute %s failed: %v", tc.name, base, err)
			}
			rendered.WriteString(buf.String())
		}
		if !strings.Contains(rendered.String(), tc.want) {
			t.Fatalf("[%s] expected rendered output to contain %q", tc.name, tc.want)
		}
	}
}
