package murano

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gondolier/fondamenta/model"
)

func TestBakeManifestWithHelmAndInlineFiles(t *testing.T) {
	// Include ~/.local/bin in PATH so locally installed helm is exercised when available.
	if home, err := os.UserHomeDir(); err == nil {
		_ = os.Setenv("PATH", filepath.Join(home, ".local", "bin")+string(os.PathListSeparator)+os.Getenv("PATH"))
	}

	srv, err := New("")
	if err != nil {
		t.Fatal(err)
	}

	// 1. Test HELM3 with inline chart files + valuesYaml + overrides
	reqBody, _ := json.Marshal(model.ManifestBakeRequest{
		TemplateRenderer: "HELM3",
		OutputName:       "billing",
		Namespace:        "production",
		ValuesYAML:       "replicas: 2\nimage: billing:v1.0.0\n",
		Overrides:        map[string]any{"replicas": 4},
		Files: map[string]string{
			"Chart.yaml": "apiVersion: v2\nname: billing\nversion: 0.1.0\n",
			"templates/deployment.yaml": `apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ .Release.Name }}
  namespace: {{ .Release.Namespace }}
spec:
  replicas: {{ .Values.replicas }}
`,
		},
	})
	req := httptest.NewRequest(http.MethodPost, "/api/v2/manifest/bake/HELM3", bytes.NewReader(reqBody))
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
	}

	var art model.Artifact
	if err := json.Unmarshal(rec.Body.Bytes(), &art); err != nil {
		t.Fatal(err)
	}
	decoded, err := base64.StdEncoding.DecodeString(art.Reference)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(decoded), "replicas: 4") || !strings.Contains(string(decoded), "namespace: production") {
		t.Fatalf("unexpected rendered YAML:\n%s", string(decoded))
	}

	// 2. Verify path traversal protection in inline files
	badBody, _ := json.Marshal(model.ManifestBakeRequest{
		TemplateRenderer: "HELM3",
		OutputName:       "bad",
		Files:            map[string]string{"../escape.yaml": "oops"},
	})
	reqBad := httptest.NewRequest(http.MethodPost, "/api/v2/manifest/bake/HELM3", bytes.NewReader(badBody))
	recBad := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recBad, reqBad)
	if recBad.Code == http.StatusOK {
		t.Fatalf("expected path traversal in Files to fail with 400")
	}
}
