package murano

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"net/http"
	"os/exec"
	"path/filepath"
	"strings"
	"text/template"
	"time"

	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
	"gondolier/fondamenta/storage"
)

// Server implements the Murano image bakery and manifest baking service.
type Server struct {
	startedAt time.Time
	bakes     *storage.Store[model.BakeStatus]
	mux       *http.ServeMux
}

// New creates a new Murano bakery server.
func New(dataDir string) (*Server, error) {
	dir := ""
	if dataDir != "" {
		dir = filepath.Join(dataDir, "murano")
	}
	bakes, err := storage.New[model.BakeStatus](dir, "bakes.json")
	if err != nil {
		return nil, err
	}
	s := &Server{
		startedAt: time.Now(),
		bakes:     bakes,
		mux:       http.NewServeMux(),
	}
	s.routes()
	return s, nil
}

// Handler returns the wrapped HTTP handler for Murano.
func (s *Server) Handler() http.Handler {
	return httpx.Wrap("murano", s.mux)
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /health", s.handleHealth)
	s.mux.HandleFunc("GET /bakeOptions", s.handleBakeOptions)
	s.mux.HandleFunc("GET /bakeOptions/{cloudProvider}", s.handleBakeOptionsByProvider)
	s.mux.HandleFunc("POST /api/v1/{region}/bake", s.handleBake)
	s.mux.HandleFunc("GET /api/v1/{region}/status/{bakeId}", s.handleBakeStatus)
	s.mux.HandleFunc("GET /api/v1/{region}/logs/{bakeId}", s.handleBakeLogs)
	s.mux.HandleFunc("POST /api/v2/manifest/bake/{type}", s.handleBakeManifest)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, httpx.HealthResponse{
		Service: "murano",
		Status:  "UP",
		Version: "1.0.0",
		Uptime:  time.Since(s.startedAt).Round(time.Second).String(),
	})
}

func (s *Server) handleBakeOptions(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, defaultBakeOptions())
}

func (s *Server) handleBakeOptionsByProvider(w http.ResponseWriter, r *http.Request) {
	cp := strings.ToLower(r.PathValue("cloudProvider"))
	for _, opt := range defaultBakeOptions() {
		if opt["cloudProvider"] == cp {
			httpx.WriteJSON(w, http.StatusOK, opt)
			return
		}
	}
	httpx.WriteError(w, http.StatusNotFound, "no bake options for cloud provider: "+cp)
}

func defaultBakeOptions() []map[string]any {
	return []map[string]any{
		{
			"cloudProvider": "aws",
			"baseImages": []map[string]string{
				{"id": "ubuntu-24.04", "shortDescription": "Ubuntu 24.04 LTS Noble", "packageType": "deb"},
				{"id": "amazon-linux-2023", "shortDescription": "Amazon Linux 2023", "packageType": "rpm"},
				{"id": "alpine-3.20", "shortDescription": "Alpine 3.20 Minimal", "packageType": "apk"},
			},
		},
		{
			"cloudProvider": "gcp",
			"baseImages": []map[string]string{
				{"id": "debian-12", "shortDescription": "Debian 12 Bookworm", "packageType": "deb"},
				{"id": "ubuntu-24.04", "shortDescription": "Ubuntu 24.04 LTS", "packageType": "deb"},
			},
		},
		{
			"cloudProvider": "docker",
			"baseImages": []map[string]string{
				{"id": "distroless-static", "shortDescription": "Distroless Static", "packageType": "oci"},
				{"id": "alpine-3.20", "shortDescription": "Alpine 3.20 OCI", "packageType": "oci"},
			},
		},
	}
}

func (s *Server) handleBake(w http.ResponseWriter, r *http.Request) {
	region := r.PathValue("region")
	var req model.BakeRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.BaseOS == "" {
		req.BaseOS = "ubuntu-24.04"
	}
	if req.Package == "" {
		req.Package = "app"
	}
	if req.CloudProvider == "" {
		req.CloudProvider = "docker"
	}
	if req.Region == "" {
		req.Region = region
	}

	bakeID := httpx.NewID()
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s:%s:%s:%d", req.Package, req.BaseOS, req.Region, time.Now().UnixNano())))
	shortHash := hex.EncodeToString(sum[:6])

	imageName := req.AMINAme
	if imageName == "" {
		imageName = fmt.Sprintf("%s-%s-%s", sanitize(req.Package), sanitize(req.BaseOS), shortHash)
	}
	ami := fmt.Sprintf("img-%s", shortHash)
	now := model.NowMillis()

	logs := strings.Join([]string{
		fmt.Sprintf("[murano] starting bake %s in region %s", bakeID, req.Region),
		fmt.Sprintf("[murano] cloud_provider=%s base_os=%s package=%s", req.CloudProvider, req.BaseOS, req.Package),
		fmt.Sprintf("[murano] resolving base image %s (%s)", req.BaseOS, req.BaseLabel),
		fmt.Sprintf("[murano] installing package %s and sealing immutable artifact", req.Package),
		fmt.Sprintf("[murano] bake succeeded: image=%s artifact_id=%s", imageName, ami),
	}, "\n")

	status := model.BakeStatus{
		ID:         bakeID,
		ResourceID: bakeID,
		State:      "COMPLETED",
		Result:     "SUCCESS",
		ImageName:  imageName,
		AMI:        ami,
		Artifact: &model.Artifact{
			Type:      "gondolier/image",
			Name:      imageName,
			Version:   shortHash,
			Location:  req.Region,
			Reference: ami,
			Metadata: map[string]any{
				"baseOS":        req.BaseOS,
				"package":       req.Package,
				"cloudProvider": req.CloudProvider,
			},
		},
		Logs:      logs,
		CreatedAt: now,
		UpdatedAt: now,
	}

	if err := s.bakes.PutNoHistory(bakeID, status); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusOK, status)
}

func (s *Server) handleBakeStatus(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("bakeId")
	st, ok := s.bakes.Get(id)
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "bake not found: "+id)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, st)
}

func (s *Server) handleBakeLogs(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("bakeId")
	st, ok := s.bakes.Get(id)
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "bake not found: "+id)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"logsContent": st.Logs})
}

// handleBakeManifest renders Kubernetes manifests using helm3, kustomize, or built-in Go templates.
func (s *Server) handleBakeManifest(w http.ResponseWriter, r *http.Request) {
	bakeType := strings.ToUpper(r.PathValue("type"))
	var req model.ManifestBakeRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.OutputName == "" {
		req.OutputName = "baked-manifest"
	}
	if req.Namespace == "" {
		req.Namespace = "default"
	}

	var rendered string
	var err error

	switch bakeType {
	case "HELM3", "HELM":
		if req.ChartPath != "" {
			if _, lookErr := exec.LookPath("helm"); lookErr == nil {
				args := []string{"template", req.OutputName, req.ChartPath, "--namespace", req.Namespace}
				for k, v := range req.Overrides {
					args = append(args, "--set", fmt.Sprintf("%s=%v", k, v))
				}
				out, execErr := exec.CommandContext(r.Context(), "helm", args...).CombinedOutput()
				if execErr != nil {
					httpx.WriteError(w, http.StatusBadRequest, "helm template failed: "+string(out))
					return
				}
				rendered = string(out)
			}
		}
		if rendered == "" {
			rendered, err = renderBuiltInManifest(req)
		}
	case "KUSTOMIZE":
		if req.ChartPath != "" {
			if _, lookErr := exec.LookPath("kustomize"); lookErr == nil {
				out, execErr := exec.CommandContext(r.Context(), "kustomize", "build", req.ChartPath).CombinedOutput()
				if execErr != nil {
					httpx.WriteError(w, http.StatusBadRequest, "kustomize build failed: "+string(out))
					return
				}
				rendered = string(out)
			}
		}
		if rendered == "" {
			rendered, err = renderBuiltInManifest(req)
		}
	default:
		rendered, err = renderBuiltInManifest(req)
	}

	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "manifest template error: "+err.Error())
		return
	}

	b64 := base64.StdEncoding.EncodeToString([]byte(rendered))
	artifact := model.Artifact{
		Type:      "embedded/base64",
		Name:      req.OutputName,
		Reference: b64,
		Location:  req.Namespace,
		Metadata: map[string]any{
			"templateRenderer": bakeType,
			"renderedYaml":     rendered,
		},
	}
	httpx.WriteJSON(w, http.StatusOK, artifact)
}

func renderBuiltInManifest(req model.ManifestBakeRequest) (string, error) {
	tmplSrc := req.RawTemplate
	if tmplSrc == "" {
		tmplSrc = `apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ .OutputName }}
  namespace: {{ .Namespace }}
  labels:
    app: {{ .OutputName }}
    managed-by: gondolier-murano
spec:
  replicas: {{ if .Overrides.replicas }}{{ .Overrides.replicas }}{{ else }}2{{ end }}
  selector:
    matchLabels:
      app: {{ .OutputName }}
  template:
    metadata:
      labels:
        app: {{ .OutputName }}
    spec:
      containers:
      - name: {{ .OutputName }}
        image: {{ if .Overrides.image }}{{ .Overrides.image }}{{ else }}nginx:latest{{ end }}
        ports:
        - containerPort: {{ if .Overrides.port }}{{ .Overrides.port }}{{ else }}8080{{ end }}
`
	}
	t, err := template.New("manifest").Parse(tmplSrc)
	if err != nil {
		return "", err
	}
	if req.Overrides == nil {
		req.Overrides = map[string]any{}
	}
	var buf bytes.Buffer
	if err := t.Execute(&buf, req); err != nil {
		return "", err
	}
	return buf.String(), nil
}

func sanitize(s string) string {
	s = strings.ToLower(s)
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	return strings.Trim(b.String(), "-")
}
