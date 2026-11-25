package archivio

import (
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
	"gondolier/fondamenta/netguard"
	"gondolier/fondamenta/storage"
)

// Server implements the Archivio persistent metadata service.
type Server struct {
	startedAt         time.Time
	apps              *storage.Store[model.Application]
	pipelines         *storage.Store[model.Pipeline]
	projects          *storage.Store[model.Project]
	serviceAccounts   *storage.Store[model.ServiceAccount]
	notifications     *storage.Store[[]model.Notification]
	canaryConfigs     *storage.Store[model.CanaryConfig]
	deliveries        *storage.Store[model.DeliveryConfig]
	pipelineTemplates *storage.Store[model.PipelineTemplate]
	pipelineRepos     *storage.Store[model.PipelineRepository]
	httpClient        *http.Client
	mux               *http.ServeMux
}

// New creates a new Archivio server backed by dataDir (or in-memory if dataDir == "").
func New(dataDir string) (*Server, error) {
	dir := ""
	if dataDir != "" {
		dir = filepath.Join(dataDir, "archivio")
	}
	apps, err := storage.New[model.Application](dir, "applications.json")
	if err != nil {
		return nil, err
	}
	pipelines, err := storage.New[model.Pipeline](dir, "pipelines.json")
	if err != nil {
		return nil, err
	}
	projects, err := storage.New[model.Project](dir, "projects.json")
	if err != nil {
		return nil, err
	}
	sa, err := storage.New[model.ServiceAccount](dir, "service_accounts.json")
	if err != nil {
		return nil, err
	}
	notifs, err := storage.New[[]model.Notification](dir, "notifications.json")
	if err != nil {
		return nil, err
	}
	canaries, err := storage.New[model.CanaryConfig](dir, "canary_configs.json")
	if err != nil {
		return nil, err
	}
	deliveries, err := storage.New[model.DeliveryConfig](dir, "deliveries.json")
	if err != nil {
		return nil, err
	}
	pipelineTemplates, err := storage.New[model.PipelineTemplate](dir, "pipeline_templates.json")
	if err != nil {
		return nil, err
	}
	pipelineRepos, err := storage.New[model.PipelineRepository](dir, "pipeline_repos.json")
	if err != nil {
		return nil, err
	}

	s := &Server{
		startedAt:         time.Now(),
		apps:              apps,
		pipelines:         pipelines,
		projects:          projects,
		serviceAccounts:   sa,
		notifications:     notifs,
		canaryConfigs:     canaries,
		deliveries:        deliveries,
		pipelineTemplates: pipelineTemplates,
		pipelineRepos:     pipelineRepos,
		httpClient: netguard.NewClientFromEnv(
			os.Getenv("GONDOLIER_GITHUB_API_URL"),
			os.Getenv("GONDOLIER_GITLAB_API_URL"),
			os.Getenv("GONDOLIER_BITBUCKET_API_URL"),
		),
		mux: http.NewServeMux(),
	}
	s.routes()
	return s, nil
}

// Handler returns the wrapped HTTP handler for Archivio.
func (s *Server) Handler() http.Handler {
	return httpx.Wrap("archivio", s.mux)
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /health", s.handleHealth)

	// Applications
	s.mux.HandleFunc("GET /v2/applications", s.handleListApps)
	s.mux.HandleFunc("POST /v2/applications", s.handleUpsertApp)
	s.mux.HandleFunc("GET /v2/applications/{name}", s.handleGetApp)
	s.mux.HandleFunc("PATCH /v2/applications/{name}", s.handlePatchApp)
	s.mux.HandleFunc("DELETE /v2/applications/{name}", s.handleDeleteApp)
	s.mux.HandleFunc("GET /v2/applications/{name}/history", s.handleAppHistory)

	// Pipelines
	s.mux.HandleFunc("GET /pipelines", s.handleListPipelines)
	s.mux.HandleFunc("POST /pipelines", s.handleSavePipeline)
	s.mux.HandleFunc("GET /pipelines/{app}", s.handleListAppPipelines)
	s.mux.HandleFunc("GET /pipelines/{id}/history", s.handlePipelineHistory)
	s.mux.HandleFunc("GET /pipelines/{app}/{name}", s.handleGetPipelineByName)
	s.mux.HandleFunc("DELETE /pipelines/{app}/{name}", s.handleDeletePipelineByName)
	s.mux.HandleFunc("DELETE /pipelines/id/{id}", s.handleDeletePipelineByID)

	// Projects
	s.mux.HandleFunc("GET /v2/projects", s.handleListProjects)
	s.mux.HandleFunc("POST /v2/projects", s.handleSaveProject)
	s.mux.HandleFunc("GET /v2/projects/{id}", s.handleGetProject)
	s.mux.HandleFunc("DELETE /v2/projects/{id}", s.handleDeleteProject)

	// Service Accounts
	s.mux.HandleFunc("GET /serviceAccounts", s.handleListServiceAccounts)
	s.mux.HandleFunc("POST /serviceAccounts", s.handleSaveServiceAccount)
	s.mux.HandleFunc("DELETE /serviceAccounts/{name}", s.handleDeleteServiceAccount)

	// Notifications
	s.mux.HandleFunc("GET /notifications/application/{app}", s.handleGetNotifications)
	s.mux.HandleFunc("POST /notifications/application/{app}", s.handleSaveNotifications)

	// Canary Configs
	s.mux.HandleFunc("GET /v2/canaryConfig", s.handleListCanaryConfigs)
	s.mux.HandleFunc("POST /v2/canaryConfig", s.handleSaveCanaryConfig)
	s.mux.HandleFunc("GET /v2/canaryConfig/{id}", s.handleGetCanaryConfig)
	s.mux.HandleFunc("PUT /v2/canaryConfig/{id}", s.handleUpdateCanaryConfig)
	s.mux.HandleFunc("DELETE /v2/canaryConfig/{id}", s.handleDeleteCanaryConfig)

	// Managed Delivery Configs (Ancora backing store)
	s.mux.HandleFunc("GET /deliveries", s.handleListDeliveries)
	s.mux.HandleFunc("POST /deliveries", s.handleSaveDelivery)
	s.mux.HandleFunc("GET /deliveries/{name}", s.handleGetDelivery)
	s.mux.HandleFunc("DELETE /deliveries/{name}", s.handleDeleteDelivery)

	s.registerGitTemplateRoutes()
	s.registerBackupRoutes()
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, httpx.HealthResponse{
		Service: "archivio",
		Status:  "UP",
		Version: "1.0.0",
		Uptime:  time.Since(s.startedAt).Round(time.Second).String(),
	})
}

func (s *Server) handleListApps(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, s.apps.List())
}

func (s *Server) handleUpsertApp(w http.ResponseWriter, r *http.Request) {
	var app model.Application
	if err := httpx.DecodeJSON(r, &app); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid application payload: "+err.Error())
		return
	}
	app.Name = strings.ToLower(strings.TrimSpace(app.Name))
	if app.Name == "" {
		httpx.WriteError(w, http.StatusBadRequest, "application name is required")
		return
	}
	now := model.NowMillis()
	if existing, ok := s.apps.Get(app.Name); ok {
		app.CreateTs = existing.CreateTs
	} else {
		app.CreateTs = now
	}
	app.UpdateTs = now
	app.LastModifiedBy = httpx.UserFromRequest(r)
	if app.CloudProviders == "" {
		app.CloudProviders = "kubernetes,local"
	}
	if err := s.apps.Put(app.Name, app); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusOK, app)
}

func (s *Server) handleGetApp(w http.ResponseWriter, r *http.Request) {
	name := strings.ToLower(r.PathValue("name"))
	app, ok := s.apps.Get(name)
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "application not found: "+name)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, app)
}

func (s *Server) handlePatchApp(w http.ResponseWriter, r *http.Request) {
	name := strings.ToLower(r.PathValue("name"))
	existing, ok := s.apps.Get(name)
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "application not found: "+name)
		return
	}
	var patch model.Application
	if err := httpx.DecodeJSON(r, &patch); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if patch.Description != "" {
		existing.Description = patch.Description
	}
	if patch.Email != "" {
		existing.Email = patch.Email
	}
	if patch.CloudProviders != "" {
		existing.CloudProviders = patch.CloudProviders
	}
	if patch.InstancePort > 0 {
		existing.InstancePort = patch.InstancePort
	}
	if patch.Permissions != nil {
		existing.Permissions = patch.Permissions
	}
	existing.UpdateTs = model.NowMillis()
	existing.LastModifiedBy = httpx.UserFromRequest(r)
	if err := s.apps.Put(name, existing); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusOK, existing)
}

func (s *Server) handleDeleteApp(w http.ResponseWriter, r *http.Request) {
	name := strings.ToLower(r.PathValue("name"))
	if err := s.apps.Delete(name); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleAppHistory(w http.ResponseWriter, r *http.Request) {
	name := strings.ToLower(r.PathValue("name"))
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 {
		limit = 20
	}
	httpx.WriteJSON(w, http.StatusOK, s.apps.History(name, limit))
}

func (s *Server) handleListPipelines(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, s.pipelines.List())
}

func (s *Server) handleListAppPipelines(w http.ResponseWriter, r *http.Request) {
	app := strings.ToLower(r.PathValue("app"))
	all := s.pipelines.List()
	res := make([]model.Pipeline, 0)
	for _, p := range all {
		if strings.ToLower(p.Application) == app {
			res = append(res, p)
		}
	}
	httpx.WriteJSON(w, http.StatusOK, res)
}

func (s *Server) handleSavePipeline(w http.ResponseWriter, r *http.Request) {
	var p model.Pipeline
	if err := httpx.DecodeJSON(r, &p); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid pipeline payload: "+err.Error())
		return
	}
	p.Application = strings.ToLower(strings.TrimSpace(p.Application))
	p.Name = strings.TrimSpace(p.Name)
	if p.Application == "" || p.Name == "" {
		httpx.WriteError(w, http.StatusBadRequest, "pipeline application and name are required")
		return
	}
	// Reuse existing ID if updating by application + name.
	var existing model.Pipeline
	var hasExisting bool
	if p.ID == "" {
		for _, ex := range s.pipelines.List() {
			if strings.ToLower(ex.Application) == p.Application && ex.Name == p.Name {
				p.ID = ex.ID
				existing = ex
				hasExisting = true
				break
			}
		}
	} else if ex, ok := s.pipelines.Get(p.ID); ok {
		existing = ex
		hasExisting = true
	}
	if hasExisting && existing.ManagedBy == "git" && r.URL.Query().Get("force") != "true" {
		httpx.WriteError(w, http.StatusConflict, "pipeline is managed by git; pass ?force=true to override")
		return
	}
	if p.ID == "" {
		p.ID = httpx.NewID()
	} else if hasExisting {
		p.Version = existing.Version
	}
	p.Version++
	p.UpdateTs = model.NowMillis()
	p.LastModifiedBy = httpx.UserFromRequest(r)
	if p.Stages == nil {
		p.Stages = []model.StageConfig{}
	}

	if err := s.pipelines.Put(p.ID, p); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusOK, p)
}

func (s *Server) handleGetPipelineByName(w http.ResponseWriter, r *http.Request) {
	app := strings.ToLower(r.PathValue("app"))
	name := r.PathValue("name")
	for _, p := range s.pipelines.List() {
		if strings.ToLower(p.Application) == app && (p.Name == name || p.ID == name) {
			httpx.WriteJSON(w, http.StatusOK, p)
			return
		}
	}
	httpx.WriteError(w, http.StatusNotFound, "pipeline not found: "+app+"/"+name)
}

func (s *Server) handlePipelineHistory(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 {
		limit = 20
	}
	httpx.WriteJSON(w, http.StatusOK, s.pipelines.History(id, limit))
}

func (s *Server) handleDeletePipelineByName(w http.ResponseWriter, r *http.Request) {
	app := strings.ToLower(r.PathValue("app"))
	name := r.PathValue("name")
	for _, p := range s.pipelines.List() {
		if strings.ToLower(p.Application) == app && (p.Name == name || p.ID == name) {
			_ = s.pipelines.Delete(p.ID)
			w.WriteHeader(http.StatusNoContent)
			return
		}
	}
	httpx.WriteError(w, http.StatusNotFound, "pipeline not found")
}

func (s *Server) handleDeletePipelineByID(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	_ = s.pipelines.Delete(id)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleListProjects(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, s.projects.List())
}

func (s *Server) handleSaveProject(w http.ResponseWriter, r *http.Request) {
	var proj model.Project
	if err := httpx.DecodeJSON(r, &proj); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if proj.Name == "" {
		httpx.WriteError(w, http.StatusBadRequest, "project name is required")
		return
	}
	now := model.NowMillis()
	if proj.ID == "" {
		proj.ID = httpx.NewID()
		proj.CreateTs = now
	}
	proj.UpdateTs = now
	if err := s.projects.Put(proj.ID, proj); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusOK, proj)
}

func (s *Server) handleGetProject(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if p, ok := s.projects.Get(id); ok {
		httpx.WriteJSON(w, http.StatusOK, p)
		return
	}
	for _, p := range s.projects.List() {
		if strings.EqualFold(p.Name, id) {
			httpx.WriteJSON(w, http.StatusOK, p)
			return
		}
	}
	httpx.WriteError(w, http.StatusNotFound, "project not found")
}

func (s *Server) handleDeleteProject(w http.ResponseWriter, r *http.Request) {
	_ = s.projects.Delete(r.PathValue("id"))
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleListServiceAccounts(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, s.serviceAccounts.List())
}

func (s *Server) handleSaveServiceAccount(w http.ResponseWriter, r *http.Request) {
	var sa model.ServiceAccount
	if err := httpx.DecodeJSON(r, &sa); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if sa.Name == "" {
		httpx.WriteError(w, http.StatusBadRequest, "service account name required")
		return
	}
	if err := s.serviceAccounts.Put(sa.Name, sa); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusOK, sa)
}

func (s *Server) handleDeleteServiceAccount(w http.ResponseWriter, r *http.Request) {
	_ = s.serviceAccounts.Delete(r.PathValue("name"))
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleGetNotifications(w http.ResponseWriter, r *http.Request) {
	app := strings.ToLower(r.PathValue("app"))
	list, ok := s.notifications.Get(app)
	if !ok {
		list = []model.Notification{}
	}
	httpx.WriteJSON(w, http.StatusOK, list)
}

func (s *Server) handleSaveNotifications(w http.ResponseWriter, r *http.Request) {
	app := strings.ToLower(r.PathValue("app"))
	var list []model.Notification
	if err := httpx.DecodeJSON(r, &list); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.notifications.Put(app, list); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusOK, list)
}

func (s *Server) handleListCanaryConfigs(w http.ResponseWriter, r *http.Request) {
	appFilter := strings.ToLower(r.URL.Query().Get("application"))
	all := s.canaryConfigs.List()
	if appFilter == "" {
		httpx.WriteJSON(w, http.StatusOK, all)
		return
	}
	out := make([]model.CanaryConfig, 0)
	for _, c := range all {
		for _, a := range c.Applications {
			if strings.ToLower(a) == appFilter {
				out = append(out, c)
				break
			}
		}
	}
	httpx.WriteJSON(w, http.StatusOK, out)
}

func (s *Server) handleSaveCanaryConfig(w http.ResponseWriter, r *http.Request) {
	var cfg model.CanaryConfig
	if err := httpx.DecodeJSON(r, &cfg); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	now := model.NowMillis()
	if cfg.ID == "" {
		cfg.ID = httpx.NewID()
		cfg.CreatedTs = now
	}
	cfg.UpdatedTs = now
	if err := s.canaryConfigs.Put(cfg.ID, cfg); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"canaryConfigId": cfg.ID})
}

func (s *Server) handleGetCanaryConfig(w http.ResponseWriter, r *http.Request) {
	cfg, ok := s.canaryConfigs.Get(r.PathValue("id"))
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "canary config not found")
		return
	}
	httpx.WriteJSON(w, http.StatusOK, cfg)
}

func (s *Server) handleUpdateCanaryConfig(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var cfg model.CanaryConfig
	if err := httpx.DecodeJSON(r, &cfg); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	cfg.ID = id
	cfg.UpdatedTs = model.NowMillis()
	if err := s.canaryConfigs.Put(id, cfg); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusOK, cfg)
}

func (s *Server) handleDeleteCanaryConfig(w http.ResponseWriter, r *http.Request) {
	_ = s.canaryConfigs.Delete(r.PathValue("id"))
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleListDeliveries(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, s.deliveries.List())
}

func (s *Server) handleSaveDelivery(w http.ResponseWriter, r *http.Request) {
	var d model.DeliveryConfig
	if err := httpx.DecodeJSON(r, &d); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if d.Name == "" {
		httpx.WriteError(w, http.StatusBadRequest, "delivery config name required")
		return
	}
	d.UpdatedAt = model.NowMillis()
	if err := s.deliveries.Put(d.Name, d); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusOK, d)
}

func (s *Server) handleGetDelivery(w http.ResponseWriter, r *http.Request) {
	d, ok := s.deliveries.Get(r.PathValue("name"))
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "delivery config not found")
		return
	}
	httpx.WriteJSON(w, http.StatusOK, d)
}

func (s *Server) handleDeleteDelivery(w http.ResponseWriter, r *http.Request) {
	_ = s.deliveries.Delete(r.PathValue("name"))
	w.WriteHeader(http.StatusNoContent)
}
