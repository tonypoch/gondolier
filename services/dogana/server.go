package dogana

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"gondolier/fondamenta/client"
	"gondolier/fondamenta/config"
	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
	"gondolier/fondamenta/sse"
)

// Server implements the Dogana API Gateway aggregating all Gondolier microservices.
type Server struct {
	startedAt time.Time
	cfg       config.Config
	archivio  *client.Client
	vaporetto *client.Client
	doge      *client.Client
	campanile *client.Client
	arsenale  *client.Client
	murano    *client.Client
	consiglio *client.Client
	vedetta   *client.Client
	ancora    *client.Client
	events    *sse.Broker
	oidc      *oidcProvider
	mux       *http.ServeMux
}

// New creates a new Dogana API Gateway server.
func New(cfg config.Config) *Server {
	s := &Server{
		startedAt: time.Now(),
		cfg:       cfg,
		archivio:  client.New(cfg.ArchivioURL),
		vaporetto: client.New(cfg.VaporettoURL),
		doge:      client.New(cfg.DogeURL),
		campanile: client.New(cfg.CampanileURL),
		arsenale:  client.New(cfg.ArsenaleURL),
		murano:    client.New(cfg.MuranoURL),
		consiglio: client.New(cfg.ConsiglioURL),
		vedetta:   client.New(cfg.VedettaURL),
		ancora:    client.New(cfg.AncoraURL),
		events:    sse.NewBroker(),
		oidc:      newOIDCProvider(cfg),
		mux:       http.NewServeMux(),
	}
	s.routes()
	return s
}

// StartRelay connects Dogana's SSE broker to Doge's live execution event stream.
func (s *Server) StartRelay(ctx context.Context) {
	if s.cfg.DogeURL != "" {
		go s.events.RelayUpstream(ctx, strings.TrimRight(s.cfg.DogeURL, "/")+"/stream")
	}
}

// Handler returns the wrapped HTTP handler for Dogana.
func (s *Server) Handler() http.Handler {
	return httpx.Wrap("dogana", s.authMiddleware(s.mux))
}

func isPublicDoganaPath(p string) bool {
	switch p {
	case "/health", "/version", "/metrics",
		"/auth/oidc/config", "/auth/oidc/login", "/auth/oidc/callback", "/auth/logout":
		return true
	default:
		return false
	}
}

func (s *Server) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authenticated := false

		// 1. Check signed OIDC browser session cookie if present.
		if ck, err := r.Cookie(cookieSession); err == nil && ck.Value != "" {
			if sess, vErr := s.oidc.verifySession(ck.Value); vErr == nil && sess.User != "" {
				r.Header.Set(httpx.HeaderUser, sess.User)
				authenticated = true
			}
		}

		// 2. Check Authorization: Bearer header (static token or OIDC JWT).
		authz := r.Header.Get("Authorization")
		if strings.HasPrefix(authz, "Bearer ") {
			bearer := strings.TrimSpace(strings.TrimPrefix(authz, "Bearer "))
			if s.cfg.AuthToken != "" && bearer == s.cfg.AuthToken {
				authenticated = true
			} else if s.cfg.OIDCEnabled && strings.Count(bearer, ".") == 2 {
				claims, err := s.oidc.verifyIDToken(r.Context(), bearer)
				if err != nil {
					httpx.WriteError(w, http.StatusUnauthorized, "invalid OIDC Bearer JWT: "+err.Error())
					return
				}
				user, _, groups := extractIdentityAndGroups(claims, s.cfg.OIDCGroupsClaim)
				isAdmin := s.cfg.OIDCAdminGroup != "" && strings.Contains(","+strings.Join(groups, ",")+",", ","+s.cfg.OIDCAdminGroup+",")
				s.syncOIDCUserToConsiglio(r.Context(), user, groups, isAdmin)
				r.Header.Set(httpx.HeaderUser, user)
				authenticated = true
			}
		}

		if s.cfg.AuthEnabled && !isPublicDoganaPath(r.URL.Path) && !authenticated {
			httpx.WriteError(w, http.StatusUnauthorized, "authentication required")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) checkConsiglioApp(r *http.Request, app string, verb model.Authorization) error {
	if !s.cfg.ConsiglioEnabled || s.consiglio.BaseURL == "" {
		return nil
	}
	user := httpx.UserFromRequest(r)
	path := fmt.Sprintf("/authorize/%s/applications/%s/%s", url.PathEscape(user), url.PathEscape(app), verb)
	return s.consiglio.DoJSON(r.Context(), http.MethodGet, path, nil, nil)
}

func (s *Server) routes() {
	// Health, Version, SSE Stream & OIDC Auth
	s.mux.HandleFunc("GET /health", s.handleHealth)
	s.mux.HandleFunc("GET /version", s.handleVersion)
	s.mux.HandleFunc("GET /system/services", s.handleSystemServices)
	s.mux.HandleFunc("GET /auth/user", s.handleAuthUser)
	s.mux.HandleFunc("GET /auth/oidc/config", s.handleOIDCConfig)
	s.mux.HandleFunc("GET /auth/oidc/login", s.handleOIDCLogin)
	s.mux.HandleFunc("GET /auth/oidc/callback", s.handleOIDCCallback)
	s.mux.HandleFunc("POST /auth/logout", s.handleLogout)
	s.mux.Handle("GET /stream", s.events)

	// Applications (Archivio + Vaporetto)
	s.mux.HandleFunc("GET /applications", s.handleListApplications)
	s.mux.HandleFunc("POST /applications", s.handleCreateApplication)
	s.mux.HandleFunc("GET /applications/{app}", s.handleGetApplication)
	s.mux.HandleFunc("DELETE /applications/{app}", s.handleDeleteApplication)
	s.mux.HandleFunc("GET /applications/{app}/pipelineConfigs", s.handleAppPipelineConfigs)
	s.mux.HandleFunc("GET /applications/{app}/pipelineConfigs/{name}", s.handleGetPipelineConfig)
	s.mux.HandleFunc("GET /applications/{app}/pipelines", s.handleAppExecutions)
	s.mux.HandleFunc("GET /applications/{app}/tasks", s.handleAppTasks)
	s.mux.HandleFunc("GET /applications/{app}/clusters", s.handleAppClusters)
	s.mux.HandleFunc("GET /applications/{app}/clusters/{account}/{cluster}", s.handleGetCluster)
	s.mux.HandleFunc("GET /applications/{app}/serverGroups", s.handleAppServerGroups)
	s.mux.HandleFunc("GET /applications/{app}/loadBalancers", s.handleAppLoadBalancers)
	s.mux.HandleFunc("GET /applications/{app}/securityGroups", s.handleAppSecurityGroups)

	// Pipelines & Executions (Archivio + Doge)
	s.mux.HandleFunc("GET /pipelines", s.handleListAllExecutions)
	s.mux.HandleFunc("POST /pipelines", s.handleSavePipeline)
	s.mux.HandleFunc("DELETE /pipelines/{app}/{name}", s.handleDeletePipeline)
	s.mux.HandleFunc("POST /pipelines/{app}/{pipelineName}", s.handleTriggerPipeline)
	s.mux.HandleFunc("GET /pipelines/{id}", s.handleGetExecution)
	s.mux.HandleFunc("PUT /pipelines/{id}/cancel", s.handleCancelExecution)
	s.mux.HandleFunc("PUT /pipelines/{id}/pause", s.handlePauseExecution)
	s.mux.HandleFunc("PUT /pipelines/{id}/resume", s.handleResumeExecution)
	s.mux.HandleFunc("PATCH /pipelines/{id}/stages/{stageId}", s.handlePatchStage)
	s.mux.HandleFunc("PUT /pipelines/{id}/stages/{stageId}/restart", s.handleRestartStage)

	// Tasks (Doge)
	s.mux.HandleFunc("POST /tasks", s.handleCreateTask)
	s.mux.HandleFunc("GET /tasks/{id}", s.handleGetTask)

	// Cloud Credentials, Infrastructure & Search (Vaporetto)
	s.mux.HandleFunc("GET /credentials", s.handleListCredentials)
	s.mux.HandleFunc("POST /credentials", s.handleUpsertCredential)
	s.mux.HandleFunc("GET /serverGroups", s.handleAllServerGroups)
	s.mux.HandleFunc("POST /ops", s.handleDirectOps)
	s.mux.HandleFunc("GET /search", s.handleSearch)

	// Webhooks, Events & Notifications (Campanile)
	s.mux.HandleFunc("POST /webhooks/{type}/{source}", s.handleWebhook)
	s.mux.HandleFunc("GET /events", s.handleListEvents)
	s.mux.HandleFunc("GET /notifications", s.handleListNotifications)

	// CI / Builds / Artifacts / Docker Registry (Arsenale)
	s.mux.HandleFunc("GET /v2/builds", s.handleListMasters)
	s.mux.HandleFunc("GET /masters", s.handleListMasters)
	s.mux.HandleFunc("POST /masters/{master}/jobs/{job}", s.handleTriggerBuild)
	s.mux.HandleFunc("GET /builds/all/{master}/{job}", s.handleListBuilds)
	s.mux.HandleFunc("GET /artifacts", s.handleListArtifacts)
	s.mux.HandleFunc("GET /dockerRegistry/accounts", s.handleListDockerRegistries)
	s.mux.HandleFunc("POST /dockerRegistry/accounts", s.handleUpsertDockerRegistry)
	s.mux.HandleFunc("DELETE /dockerRegistry/accounts/{name}", s.handleDeleteDockerRegistry)
	s.mux.HandleFunc("GET /dockerRegistry/tags", s.handleListDockerTags)
	s.mux.HandleFunc("POST /dockerRegistry/sync", s.handleSyncDockerRegistries)

	// Bakery (Murano)
	s.mux.HandleFunc("GET /bakeOptions", s.handleBakeOptions)
	s.mux.HandleFunc("POST /bake/{region}", s.handleBake)
	s.mux.HandleFunc("POST /bakeManifest/{type}", s.handleBakeManifest)
	s.mux.HandleFunc("POST /kubernetes/sync", s.handleKubernetesSync)

	// Canary Analysis (Vedetta)
	s.mux.HandleFunc("GET /v2/canaryConfig", s.handleListCanaryConfigs)
	s.mux.HandleFunc("POST /v2/canaryConfig", s.handleSaveCanaryConfig)
	s.mux.HandleFunc("POST /v2/canaries/canary", s.handleStartCanary)
	s.mux.HandleFunc("GET /v2/canaries/canary/{id}", s.handleGetCanary)
	s.mux.HandleFunc("GET /v2/canaries", s.handleListCanaries)

	// Managed Delivery (Ancora)
	s.mux.HandleFunc("GET /managed/delivery-configs", s.handleListDeliveries)
	s.mux.HandleFunc("POST /managed/delivery-configs", s.handleUpsertDelivery)
	s.mux.HandleFunc("GET /managed/application/{app}", s.handleManagedApp)
	s.mux.HandleFunc("POST /managed/reconcile", s.handleManagedReconcile)

	// RBAC / Consiglio
	s.mux.HandleFunc("GET /roles", s.handleListRoles)
	s.mux.HandleFunc("PUT /roles/{user}", s.handleSetUserRoles)
	s.mux.HandleFunc("POST /roles/sync", s.handleSyncRoles)

	// Projects (Archivio)
	s.mux.HandleFunc("GET /projects", s.handleListProjects)
	s.mux.HandleFunc("POST /projects", s.handleSaveProject)

	s.registerGitTemplateRoutes()
}

func (s *Server) proxyJSON(w http.ResponseWriter, r *http.Request, cli *client.Client, method, path string) {
	var body any
	if r.Body != nil && (method == http.MethodPost || method == http.MethodPut || method == http.MethodPatch) {
		_ = httpx.DecodeJSON(r, &body)
	}
	var out any
	headers := map[string]string{httpx.HeaderUser: httpx.UserFromRequest(r)}
	if err := cli.DoJSONWithHeaders(r.Context(), method, path, body, &out, headers); err != nil {
		status := http.StatusBadGateway
		if strings.Contains(err.Error(), "returned 404") {
			status = http.StatusNotFound
		} else if strings.Contains(err.Error(), "returned 400") {
			status = http.StatusBadRequest
		} else if strings.Contains(err.Error(), "returned 401") {
			status = http.StatusUnauthorized
		} else if strings.Contains(err.Error(), "returned 403") {
			status = http.StatusForbidden
		} else if strings.Contains(err.Error(), "returned 409") {
			status = http.StatusConflict
		} else if strings.Contains(err.Error(), "returned 413") {
			status = http.StatusRequestEntityTooLarge
		} else if strings.Contains(err.Error(), "returned 429") {
			status = http.StatusTooManyRequests
		}
		httpx.WriteError(w, status, err.Error())
		return
	}
	if method == http.MethodPost || method == http.MethodPut || method == http.MethodPatch || method == http.MethodDelete {
		s.events.Publish("resource.updated", map[string]any{
			"method": method,
			"path":   r.URL.Path,
		})
	}
	if method == http.MethodDelete && out == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, out)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, httpx.HealthResponse{
		Service: "dogana",
		Status:  "UP",
		Version: "1.0.0",
		Uptime:  time.Since(s.startedAt).Round(time.Second).String(),
	})
}

func (s *Server) handleVersion(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"name":     "gondolier",
		"version":  "1.0.0",
		"language": "go",
	})
}

func (s *Server) handleSystemServices(w http.ResponseWriter, r *http.Request) {
	services := []struct {
		name string
		cli  *client.Client
	}{
		{"archivio", s.archivio},
		{"vaporetto", s.vaporetto},
		{"doge", s.doge},
		{"campanile", s.campanile},
		{"arsenale", s.arsenale},
		{"murano", s.murano},
		{"consiglio", s.consiglio},
		{"vedetta", s.vedetta},
		{"ancora", s.ancora},
	}

	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	out := make([]map[string]any, 0, len(services)+1)
	out = append(out, map[string]any{
		"service": "dogana",
		"url":     s.cfg.DoganaURL,
		"status":  "UP",
	})
	for _, svc := range services {
		st := "DOWN"
		if svc.cli.Healthy(ctx) {
			st = "UP"
		}
		out = append(out, map[string]any{
			"service": svc.name,
			"url":     svc.cli.BaseURL,
			"status":  st,
		})
	}
	httpx.WriteJSON(w, http.StatusOK, out)
}

func (s *Server) handleAuthUser(w http.ResponseWriter, r *http.Request) {
	user := httpx.UserFromRequest(r)
	var perm model.UserPermission
	if err := s.consiglio.DoJSON(r.Context(), http.MethodGet, "/authorize/"+url.PathEscape(user), nil, &perm); err == nil {
		httpx.WriteJSON(w, http.StatusOK, map[string]any{
			"username":    user,
			"admin":       perm.Admin,
			"roles":       perm.Roles,
			"authorities": perm.Roles,
		})
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"username": user,
		"roles":    []string{"developers"},
	})
}

func (s *Server) handleListApplications(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.archivio, http.MethodGet, "/v2/applications")
}

func (s *Server) handleCreateApplication(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.archivio, http.MethodPost, "/v2/applications")
}

func (s *Server) handleGetApplication(w http.ResponseWriter, r *http.Request) {
	app := r.PathValue("app")
	if err := s.checkConsiglioApp(r, app, model.AuthRead); err != nil {
		httpx.WriteError(w, http.StatusForbidden, err.Error())
		return
	}
	var appObj model.Application
	if err := s.archivio.DoJSON(r.Context(), http.MethodGet, "/v2/applications/"+url.PathEscape(app), nil, &appObj); err != nil {
		httpx.WriteError(w, http.StatusNotFound, err.Error())
		return
	}
	var clusters map[string][]model.Cluster
	_ = s.vaporetto.DoJSON(r.Context(), http.MethodGet, "/applications/"+url.PathEscape(app)+"/clusters", nil, &clusters)
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"name":       appObj.Name,
		"attributes": appObj,
		"clusters":   clusters,
	})
}

func (s *Server) handleDeleteApplication(w http.ResponseWriter, r *http.Request) {
	app := r.PathValue("app")
	if err := s.checkConsiglioApp(r, app, model.AuthWrite); err != nil {
		httpx.WriteError(w, http.StatusForbidden, err.Error())
		return
	}
	s.proxyJSON(w, r, s.archivio, http.MethodDelete, "/v2/applications/"+url.PathEscape(app))
}

func (s *Server) handleAppPipelineConfigs(w http.ResponseWriter, r *http.Request) {
	app := r.PathValue("app")
	s.proxyJSON(w, r, s.archivio, http.MethodGet, "/pipelines/"+url.PathEscape(app))
}

func (s *Server) handleGetPipelineConfig(w http.ResponseWriter, r *http.Request) {
	app := r.PathValue("app")
	name := r.PathValue("name")
	s.proxyJSON(w, r, s.archivio, http.MethodGet, "/pipelines/"+url.PathEscape(app)+"/"+url.PathEscape(name))
}

func (s *Server) handleAppExecutions(w http.ResponseWriter, r *http.Request) {
	app := r.PathValue("app")
	q := ""
	if r.URL.RawQuery != "" {
		q = "?" + r.URL.RawQuery
	}
	s.proxyJSON(w, r, s.doge, http.MethodGet, "/applications/"+url.PathEscape(app)+"/pipelines"+q)
}

func (s *Server) handleAppTasks(w http.ResponseWriter, r *http.Request) {
	app := r.PathValue("app")
	s.proxyJSON(w, r, s.doge, http.MethodGet, "/applications/"+url.PathEscape(app)+"/tasks")
}

func (s *Server) handleAppClusters(w http.ResponseWriter, r *http.Request) {
	app := r.PathValue("app")
	s.proxyJSON(w, r, s.vaporetto, http.MethodGet, "/applications/"+url.PathEscape(app)+"/clusters")
}

func (s *Server) handleGetCluster(w http.ResponseWriter, r *http.Request) {
	app := r.PathValue("app")
	acc := r.PathValue("account")
	cl := r.PathValue("cluster")
	s.proxyJSON(w, r, s.vaporetto, http.MethodGet, fmt.Sprintf("/applications/%s/clusters/%s/%s",
		url.PathEscape(app), url.PathEscape(acc), url.PathEscape(cl)))
}

func (s *Server) handleAppServerGroups(w http.ResponseWriter, r *http.Request) {
	app := r.PathValue("app")
	s.proxyJSON(w, r, s.vaporetto, http.MethodGet, "/applications/"+url.PathEscape(app)+"/serverGroups")
}

func (s *Server) handleAppLoadBalancers(w http.ResponseWriter, r *http.Request) {
	app := r.PathValue("app")
	s.proxyJSON(w, r, s.vaporetto, http.MethodGet, "/applications/"+url.PathEscape(app)+"/loadBalancers")
}

func (s *Server) handleAppSecurityGroups(w http.ResponseWriter, r *http.Request) {
	app := r.PathValue("app")
	s.proxyJSON(w, r, s.vaporetto, http.MethodGet, "/applications/"+url.PathEscape(app)+"/securityGroups")
}

func (s *Server) handleListAllExecutions(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.doge, http.MethodGet, "/pipelines")
}

func (s *Server) handleSavePipeline(w http.ResponseWriter, r *http.Request) {
	var p model.Pipeline
	if err := httpx.DecodeJSON(r, &p); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.checkConsiglioApp(r, p.Application, model.AuthWrite); err != nil {
		httpx.WriteError(w, http.StatusForbidden, err.Error())
		return
	}
	var out model.Pipeline
	headers := map[string]string{httpx.HeaderUser: httpx.UserFromRequest(r)}
	savePath := "/pipelines"
	if r.URL.RawQuery != "" {
		savePath += "?" + r.URL.RawQuery
	}
	if err := s.archivio.DoJSONWithHeaders(r.Context(), http.MethodPost, savePath, p, &out, headers); err != nil {
		status := http.StatusBadGateway
		if strings.Contains(err.Error(), "returned 409") {
			status = http.StatusConflict
		} else if strings.Contains(err.Error(), "returned 400") {
			status = http.StatusBadRequest
		}
		httpx.WriteError(w, status, err.Error())
		return
	}
	s.events.Publish("pipeline.saved", map[string]any{"application": out.Application, "name": out.Name})
	httpx.WriteJSON(w, http.StatusOK, out)
}

func (s *Server) handleDeletePipeline(w http.ResponseWriter, r *http.Request) {
	app := r.PathValue("app")
	name := r.PathValue("name")
	if err := s.checkConsiglioApp(r, app, model.AuthWrite); err != nil {
		httpx.WriteError(w, http.StatusForbidden, err.Error())
		return
	}
	s.proxyJSON(w, r, s.archivio, http.MethodDelete, "/pipelines/"+url.PathEscape(app)+"/"+url.PathEscape(name))
}

// handleTriggerPipeline looks up the pipeline in Archivio and dispatches execution to Doge.
func (s *Server) handleTriggerPipeline(w http.ResponseWriter, r *http.Request) {
	app := r.PathValue("app")
	pipeName := r.PathValue("pipelineName")
	if err := s.checkConsiglioApp(r, app, model.AuthExecute); err != nil {
		httpx.WriteError(w, http.StatusForbidden, err.Error())
		return
	}

	var pipe model.Pipeline
	if err := s.archivio.DoJSON(r.Context(), http.MethodGet,
		"/pipelines/"+url.PathEscape(app)+"/"+url.PathEscape(pipeName), nil, &pipe); err != nil {
		httpx.WriteError(w, http.StatusNotFound, "pipeline not found: "+err.Error())
		return
	}
	if pipe.Disabled {
		httpx.WriteError(w, http.StatusBadRequest, "pipeline is disabled")
		return
	}

	var triggerReq model.Trigger
	_ = httpx.DecodeJSON(r, &triggerReq)
	if triggerReq.Type == "" {
		triggerReq.Type = "manual"
	}
	triggerReq.Enabled = true
	if triggerReq.User == "" {
		triggerReq.User = httpx.UserFromRequest(r)
	}

	var out map[string]any
	headers := map[string]string{httpx.HeaderUser: httpx.UserFromRequest(r)}
	if err := s.doge.DoJSONWithHeaders(r.Context(), http.MethodPost, "/orchestrate", map[string]any{
		"pipeline": pipe,
		"trigger":  triggerReq,
	}, &out, headers); err != nil {
		httpx.WriteError(w, http.StatusBadGateway, err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusAccepted, out)
}

func (s *Server) handleGetExecution(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.doge, http.MethodGet, "/pipelines/"+r.PathValue("id"))
}

func (s *Server) handleCancelExecution(w http.ResponseWriter, r *http.Request) {
	q := ""
	if r.URL.RawQuery != "" {
		q = "?" + r.URL.RawQuery
	}
	s.proxyJSON(w, r, s.doge, http.MethodPut, "/pipelines/"+r.PathValue("id")+"/cancel"+q)
}

func (s *Server) handlePauseExecution(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.doge, http.MethodPut, "/pipelines/"+r.PathValue("id")+"/pause")
}

func (s *Server) handleResumeExecution(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.doge, http.MethodPut, "/pipelines/"+r.PathValue("id")+"/resume")
}

func (s *Server) handlePatchStage(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.doge, http.MethodPatch, "/pipelines/"+r.PathValue("id")+"/stages/"+r.PathValue("stageId"))
}

func (s *Server) handleRestartStage(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.doge, http.MethodPut, "/pipelines/"+r.PathValue("id")+"/stages/"+r.PathValue("stageId")+"/restart")
}

func (s *Server) handleCreateTask(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.doge, http.MethodPost, "/ops")
}

func (s *Server) handleGetTask(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.doge, http.MethodGet, "/tasks/"+r.PathValue("id"))
}

func (s *Server) handleListCredentials(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.vaporetto, http.MethodGet, "/credentials")
}

func (s *Server) handleUpsertCredential(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.vaporetto, http.MethodPost, "/credentials")
}

func (s *Server) handleAllServerGroups(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.vaporetto, http.MethodGet, "/serverGroups")
}

func (s *Server) handleDirectOps(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.vaporetto, http.MethodPost, "/ops")
}

func (s *Server) handleSearch(w http.ResponseWriter, r *http.Request) {
	q := ""
	if r.URL.RawQuery != "" {
		q = "?" + r.URL.RawQuery
	}
	s.proxyJSON(w, r, s.vaporetto, http.MethodGet, "/search"+q)
}

func (s *Server) handleWebhook(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.campanile, http.MethodPost, "/webhooks/"+r.PathValue("type")+"/"+r.PathValue("source"))
}

func (s *Server) handleListEvents(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.campanile, http.MethodGet, "/events")
}

func (s *Server) handleListNotifications(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.campanile, http.MethodGet, "/notifications")
}

func (s *Server) handleListMasters(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.arsenale, http.MethodGet, "/masters")
}

func (s *Server) handleTriggerBuild(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.arsenale, http.MethodPost, "/masters/"+r.PathValue("master")+"/jobs/"+r.PathValue("job"))
}

func (s *Server) handleListBuilds(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.arsenale, http.MethodGet, "/builds/all/"+r.PathValue("master")+"/"+r.PathValue("job"))
}

func (s *Server) handleListArtifacts(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.arsenale, http.MethodGet, "/artifacts")
}

func (s *Server) handleListDockerRegistries(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.arsenale, http.MethodGet, "/dockerRegistry/accounts")
}

func (s *Server) handleUpsertDockerRegistry(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.arsenale, http.MethodPost, "/dockerRegistry/accounts")
}

func (s *Server) handleDeleteDockerRegistry(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.arsenale, http.MethodDelete, "/dockerRegistry/accounts/"+url.PathEscape(r.PathValue("name")))
}

func (s *Server) handleListDockerTags(w http.ResponseWriter, r *http.Request) {
	q := ""
	if r.URL.RawQuery != "" {
		q = "?" + r.URL.RawQuery
	}
	s.proxyJSON(w, r, s.arsenale, http.MethodGet, "/dockerRegistry/tags"+q)
}

func (s *Server) handleSyncDockerRegistries(w http.ResponseWriter, r *http.Request) {
	q := ""
	if r.URL.RawQuery != "" {
		q = "?" + r.URL.RawQuery
	}
	s.proxyJSON(w, r, s.arsenale, http.MethodPost, "/dockerRegistry/sync"+q)
}

func (s *Server) handleBakeOptions(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.murano, http.MethodGet, "/bakeOptions")
}

func (s *Server) handleBake(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.murano, http.MethodPost, "/api/v1/"+r.PathValue("region")+"/bake")
}

func (s *Server) handleBakeManifest(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.murano, http.MethodPost, "/api/v2/manifest/bake/"+r.PathValue("type"))
}

func (s *Server) handleKubernetesSync(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.vaporetto, http.MethodPost, "/kubernetes/sync")
}

func (s *Server) handleListCanaryConfigs(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.vedetta, http.MethodGet, "/canaryConfig")
}

func (s *Server) handleSaveCanaryConfig(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.vedetta, http.MethodPost, "/canaryConfig")
}

func (s *Server) handleStartCanary(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.vedetta, http.MethodPost, "/canary")
}

func (s *Server) handleGetCanary(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.vedetta, http.MethodGet, "/canary/"+r.PathValue("id"))
}

func (s *Server) handleListCanaries(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.vedetta, http.MethodGet, "/canaries")
}

func (s *Server) handleListDeliveries(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.ancora, http.MethodGet, "/delivery-configs")
}

func (s *Server) handleUpsertDelivery(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.ancora, http.MethodPost, "/delivery-configs")
}

func (s *Server) handleManagedApp(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.ancora, http.MethodGet, "/application/"+url.PathEscape(r.PathValue("app")))
}

func (s *Server) handleManagedReconcile(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.ancora, http.MethodPost, "/reconcile")
}

func (s *Server) handleListRoles(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.consiglio, http.MethodGet, "/roles")
}

func (s *Server) handleSetUserRoles(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.consiglio, http.MethodPut, "/roles/"+url.PathEscape(r.PathValue("user")))
}

func (s *Server) handleSyncRoles(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.consiglio, http.MethodPost, "/roles/sync")
}

func (s *Server) handleListProjects(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.archivio, http.MethodGet, "/v2/projects")
}

func (s *Server) handleSaveProject(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.archivio, http.MethodPost, "/v2/projects")
}
