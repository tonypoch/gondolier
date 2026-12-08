package dogana

import (
	"context"
	"crypto/subtle"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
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
	startedAt          time.Time
	cfg                config.Config
	archivio           *client.Client
	vaporetto          *client.Client
	doge               *client.Client
	campanile          *client.Client
	arsenale           *client.Client
	murano             *client.Client
	consiglio          *client.Client
	vedetta            *client.Client
	ancora             *client.Client
	events             *sse.Broker
	oidc               *oidcProvider
	audit              *auditLogger
	authLimiter        *httpx.RateLimiter
	routePolicies      map[string]RoutePolicy
	registeredPatterns []string
	mux                *http.ServeMux
}

// New creates a new Dogana API Gateway server.
func New(cfg config.Config) *Server {
	s := &Server{
		startedAt:     time.Now(),
		cfg:           cfg,
		archivio:      client.New(cfg.ArchivioURL),
		vaporetto:     client.New(cfg.VaporettoURL),
		doge:          client.New(cfg.DogeURL),
		campanile:     client.New(cfg.CampanileURL),
		arsenale:      client.New(cfg.ArsenaleURL),
		murano:        client.New(cfg.MuranoURL),
		consiglio:     client.New(cfg.ConsiglioURL),
		vedetta:       client.New(cfg.VedettaURL),
		ancora:        client.New(cfg.AncoraURL),
		events:        sse.NewBroker(),
		oidc:          newOIDCProvider(cfg),
		audit:         newAuditLogger(cfg.DataDir, cfg.AuditRetentionDays),
		authLimiter:   newAuthRateLimiter(),
		routePolicies: make(map[string]RoutePolicy),
		mux:           http.NewServeMux(),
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

// Close gracefully terminates all active SSE subscriber streams.
func (s *Server) Close() {
	s.events.Close()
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
		// Rate limit authentication endpoints (/auth/*).
		if strings.HasPrefix(r.URL.Path, "/auth/") && r.URL.Path != "/auth/user" {
			if ok, retryAfter := s.authLimiter.Allow(httpx.ClientIP(r)); !ok {
				w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
				s.recordAudit(r, nil, r.URL.Path, "", http.StatusTooManyRequests, "deny")
				httpx.WriteError(w, http.StatusTooManyRequests, "too many authentication requests")
				return
			}
		}

		clientHeaderUser := strings.TrimSpace(r.Header.Get(httpx.HeaderUser))
		resolvedUser := "anonymous"
		authenticated := false
		viaCookie := false
		var sessRoles []string

		// 1. Check signed OIDC browser session cookie if present.
		if ck, err := r.Cookie(cookieSession); err == nil && ck.Value != "" {
			if sess, vErr := s.oidc.verifySession(ck.Value); vErr == nil && sess.User != "" {
				resolvedUser = sess.User
				sessRoles = sess.Groups
				authenticated = true
				viaCookie = true
			}
		}

		// 2. Check Authorization: Bearer header (static token or OIDC JWT).
		authz := r.Header.Get("Authorization")
		if strings.HasPrefix(authz, "Bearer ") {
			bearer := strings.TrimSpace(strings.TrimPrefix(authz, "Bearer "))
			if s.cfg.AuthToken != "" && subtle.ConstantTimeCompare([]byte(bearer), []byte(s.cfg.AuthToken)) == 1 {
				authenticated = true
				viaCookie = false
				if clientHeaderUser != "" {
					resolvedUser = clientHeaderUser
				} else {
					resolvedUser = "admin"
				}
			} else if s.cfg.OIDCEnabled && strings.Count(bearer, ".") == 2 {
				claims, err := s.oidc.verifyIDToken(r.Context(), bearer)
				if err != nil {
					r.Header.Set(httpx.HeaderUser, "anonymous")
					s.recordAudit(r, nil, r.URL.Path, "", http.StatusUnauthorized, "deny")
					httpx.WriteError(w, http.StatusUnauthorized, "invalid OIDC Bearer JWT: "+err.Error())
					return
				}
				user, _, groups := extractIdentityAndGroups(claims, s.cfg.OIDCGroupsClaim)
				isAdmin := s.cfg.OIDCAdminGroup != "" && strings.Contains(","+strings.Join(groups, ",")+",", ","+s.cfg.OIDCAdminGroup+",")
				s.syncOIDCUserToConsiglio(r.Context(), user, groups, isAdmin)
				resolvedUser = user
				sessRoles = groups
				authenticated = true
				viaCookie = false
			}
		}

		// 3. Check verified mTLS client certificate.
		if !authenticated && r.TLS != nil && len(r.TLS.VerifiedChains) > 0 {
			authenticated = true
			viaCookie = false
			if clientHeaderUser != "" {
				resolvedUser = clientHeaderUser
			} else if len(r.TLS.PeerCertificates) > 0 && r.TLS.PeerCertificates[0].Subject.CommonName != "" {
				resolvedUser = r.TLS.PeerCertificates[0].Subject.CommonName
			}
		}

		// 4. Explicit opt-in trust for X-GONDOLIER-USER header (dev/proxy mode only).
		if !authenticated && s.cfg.TrustUserHeader && clientHeaderUser != "" {
			resolvedUser = clientHeaderUser
		}

		// Always overwrite X-GONDOLIER-USER so untrusted client-supplied values are ignored.
		r.Header.Set(httpx.HeaderUser, resolvedUser)

		if s.cfg.AuthEnabled && !isPublicDoganaPath(r.URL.Path) && !authenticated {
			s.recordAudit(r, nil, r.URL.Path, "", http.StatusUnauthorized, "deny")
			httpx.WriteError(w, http.StatusUnauthorized, "authentication required")
			return
		}

		// CSRF protection for cookie-authenticated mutating requests.
		if viaCookie && isMutatingMethod(r.Method) {
			if err := checkCSRF(r); err != nil {
				s.recordAudit(r, sessRoles, r.URL.Path, "", http.StatusForbidden, "deny")
				httpx.WriteError(w, http.StatusForbidden, err.Error())
				return
			}
		}

		// Deny by default for any registered non-public route missing an authorization policy.
		if !isPublicDoganaPath(r.URL.Path) {
			if _, pattern := s.mux.Handler(r); pattern != "" {
				if _, mapped := s.routePolicies[pattern]; !mapped {
					s.recordAudit(r, sessRoles, pattern, "", http.StatusForbidden, "deny")
					httpx.WriteError(w, http.StatusForbidden, "route has no authorization policy")
					return
				}
			}
		}

		ctx := context.WithValue(r.Context(), authContextKey{}, reqAuthInfo{
			user:          resolvedUser,
			authenticated: authenticated,
			viaCookie:     viaCookie,
			roles:         sessRoles,
		})
		next.ServeHTTP(w, r.WithContext(ctx))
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
	s.handle("GET /health", RoutePolicy{Kind: PolicyPublic}, s.handleHealth)
	s.handle("GET /version", RoutePolicy{Kind: PolicyPublic}, s.handleVersion)
	s.handle("GET /system/services", RoutePolicy{Kind: PolicyAuthenticated}, s.handleSystemServices)
	s.handle("GET /auth/user", RoutePolicy{Kind: PolicyAuthenticated}, s.handleAuthUser)
	s.handle("GET /auth/oidc/config", RoutePolicy{Kind: PolicyPublic}, s.handleOIDCConfig)
	s.handle("GET /auth/oidc/login", RoutePolicy{Kind: PolicyPublic}, s.handleOIDCLogin)
	s.handle("GET /auth/oidc/callback", RoutePolicy{Kind: PolicyPublic}, s.handleOIDCCallback)
	s.handle("POST /auth/logout", RoutePolicy{Kind: PolicyPublic}, s.handleLogout)
	s.handleHandler("GET /stream", RoutePolicy{Kind: PolicyAuthenticated}, s.events)

	// Audit Log (Admin only)
	s.handle("GET /audit", RoutePolicy{Kind: PolicyAdmin}, s.handleListAudit)
	s.handle("GET /audit/verify", RoutePolicy{Kind: PolicyAdmin}, s.handleVerifyAudit)

	// Applications (Archivio + Vaporetto)
	s.handle("GET /applications", RoutePolicy{Kind: PolicyAuthenticated}, s.handleListApplications)
	s.handle("POST /applications", RoutePolicy{Kind: PolicyApp, Verb: model.AuthWrite, AppFromBody: "name"}, s.handleCreateApplication)
	s.handle("GET /applications/{app}", RoutePolicy{Kind: PolicyApp, Verb: model.AuthRead, AppParam: "app"}, s.handleGetApplication)
	s.handle("DELETE /applications/{app}", RoutePolicy{Kind: PolicyApp, Verb: model.AuthWrite, AppParam: "app"}, s.handleDeleteApplication)
	s.handle("GET /applications/{app}/pipelineConfigs", RoutePolicy{Kind: PolicyApp, Verb: model.AuthRead, AppParam: "app"}, s.handleAppPipelineConfigs)
	s.handle("GET /applications/{app}/pipelineConfigs/{name}", RoutePolicy{Kind: PolicyApp, Verb: model.AuthRead, AppParam: "app"}, s.handleGetPipelineConfig)
	s.handle("GET /applications/{app}/pipelines", RoutePolicy{Kind: PolicyApp, Verb: model.AuthRead, AppParam: "app"}, s.handleAppExecutions)
	s.handle("GET /applications/{app}/tasks", RoutePolicy{Kind: PolicyApp, Verb: model.AuthRead, AppParam: "app"}, s.handleAppTasks)
	s.handle("GET /applications/{app}/clusters", RoutePolicy{Kind: PolicyApp, Verb: model.AuthRead, AppParam: "app"}, s.handleAppClusters)
	s.handle("GET /applications/{app}/clusters/{account}/{cluster}", RoutePolicy{Kind: PolicyApp, Verb: model.AuthRead, AppParam: "app", AccountParam: "account"}, s.handleGetCluster)
	s.handle("GET /applications/{app}/serverGroups", RoutePolicy{Kind: PolicyApp, Verb: model.AuthRead, AppParam: "app"}, s.handleAppServerGroups)
	s.handle("GET /applications/{app}/loadBalancers", RoutePolicy{Kind: PolicyApp, Verb: model.AuthRead, AppParam: "app"}, s.handleAppLoadBalancers)
	s.handle("GET /applications/{app}/securityGroups", RoutePolicy{Kind: PolicyApp, Verb: model.AuthRead, AppParam: "app"}, s.handleAppSecurityGroups)

	// Pipelines & Executions (Archivio + Doge)
	s.handle("GET /pipelines", RoutePolicy{Kind: PolicyAuthenticated}, s.handleListAllExecutions)
	s.handle("POST /pipelines", RoutePolicy{Kind: PolicyApp, Verb: model.AuthWrite, AppFromBody: "application"}, s.handleSavePipeline)
	s.handle("DELETE /pipelines/{app}/{name}", RoutePolicy{Kind: PolicyApp, Verb: model.AuthWrite, AppParam: "app"}, s.handleDeletePipeline)
	s.handle("POST /pipelines/{app}/{pipelineName}", RoutePolicy{Kind: PolicyApp, Verb: model.AuthExecute, AppParam: "app"}, s.handleTriggerPipeline)
	s.handle("GET /pipelines/{id}", RoutePolicy{Kind: PolicyApp, Verb: model.AuthRead, ExecIDParam: "id"}, s.handleGetExecution)
	s.handle("PUT /pipelines/{id}/cancel", RoutePolicy{Kind: PolicyApp, Verb: model.AuthExecute, ExecIDParam: "id"}, s.handleCancelExecution)
	s.handle("PUT /pipelines/{id}/pause", RoutePolicy{Kind: PolicyApp, Verb: model.AuthExecute, ExecIDParam: "id"}, s.handlePauseExecution)
	s.handle("PUT /pipelines/{id}/resume", RoutePolicy{Kind: PolicyApp, Verb: model.AuthExecute, ExecIDParam: "id"}, s.handleResumeExecution)
	s.handle("PATCH /pipelines/{id}/stages/{stageId}", RoutePolicy{Kind: PolicyApp, Verb: model.AuthExecute, ExecIDParam: "id"}, s.handlePatchStage)
	s.handle("PUT /pipelines/{id}/stages/{stageId}/restart", RoutePolicy{Kind: PolicyApp, Verb: model.AuthExecute, ExecIDParam: "id"}, s.handleRestartStage)

	// Tasks (Doge)
	s.handle("POST /tasks", RoutePolicy{Kind: PolicyAccount, Verb: model.AuthWrite, TaskPayload: true}, s.handleCreateTask)
	s.handle("GET /tasks/{id}", RoutePolicy{Kind: PolicyAuthenticated}, s.handleGetTask)

	// Cloud Credentials, Infrastructure & Search (Vaporetto)
	s.handle("GET /credentials", RoutePolicy{Kind: PolicyAuthenticated}, s.handleListCredentials)
	s.handle("POST /credentials", RoutePolicy{Kind: PolicyAdmin}, s.handleUpsertCredential)
	s.handle("DELETE /credentials/{account}", RoutePolicy{Kind: PolicyAdmin}, s.handleDeleteCredential)
	s.handle("GET /serverGroups", RoutePolicy{Kind: PolicyAuthenticated}, s.handleAllServerGroups)
	s.handle("POST /ops", RoutePolicy{Kind: PolicyAccount, Verb: model.AuthWrite, OpsAccounts: true}, s.handleDirectOps)
	s.handle("GET /search", RoutePolicy{Kind: PolicyAuthenticated}, s.handleSearch)

	// Webhooks, Events & Notifications (Campanile)
	s.handle("POST /webhooks/{type}/{source}", RoutePolicy{Kind: PolicyAuthenticated}, s.handleWebhook)
	s.handle("GET /events", RoutePolicy{Kind: PolicyAuthenticated}, s.handleListEvents)
	s.handle("GET /notifications", RoutePolicy{Kind: PolicyAuthenticated}, s.handleListNotifications)
	s.registerNotificationAndLogRoutes()

	// CI / Builds / Artifacts / Docker Registry (Arsenale)
	s.handle("GET /v2/builds", RoutePolicy{Kind: PolicyAuthenticated}, s.handleListMasters)
	s.handle("GET /masters", RoutePolicy{Kind: PolicyAuthenticated}, s.handleListMasters)
	s.handle("POST /masters/{master}/jobs/{job}", RoutePolicy{Kind: PolicyAuthenticated}, s.handleTriggerBuild)
	s.handle("GET /builds/all/{master}/{job}", RoutePolicy{Kind: PolicyAuthenticated}, s.handleListBuilds)
	s.handle("GET /artifacts", RoutePolicy{Kind: PolicyAuthenticated}, s.handleListArtifacts)
	s.handle("GET /dockerRegistry/accounts", RoutePolicy{Kind: PolicyAuthenticated}, s.handleListDockerRegistries)
	s.handle("POST /dockerRegistry/accounts", RoutePolicy{Kind: PolicyAdmin}, s.handleUpsertDockerRegistry)
	s.handle("DELETE /dockerRegistry/accounts/{name}", RoutePolicy{Kind: PolicyAdmin}, s.handleDeleteDockerRegistry)
	s.handle("GET /dockerRegistry/tags", RoutePolicy{Kind: PolicyAuthenticated}, s.handleListDockerTags)
	s.handle("POST /dockerRegistry/sync", RoutePolicy{Kind: PolicyAdmin}, s.handleSyncDockerRegistries)

	// Bakery (Murano)
	s.handle("GET /bakeOptions", RoutePolicy{Kind: PolicyAuthenticated}, s.handleBakeOptions)
	s.handle("POST /bake/{region}", RoutePolicy{Kind: PolicyAuthenticated}, s.handleBake)
	s.handle("POST /bakeManifest/{type}", RoutePolicy{Kind: PolicyAuthenticated}, s.handleBakeManifest)
	s.handle("POST /kubernetes/sync", RoutePolicy{Kind: PolicyAdmin}, s.handleKubernetesSync)

	// Canary Analysis (Vedetta)
	s.handle("GET /v2/canaryConfig", RoutePolicy{Kind: PolicyAuthenticated}, s.handleListCanaryConfigs)
	s.handle("POST /v2/canaryConfig", RoutePolicy{Kind: PolicyApp, Verb: model.AuthWrite, AppFromBody: "applications"}, s.handleSaveCanaryConfig)
	s.handle("POST /v2/canaries/canary", RoutePolicy{Kind: PolicyApp, Verb: model.AuthExecute, AppFromBody: "application"}, s.handleStartCanary)
	s.handle("GET /v2/canaries/canary/{id}", RoutePolicy{Kind: PolicyAuthenticated}, s.handleGetCanary)
	s.handle("GET /v2/canaries", RoutePolicy{Kind: PolicyAuthenticated}, s.handleListCanaries)

	// Managed Delivery (Ancora)
	s.handle("GET /managed/delivery-configs", RoutePolicy{Kind: PolicyAuthenticated}, s.handleListDeliveries)
	s.handle("POST /managed/delivery-configs", RoutePolicy{Kind: PolicyApp, Verb: model.AuthWrite, AppFromBody: "application"}, s.handleUpsertDelivery)
	s.handle("GET /managed/application/{app}", RoutePolicy{Kind: PolicyApp, Verb: model.AuthRead, AppParam: "app"}, s.handleManagedApp)
	s.handle("POST /managed/reconcile", RoutePolicy{Kind: PolicyAdmin}, s.handleManagedReconcile)

	// RBAC / Consiglio (Admin only)
	s.handle("GET /roles", RoutePolicy{Kind: PolicyAdmin}, s.handleListRoles)
	s.handle("PUT /roles/{user}", RoutePolicy{Kind: PolicyAdmin}, s.handleSetUserRoles)
	s.handle("POST /roles/sync", RoutePolicy{Kind: PolicyAdmin}, s.handleSyncRoles)

	// Projects (Archivio)
	s.handle("GET /projects", RoutePolicy{Kind: PolicyAuthenticated}, s.handleListProjects)
	s.handle("POST /projects", RoutePolicy{Kind: PolicyApp, Verb: model.AuthWrite, ProjectsBody: true}, s.handleSaveProject)

	s.registerGitTemplateRoutes()
	s.registerBackupRoutes()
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
	if !s.cfg.ConsiglioEnabled || s.consiglio.BaseURL == "" {
		s.proxyJSON(w, r, s.archivio, http.MethodGet, "/v2/applications")
		return
	}
	var apps []model.Application
	if err := s.archivio.DoJSON(r.Context(), http.MethodGet, "/v2/applications", nil, &apps); err != nil {
		httpx.WriteError(w, http.StatusBadGateway, err.Error())
		return
	}
	perm, err := s.fetchUserPermission(r.Context(), httpx.UserFromRequest(r))
	if err != nil {
		httpx.WriteJSON(w, http.StatusOK, apps)
		return
	}
	filtered := make([]model.Application, 0, len(apps))
	for _, a := range apps {
		if canReadApp(perm, a.Name) {
			filtered = append(filtered, a)
		}
	}
	httpx.WriteJSON(w, http.StatusOK, filtered)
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
	if !s.cfg.ConsiglioEnabled || s.consiglio.BaseURL == "" {
		s.proxyJSON(w, r, s.doge, http.MethodGet, "/pipelines")
		return
	}
	var execs []model.Execution
	if err := s.doge.DoJSON(r.Context(), http.MethodGet, "/pipelines", nil, &execs); err != nil {
		httpx.WriteError(w, http.StatusBadGateway, err.Error())
		return
	}
	perm, err := s.fetchUserPermission(r.Context(), httpx.UserFromRequest(r))
	if err != nil {
		httpx.WriteJSON(w, http.StatusOK, execs)
		return
	}
	filtered := make([]model.Execution, 0, len(execs))
	for _, ex := range execs {
		if ex.Application == "" || canReadApp(perm, ex.Application) {
			filtered = append(filtered, ex)
		}
	}
	httpx.WriteJSON(w, http.StatusOK, filtered)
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
	if !s.cfg.ConsiglioEnabled || s.consiglio.BaseURL == "" {
		s.proxyJSON(w, r, s.vaporetto, http.MethodGet, "/credentials")
		return
	}
	var accounts []model.Account
	if err := s.vaporetto.DoJSON(r.Context(), http.MethodGet, "/credentials", nil, &accounts); err != nil {
		httpx.WriteError(w, http.StatusBadGateway, err.Error())
		return
	}
	perm, err := s.fetchUserPermission(r.Context(), httpx.UserFromRequest(r))
	if err != nil {
		httpx.WriteJSON(w, http.StatusOK, accounts)
		return
	}
	filtered := make([]model.Account, 0, len(accounts))
	for _, acc := range accounts {
		if canReadAccount(perm, acc.Name) {
			filtered = append(filtered, acc)
		}
	}
	httpx.WriteJSON(w, http.StatusOK, filtered)
}

func (s *Server) handleUpsertCredential(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.vaporetto, http.MethodPost, "/credentials")
	if s.cfg.ConsiglioEnabled && s.consiglio.BaseURL != "" {
		_ = s.consiglio.DoJSON(r.Context(), http.MethodPost, "/sync", nil, nil)
	}
}

func (s *Server) handleDeleteCredential(w http.ResponseWriter, r *http.Request) {
	acc := r.PathValue("account")
	if err := s.vaporetto.DoJSON(r.Context(), http.MethodDelete, "/credentials/"+url.PathEscape(acc), nil, nil); err != nil {
		httpx.WriteError(w, http.StatusBadGateway, err.Error())
		return
	}
	if s.cfg.ConsiglioEnabled && s.consiglio.BaseURL != "" {
		_ = s.consiglio.DoJSON(r.Context(), http.MethodPost, "/sync", nil, nil)
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleAllServerGroups(w http.ResponseWriter, r *http.Request) {
	if !s.cfg.ConsiglioEnabled || s.consiglio.BaseURL == "" {
		s.proxyJSON(w, r, s.vaporetto, http.MethodGet, "/serverGroups")
		return
	}
	var sgs []model.ServerGroup
	if err := s.vaporetto.DoJSON(r.Context(), http.MethodGet, "/serverGroups", nil, &sgs); err != nil {
		httpx.WriteError(w, http.StatusBadGateway, err.Error())
		return
	}
	perm, err := s.fetchUserPermission(r.Context(), httpx.UserFromRequest(r))
	if err != nil {
		httpx.WriteJSON(w, http.StatusOK, sgs)
		return
	}
	filtered := make([]model.ServerGroup, 0, len(sgs))
	for _, sg := range sgs {
		if sg.Application == "" || canReadApp(perm, sg.Application) {
			filtered = append(filtered, sg)
		}
	}
	httpx.WriteJSON(w, http.StatusOK, filtered)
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
	if !s.cfg.ConsiglioEnabled || s.consiglio.BaseURL == "" {
		s.proxyJSON(w, r, s.ancora, http.MethodGet, "/delivery-configs")
		return
	}
	var cfgs []model.DeliveryConfig
	if err := s.ancora.DoJSON(r.Context(), http.MethodGet, "/delivery-configs", nil, &cfgs); err != nil {
		httpx.WriteError(w, http.StatusBadGateway, err.Error())
		return
	}
	perm, err := s.fetchUserPermission(r.Context(), httpx.UserFromRequest(r))
	if err != nil {
		httpx.WriteJSON(w, http.StatusOK, cfgs)
		return
	}
	filtered := make([]model.DeliveryConfig, 0, len(cfgs))
	for _, dc := range cfgs {
		if dc.Application == "" || canReadApp(perm, dc.Application) {
			filtered = append(filtered, dc)
		}
	}
	httpx.WriteJSON(w, http.StatusOK, filtered)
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
