package dogana

import (
	"bytes"
	"io"
	"net/http"
	"net/url"

	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
	"gondolier/fondamenta/trace"
)

func (s *Server) registerGitTemplateRoutes() {
	// Raw webhook passthrough so HMAC signatures and provider headers remain intact.
	s.handle("POST /webhooks/git/{provider}", RoutePolicy{Kind: PolicyPublic}, s.handleRawWebhookProxy)
	s.handle("POST /webhooks/webhook/{source}", RoutePolicy{Kind: PolicyPublic}, s.handleRawWebhookProxy)

	// Pipeline Templates (Archivio)
	s.handle("GET /pipelineTemplates", RoutePolicy{Kind: PolicyAuthenticated}, s.handleListPipelineTemplates)
	s.handle("POST /pipelineTemplates", RoutePolicy{Kind: PolicyAdmin}, s.handleSavePipelineTemplate)
	s.handle("POST /pipelineTemplates/plan", RoutePolicy{Kind: PolicyAuthenticated}, s.handlePlanPipelineTemplate)
	s.handle("GET /pipelineTemplates/{id}", RoutePolicy{Kind: PolicyAuthenticated}, s.handleGetPipelineTemplate)
	s.handle("GET /pipelineTemplates/{id}/{version}", RoutePolicy{Kind: PolicyAuthenticated}, s.handleGetPipelineTemplateVersion)
	s.handle("DELETE /pipelineTemplates/{id}/{version}", RoutePolicy{Kind: PolicyAdmin}, s.handleDeletePipelineTemplateVersion)

	// Pipeline Repositories / Pipeline-as-Code (Archivio)
	s.handle("GET /pipelineRepos", RoutePolicy{Kind: PolicyAuthenticated}, s.handleListPipelineRepos)
	s.handle("POST /pipelineRepos", RoutePolicy{Kind: PolicyApp, Verb: model.AuthWrite, AppFromBody: "application"}, s.handleSavePipelineRepo)
	s.handle("GET /pipelineRepos/{id}", RoutePolicy{Kind: PolicyAuthenticated}, s.handleGetPipelineRepo)
	s.handle("DELETE /pipelineRepos/{id}", RoutePolicy{Kind: PolicyAdmin}, s.handleDeletePipelineRepo)
	s.handle("POST /pipelineRepos/{id}/sync", RoutePolicy{Kind: PolicyAdmin}, s.handleSyncPipelineRepo)
}

func (s *Server) handleRawWebhookProxy(w http.ResponseWriter, r *http.Request) {
	rawBody, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	targetURL := s.campanile.BaseURL + r.URL.Path
	if r.URL.RawQuery != "" {
		targetURL += "?" + r.URL.RawQuery
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, targetURL, bytes.NewReader(rawBody))
	if err != nil {
		httpx.WriteError(w, http.StatusBadGateway, err.Error())
		return
	}
	for _, hdr := range []string{
		"Content-Type",
		"X-Hub-Signature-256",
		"X-Hub-Signature",
		"X-Gitlab-Token",
		"X-GitHub-Event",
		"X-Gitlab-Event",
		"X-Event-Key",
		"X-Gondolier-Signature",
	} {
		if v := r.Header.Get(hdr); v != "" {
			req.Header.Set(hdr, v)
		}
	}
	req.Header.Set(httpx.HeaderUser, httpx.UserFromRequest(r))
	trace.Inject(r.Context(), req.Header)
	httpx.SignInternalRequest(req)

	resp, err := s.campanile.HTTPClient.Do(req)
	if err != nil {
		httpx.WriteError(w, http.StatusBadGateway, err.Error())
		return
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if ct := resp.Header.Get("Content-Type"); ct != "" {
		w.Header().Set("Content-Type", ct)
	} else {
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(respBody)
}

func (s *Server) handleListPipelineTemplates(w http.ResponseWriter, r *http.Request) {
	q := ""
	if r.URL.RawQuery != "" {
		q = "?" + r.URL.RawQuery
	}
	s.proxyJSON(w, r, s.archivio, http.MethodGet, "/pipelineTemplates"+q)
}

func (s *Server) handleSavePipelineTemplate(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.archivio, http.MethodPost, "/pipelineTemplates")
}

func (s *Server) handlePlanPipelineTemplate(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.archivio, http.MethodPost, "/pipelineTemplates/plan")
}

func (s *Server) handleGetPipelineTemplate(w http.ResponseWriter, r *http.Request) {
	q := ""
	if r.URL.RawQuery != "" {
		q = "?" + r.URL.RawQuery
	}
	s.proxyJSON(w, r, s.archivio, http.MethodGet, "/pipelineTemplates/"+url.PathEscape(r.PathValue("id"))+q)
}

func (s *Server) handleGetPipelineTemplateVersion(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.archivio, http.MethodGet,
		"/pipelineTemplates/"+url.PathEscape(r.PathValue("id"))+"/"+url.PathEscape(r.PathValue("version")))
}

func (s *Server) handleDeletePipelineTemplateVersion(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.archivio, http.MethodDelete,
		"/pipelineTemplates/"+url.PathEscape(r.PathValue("id"))+"/"+url.PathEscape(r.PathValue("version")))
}

func (s *Server) handleListPipelineRepos(w http.ResponseWriter, r *http.Request) {
	q := ""
	if r.URL.RawQuery != "" {
		q = "?" + r.URL.RawQuery
	}
	var repos []model.PipelineRepository
	if err := s.archivio.DoJSON(r.Context(), http.MethodGet, "/pipelineRepos"+q, nil, &repos); err != nil {
		httpx.WriteError(w, http.StatusBadGateway, err.Error())
		return
	}
	if !s.cfg.ConsiglioEnabled {
		httpx.WriteJSON(w, http.StatusOK, repos)
		return
	}
	filtered := make([]model.PipelineRepository, 0, len(repos))
	for _, repo := range repos {
		if repo.Application == "" || s.checkConsiglioApp(r, repo.Application, model.AuthRead) == nil {
			filtered = append(filtered, repo)
		}
	}
	httpx.WriteJSON(w, http.StatusOK, filtered)
}

func (s *Server) handleSavePipelineRepo(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.archivio, http.MethodPost, "/pipelineRepos")
}

func (s *Server) handleGetPipelineRepo(w http.ResponseWriter, r *http.Request) {
	var repo model.PipelineRepository
	if err := s.archivio.DoJSON(r.Context(), http.MethodGet, "/pipelineRepos/"+url.PathEscape(r.PathValue("id")), nil, &repo); err != nil {
		httpx.WriteError(w, http.StatusNotFound, err.Error())
		return
	}
	if s.cfg.ConsiglioEnabled && repo.Application != "" {
		if err := s.checkConsiglioApp(r, repo.Application, model.AuthRead); err != nil {
			httpx.WriteError(w, http.StatusForbidden, err.Error())
			return
		}
	}
	httpx.WriteJSON(w, http.StatusOK, repo)
}

func (s *Server) handleDeletePipelineRepo(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.archivio, http.MethodDelete, "/pipelineRepos/"+url.PathEscape(r.PathValue("id")))
}

func (s *Server) handleSyncPipelineRepo(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.archivio, http.MethodPost, "/pipelineRepos/"+url.PathEscape(r.PathValue("id"))+"/sync")
}
