package dogana

import (
	"bytes"
	"io"
	"net/http"
	"net/url"

	"gondolier/fondamenta/httpx"
)

func (s *Server) registerGitTemplateRoutes() {
	// Raw webhook passthrough so HMAC signatures and provider headers remain intact.
	s.mux.HandleFunc("POST /webhooks/git/{provider}", s.handleRawWebhookProxy)
	s.mux.HandleFunc("POST /webhooks/webhook/{source}", s.handleRawWebhookProxy)

	// Pipeline Templates (Archivio)
	s.mux.HandleFunc("GET /pipelineTemplates", s.handleListPipelineTemplates)
	s.mux.HandleFunc("POST /pipelineTemplates", s.handleSavePipelineTemplate)
	s.mux.HandleFunc("POST /pipelineTemplates/plan", s.handlePlanPipelineTemplate)
	s.mux.HandleFunc("GET /pipelineTemplates/{id}", s.handleGetPipelineTemplate)
	s.mux.HandleFunc("GET /pipelineTemplates/{id}/{version}", s.handleGetPipelineTemplateVersion)
	s.mux.HandleFunc("DELETE /pipelineTemplates/{id}/{version}", s.handleDeletePipelineTemplateVersion)

	// Pipeline Repositories / Pipeline-as-Code (Archivio)
	s.mux.HandleFunc("GET /pipelineRepos", s.handleListPipelineRepos)
	s.mux.HandleFunc("POST /pipelineRepos", s.handleSavePipelineRepo)
	s.mux.HandleFunc("GET /pipelineRepos/{id}", s.handleGetPipelineRepo)
	s.mux.HandleFunc("DELETE /pipelineRepos/{id}", s.handleDeletePipelineRepo)
	s.mux.HandleFunc("POST /pipelineRepos/{id}/sync", s.handleSyncPipelineRepo)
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
	s.proxyJSON(w, r, s.archivio, http.MethodGet, "/pipelineRepos"+q)
}

func (s *Server) handleSavePipelineRepo(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.archivio, http.MethodPost, "/pipelineRepos")
}

func (s *Server) handleGetPipelineRepo(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.archivio, http.MethodGet, "/pipelineRepos/"+url.PathEscape(r.PathValue("id")))
}

func (s *Server) handleDeletePipelineRepo(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.archivio, http.MethodDelete, "/pipelineRepos/"+url.PathEscape(r.PathValue("id")))
}

func (s *Server) handleSyncPipelineRepo(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.archivio, http.MethodPost, "/pipelineRepos/"+url.PathEscape(r.PathValue("id"))+"/sync")
}
