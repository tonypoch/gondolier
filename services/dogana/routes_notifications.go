package dogana

import (
	"net/http"
	"net/url"

	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
)

func (s *Server) registerNotificationAndLogRoutes() {
	s.mux.HandleFunc("POST /notifications/test", s.handleTestNotification)
	s.mux.HandleFunc("GET /pipelines/{id}/stages/{stageId}/logs", s.handleGetStageLogs)
	s.mux.HandleFunc("GET /pipelines/{app}/{name}/history", s.handlePipelineHistory)
}

func (s *Server) handleTestNotification(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.campanile, http.MethodPost, "/notifications/test")
}

func (s *Server) handleGetStageLogs(w http.ResponseWriter, r *http.Request) {
	q := ""
	if r.URL.RawQuery != "" {
		q = "?" + r.URL.RawQuery
	}
	path := "/pipelines/" + url.PathEscape(r.PathValue("id")) + "/stages/" + url.PathEscape(r.PathValue("stageId")) + "/logs" + q
	s.proxyJSON(w, r, s.doge, http.MethodGet, path)
}

func (s *Server) handlePipelineHistory(w http.ResponseWriter, r *http.Request) {
	app := r.PathValue("app")
	name := r.PathValue("name")
	if err := s.checkConsiglioApp(r, app, model.AuthRead); err != nil {
		httpx.WriteError(w, http.StatusForbidden, err.Error())
		return
	}

	var pipe model.Pipeline
	if err := s.archivio.DoJSON(r.Context(), http.MethodGet,
		"/pipelines/"+url.PathEscape(app)+"/"+url.PathEscape(name), nil, &pipe); err != nil {
		httpx.WriteError(w, http.StatusNotFound, "pipeline not found: "+err.Error())
		return
	}

	q := ""
	if r.URL.RawQuery != "" {
		q = "?" + r.URL.RawQuery
	}
	s.proxyJSON(w, r, s.archivio, http.MethodGet, "/pipelines/"+url.PathEscape(pipe.ID)+"/history"+q)
}
