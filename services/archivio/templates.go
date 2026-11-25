package archivio

import (
	"fmt"
	"net/http"
	"sort"
	"strings"

	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
	"gondolier/fondamenta/templates"
)

func (s *Server) registerGitTemplateRoutes() {
	// Pipeline Templates
	s.mux.HandleFunc("GET /pipelineTemplates", s.handleListTemplates)
	s.mux.HandleFunc("POST /pipelineTemplates", s.handleSaveTemplate)
	s.mux.HandleFunc("POST /pipelineTemplates/plan", s.handlePlanTemplate)
	s.mux.HandleFunc("GET /pipelineTemplates/{id}", s.handleGetTemplateLatest)
	s.mux.HandleFunc("GET /pipelineTemplates/{id}/{version}", s.handleGetTemplateVersion)
	s.mux.HandleFunc("DELETE /pipelineTemplates/{id}/{version}", s.handleDeleteTemplateVersion)

	// Pipeline Repositories (Pipeline-as-Code)
	s.mux.HandleFunc("GET /pipelineRepos", s.handleListPipelineRepos)
	s.mux.HandleFunc("POST /pipelineRepos", s.handleSavePipelineRepo)
	s.mux.HandleFunc("GET /pipelineRepos/{id}", s.handleGetPipelineRepo)
	s.mux.HandleFunc("DELETE /pipelineRepos/{id}", s.handleDeletePipelineRepo)
	s.mux.HandleFunc("POST /pipelineRepos/{id}/sync", s.handleSyncPipelineRepo)
}

func templateKey(id, version string) string {
	return id + "@" + version
}

func (s *Server) handleListTemplates(w http.ResponseWriter, r *http.Request) {
	idFilter := strings.TrimSpace(r.URL.Query().Get("id"))
	all := s.pipelineTemplates.List()
	if idFilter == "" {
		sort.Slice(all, func(i, j int) bool {
			if all[i].ID == all[j].ID {
				return all[i].UpdateTs > all[j].UpdateTs
			}
			return all[i].ID < all[j].ID
		})
		httpx.WriteJSON(w, http.StatusOK, all)
		return
	}
	out := make([]model.PipelineTemplate, 0)
	for _, t := range all {
		if t.ID == idFilter {
			out = append(out, t)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].UpdateTs > out[j].UpdateTs })
	httpx.WriteJSON(w, http.StatusOK, out)
}

func (s *Server) handleSaveTemplate(w http.ResponseWriter, r *http.Request) {
	var tpl model.PipelineTemplate
	if err := httpx.DecodeJSON(r, &tpl); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid pipeline template payload: "+err.Error())
		return
	}
	tpl.ID = strings.TrimSpace(tpl.ID)
	if tpl.ID == "" {
		httpx.WriteError(w, http.StatusBadRequest, "pipeline template id is required")
		return
	}
	tpl.Version = strings.TrimSpace(tpl.Version)
	if tpl.Version == "" {
		tpl.Version = "v1"
	}
	if tpl.Stages == nil {
		tpl.Stages = []model.StageConfig{}
	}
	tpl.UpdateTs = model.NowMillis()
	tpl.LastModifiedBy = httpx.UserFromRequest(r)

	if err := s.pipelineTemplates.Put(templateKey(tpl.ID, tpl.Version), tpl); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusOK, tpl)
}

func (s *Server) lookupTemplate(id, version string) (model.PipelineTemplate, bool) {
	id = strings.TrimSpace(id)
	version = strings.TrimSpace(version)
	if version != "" && version != "latest" {
		return s.pipelineTemplates.Get(templateKey(id, version))
	}
	var best model.PipelineTemplate
	found := false
	for _, t := range s.pipelineTemplates.List() {
		if t.ID != id {
			continue
		}
		if !found || t.UpdateTs > best.UpdateTs || (t.UpdateTs == best.UpdateTs && t.Version > best.Version) {
			best = t
			found = true
		}
	}
	return best, found
}

func (s *Server) handleGetTemplateLatest(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	version := r.URL.Query().Get("version")
	tpl, ok := s.lookupTemplate(id, version)
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, fmt.Sprintf("pipeline template not found: %s", id))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, tpl)
}

func (s *Server) handleGetTemplateVersion(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	version := r.PathValue("version")
	tpl, ok := s.lookupTemplate(id, version)
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, fmt.Sprintf("pipeline template not found: %s@%s", id, version))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, tpl)
}

func (s *Server) handleDeleteTemplateVersion(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	version := r.PathValue("version")
	if err := s.pipelineTemplates.Delete(templateKey(id, version)); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handlePlanTemplate(w http.ResponseWriter, r *http.Request) {
	var pipe model.Pipeline
	if err := httpx.DecodeJSON(r, &pipe); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid pipeline payload: "+err.Error())
		return
	}
	if pipe.Template == nil || strings.TrimSpace(pipe.Template.ID) == "" {
		httpx.WriteError(w, http.StatusBadRequest, "pipeline.template.id is required")
		return
	}
	tpl, ok := s.lookupTemplate(pipe.Template.ID, pipe.Template.Version)
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, fmt.Sprintf("pipeline template not found: %s@%s", pipe.Template.ID, pipe.Template.Version))
		return
	}
	plan, _ := templates.Render(tpl, pipe)
	httpx.WriteJSON(w, http.StatusOK, plan)
}
