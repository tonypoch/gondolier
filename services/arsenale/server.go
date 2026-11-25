package arsenale

import (
	"context"
	"fmt"
	"net/http"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"gondolier/fondamenta/client"
	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
	"gondolier/fondamenta/netguard"
	"gondolier/fondamenta/storage"
)

// RegistryInit holds optional initial Docker Registry v2 configuration for Arsenale.
type RegistryInit struct {
	Address       string
	ClientAddress string
}

// Server implements the Arsenale CI/SCM/Registry integration service.
type Server struct {
	startedAt  time.Time
	campanile  *client.Client
	masters    *storage.Store[model.BuildMaster]
	builds     *storage.Store[model.Build]
	artifacts  *storage.Store[model.Artifact]
	registries *storage.Store[model.DockerRegistryAccount]
	tags       *storage.Store[model.DockerTagRecord]

	mu             sync.Mutex
	seqNums        map[string]int
	seededAccounts map[string]bool
	initRegURL     string
	mux            *http.ServeMux
}

// New creates a new Arsenale service.
func New(dataDir, campanileURL string, regInit ...RegistryInit) (*Server, error) {
	dir := ""
	if dataDir != "" {
		dir = filepath.Join(dataDir, "arsenale")
	}
	masters, err := storage.New[model.BuildMaster](dir, "masters.json")
	if err != nil {
		return nil, err
	}
	builds, err := storage.New[model.Build](dir, "builds.json")
	if err != nil {
		return nil, err
	}
	artifacts, err := storage.New[model.Artifact](dir, "artifacts.json")
	if err != nil {
		return nil, err
	}
	registries, err := storage.New[model.DockerRegistryAccount](dir, "registries.json")
	if err != nil {
		return nil, err
	}
	tags, err := storage.New[model.DockerTagRecord](dir, "docker_tags.json")
	if err != nil {
		return nil, err
	}

	// Register default local & CI masters if none exist.
	if masters.Count() == 0 {
		_ = masters.PutNoHistory("gondolier-ci", model.BuildMaster{Name: "gondolier-ci", Type: "local", Enabled: true})
		_ = masters.PutNoHistory("github-actions", model.BuildMaster{Name: "github-actions", Type: "github-actions", Address: "https://api.github.com", Enabled: true})
		_ = masters.PutNoHistory("jenkins-primary", model.BuildMaster{Name: "jenkins-primary", Type: "jenkins", Address: "http://jenkins.internal:8080", Enabled: true})
	}

	// Register default Docker Registry v2 account if configured via environment/init.
	initRegURL := ""
	if len(regInit) > 0 && strings.TrimSpace(regInit[0].Address) != "" {
		initRegURL = strings.TrimRight(strings.TrimSpace(regInit[0].Address), "/")
		_ = registries.PutNoHistory("default-registry", model.DockerRegistryAccount{
			Name:          "default-registry",
			Address:       regInit[0].Address,
			ClientAddress: regInit[0].ClientAddress,
			Enabled:       true,
		})
	}

	seq := make(map[string]int)
	for _, b := range builds.List() {
		k := b.Master + "/" + b.Job
		if b.Number > seq[k] {
			seq[k] = b.Number
		}
	}

	s := &Server{
		startedAt:      time.Now(),
		campanile:      client.New(campanileURL),
		masters:        masters,
		builds:         builds,
		artifacts:      artifacts,
		registries:     registries,
		tags:           tags,
		seqNums:        seq,
		seededAccounts: make(map[string]bool),
		initRegURL:     initRegURL,
		mux:            http.NewServeMux(),
	}
	s.routes()
	return s, nil
}

// Handler returns the wrapped HTTP handler for Arsenale.
func (s *Server) Handler() http.Handler {
	return httpx.Wrap("arsenale", s.mux)
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /health", s.handleHealth)
	s.mux.HandleFunc("GET /masters", s.handleListMasters)
	s.mux.HandleFunc("POST /masters", s.handleAddMaster)
	s.mux.HandleFunc("GET /jobs/{master}", s.handleListJobs)
	s.mux.HandleFunc("POST /masters/{master}/jobs/{job}", s.handleTriggerBuild)
	s.mux.HandleFunc("GET /builds/all/{master}/{job}", s.handleListBuilds)
	s.mux.HandleFunc("GET /builds/status/{buildNumber}/{master}/{job}", s.handleGetBuild)
	s.mux.HandleFunc("GET /artifacts", s.handleListArtifacts)
	s.mux.HandleFunc("POST /artifacts", s.handleRegisterArtifact)

	// Docker Registry v2 endpoints
	s.mux.HandleFunc("GET /dockerRegistry/accounts", s.handleListRegistries)
	s.mux.HandleFunc("POST /dockerRegistry/accounts", s.handleUpsertRegistry)
	s.mux.HandleFunc("DELETE /dockerRegistry/accounts/{name}", s.handleDeleteRegistry)
	s.mux.HandleFunc("GET /dockerRegistry/tags", s.handleListDockerTags)
	s.mux.HandleFunc("POST /dockerRegistry/sync", s.handleSyncDockerRegistries)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, httpx.HealthResponse{
		Service: "arsenale",
		Status:  "UP",
		Version: "1.0.0",
		Uptime:  time.Since(s.startedAt).Round(time.Second).String(),
	})
}

func (s *Server) handleListMasters(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, s.masters.List())
}

func (s *Server) handleAddMaster(w http.ResponseWriter, r *http.Request) {
	var m model.BuildMaster
	if err := httpx.DecodeJSON(r, &m); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if m.Name == "" {
		httpx.WriteError(w, http.StatusBadRequest, "master name required")
		return
	}
	if m.Address != "" {
		if err := netguard.ValidateURL(m.Address); err != nil {
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	if err := s.masters.PutNoHistory(m.Name, m); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusOK, m)
}

func (s *Server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	master := r.PathValue("master")
	seen := make(map[string]struct{})
	for _, b := range s.builds.List() {
		if b.Master == master {
			seen[b.Job] = struct{}{}
		}
	}
	jobs := make([]string, 0, len(seen))
	for j := range seen {
		jobs = append(jobs, j)
	}
	sort.Strings(jobs)
	httpx.WriteJSON(w, http.StatusOK, jobs)
}

func (s *Server) handleTriggerBuild(w http.ResponseWriter, r *http.Request) {
	master := r.PathValue("master")
	job := r.PathValue("job")

	var params map[string]any
	_ = httpx.DecodeJSON(r, &params)

	s.mu.Lock()
	k := master + "/" + job
	s.seqNums[k]++
	num := s.seqNums[k]
	s.mu.Unlock()

	now := model.NowMillis()
	version := fmt.Sprintf("v1.0.%d", num)
	if v, ok := params["version"].(string); ok && v != "" {
		version = v
	}
	branch := "main"
	if b, ok := params["branch"].(string); ok && b != "" {
		branch = b
	}

	artifact := model.Artifact{
		Type:      "docker/image",
		Name:      fmt.Sprintf("registry.local/%s", job),
		Version:   version,
		Reference: fmt.Sprintf("registry.local/%s:%s", job, version),
	}
	_ = s.artifacts.PutNoHistory(artifact.Reference, artifact)

	build := model.Build{
		Master:    master,
		Job:       job,
		Number:    num,
		Building:  false,
		Result:    "SUCCESS",
		Timestamp: now,
		Duration:  420,
		URL:       fmt.Sprintf("http://ci.local/%s/job/%s/%d", master, job, num),
		Artifacts: []model.Artifact{artifact},
		SCM: []model.SCMCommit{
			{Branch: branch, SHA1: httpx.NewID()[:12], Message: fmt.Sprintf("Build #%d for %s", num, job)},
		},
		Params: params,
	}

	buildKey := fmt.Sprintf("%s/%s/%d", master, job, num)
	if err := s.builds.PutNoHistory(buildKey, build); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}

	go s.notifyCampanileBuild(build)
	httpx.WriteJSON(w, http.StatusOK, build)
}

func (s *Server) notifyCampanileBuild(b model.Build) {
	if s.campanile.BaseURL == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ev := model.Event{
		Details: model.EventDetails{
			Source:  "arsenale",
			Type:    "build",
			Created: model.NowMillis(),
		},
		Content: map[string]any{
			"master": b.Master,
			"project": map[string]any{
				"name":      b.Job,
				"lastBuild": b,
			},
			"artifacts": b.Artifacts,
		},
	}
	_ = s.campanile.DoJSON(ctx, http.MethodPost, "/", ev, nil)
}

func (s *Server) handleListBuilds(w http.ResponseWriter, r *http.Request) {
	master := r.PathValue("master")
	job := r.PathValue("job")
	out := make([]model.Build, 0)
	for _, b := range s.builds.List() {
		if b.Master == master && b.Job == job {
			out = append(out, b)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Number > out[j].Number })
	httpx.WriteJSON(w, http.StatusOK, out)
}

func (s *Server) handleGetBuild(w http.ResponseWriter, r *http.Request) {
	master := r.PathValue("master")
	job := r.PathValue("job")
	num, err := strconv.Atoi(r.PathValue("buildNumber"))
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid build number")
		return
	}
	key := fmt.Sprintf("%s/%s/%d", master, job, num)
	b, ok := s.builds.Get(key)
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "build not found")
		return
	}
	httpx.WriteJSON(w, http.StatusOK, b)
}

func (s *Server) handleListArtifacts(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, s.artifacts.List())
}

func (s *Server) handleRegisterArtifact(w http.ResponseWriter, r *http.Request) {
	var a model.Artifact
	if err := httpx.DecodeJSON(r, &a); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if a.Reference == "" {
		a.Reference = a.Name + ":" + a.Version
	}
	if err := s.artifacts.PutNoHistory(a.Reference, a); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	go s.emitDockerEvent(a.ArtifactAccount, "", a.Name, a.Version, "", a)
	httpx.WriteJSON(w, http.StatusOK, a)
}

func (s *Server) handleListRegistries(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, s.registries.List())
}

func (s *Server) handleUpsertRegistry(w http.ResponseWriter, r *http.Request) {
	var acc model.DockerRegistryAccount
	if err := httpx.DecodeJSON(r, &acc); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if acc.Name == "" || acc.Address == "" {
		httpx.WriteError(w, http.StatusBadRequest, "registry name and address are required")
		return
	}
	if !acc.Enabled {
		acc.Enabled = true
	}
	if err := s.registries.PutNoHistory(acc.Name, acc); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	// Baseline-index current tags on newly registered account so future pushes fire events.
	_, _ = s.pollSingleRegistry(r.Context(), acc, false)
	s.mu.Lock()
	s.seededAccounts[acc.Name] = true
	s.mu.Unlock()

	httpx.WriteJSON(w, http.StatusOK, acc)
}

func (s *Server) handleDeleteRegistry(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	_ = s.registries.Delete(name)
	s.mu.Lock()
	delete(s.seededAccounts, name)
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleListDockerTags(w http.ResponseWriter, r *http.Request) {
	accFilter := r.URL.Query().Get("account")
	repoFilter := r.URL.Query().Get("repository")
	out := make([]model.DockerTagRecord, 0)
	for _, rec := range s.tags.List() {
		if accFilter != "" && rec.Account != accFilter {
			continue
		}
		if repoFilter != "" && rec.Repository != repoFilter {
			continue
		}
		out = append(out, rec)
	}
	httpx.WriteJSON(w, http.StatusOK, out)
}

func (s *Server) handleSyncDockerRegistries(w http.ResponseWriter, r *http.Request) {
	// Ensure any unseeded accounts are marked seeded if requested via ?emit=true, or run normal delta poll.
	if r.URL.Query().Get("emit") == "true" {
		s.mu.Lock()
		for _, acc := range s.registries.List() {
			s.seededAccounts[acc.Name] = true
		}
		s.mu.Unlock()
	}
	arts, err := s.PollRegistries(r.Context(), true)
	errMsg := ""
	if err != nil {
		errMsg = err.Error()
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"discovered": arts,
		"count":      len(arts),
		"error":      errMsg,
	})
}
