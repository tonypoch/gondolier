package archivio

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"

	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
)

const defaultPipelineRepoPath = ".gondolier/pipelines/"

type fetchedPipelineFile struct {
	Path    string
	Content []byte
}

func (s *Server) handleListPipelineRepos(w http.ResponseWriter, r *http.Request) {
	appFilter := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("application")))
	all := s.pipelineRepos.List()
	if appFilter == "" {
		httpx.WriteJSON(w, http.StatusOK, all)
		return
	}
	out := make([]model.PipelineRepository, 0)
	for _, repo := range all {
		if strings.ToLower(repo.Application) == appFilter {
			out = append(out, repo)
		}
	}
	httpx.WriteJSON(w, http.StatusOK, out)
}

func (s *Server) handleSavePipelineRepo(w http.ResponseWriter, r *http.Request) {
	var repo model.PipelineRepository
	if err := httpx.DecodeJSON(r, &repo); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid pipeline repository payload: "+err.Error())
		return
	}
	repo.Application = strings.ToLower(strings.TrimSpace(repo.Application))
	repo.Provider = strings.ToLower(strings.TrimSpace(repo.Provider))
	repo.Slug = strings.Trim(strings.TrimSpace(repo.Slug), "/")
	if repo.Application == "" || repo.Provider == "" || repo.Slug == "" {
		httpx.WriteError(w, http.StatusBadRequest, "application, provider, and slug are required")
		return
	}
	switch repo.Provider {
	case "github", "gitlab", "bitbucket":
	default:
		httpx.WriteError(w, http.StatusBadRequest, "provider must be github, gitlab, or bitbucket")
		return
	}
	if repo.Branch == "" {
		repo.Branch = "main"
	}
	if repo.Path == "" {
		repo.Path = defaultPipelineRepoPath
	}
	if repo.ID == "" {
		repo.ID = httpx.NewID()
		repo.Enabled = true
	}
	repo.UpdateTs = model.NowMillis()

	if err := s.pipelineRepos.Put(repo.ID, repo); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusOK, repo)
}

func (s *Server) handleGetPipelineRepo(w http.ResponseWriter, r *http.Request) {
	repo, ok := s.pipelineRepos.Get(r.PathValue("id"))
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "pipeline repository not found")
		return
	}
	httpx.WriteJSON(w, http.StatusOK, repo)
}

func (s *Server) handleDeletePipelineRepo(w http.ResponseWriter, r *http.Request) {
	if err := s.pipelineRepos.Delete(r.PathValue("id")); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleSyncPipelineRepo(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	repo, ok := s.pipelineRepos.Get(id)
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "pipeline repository not found")
		return
	}

	var syncReq struct {
		Commit string `json:"commit"`
		Branch string `json:"branch"`
	}
	_ = httpx.DecodeJSON(r, &syncReq)
	if syncReq.Branch != "" {
		repo.Branch = syncReq.Branch
	}

	result, err := s.syncPipelineRepo(r.Context(), repo, syncReq.Commit)
	if err != nil {
		repo.LastSyncError = err.Error()
		repo.LastSyncedAt = model.NowMillis()
		_ = s.pipelineRepos.PutNoHistory(repo.ID, repo)
		httpx.WriteError(w, http.StatusBadGateway, "pipeline repository sync failed: "+err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusOK, result)
}

func resolveGitTokenRef(ref string) (string, error) {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return "", nil
	}
	var b strings.Builder
	for _, r := range strings.ToUpper(ref) {
		if (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	norm := strings.Trim(b.String(), "_")
	if norm == "" {
		return "", fmt.Errorf("invalid tokenRef %q", ref)
	}
	// Only allow env vars under the dedicated GONDOLIER_GIT_TOKEN_ prefix to prevent arbitrary env secret exfiltration.
	if !strings.HasPrefix(norm, "GONDOLIER_GIT_TOKEN_") {
		norm = "GONDOLIER_GIT_TOKEN_" + norm
	}
	return os.Getenv(norm), nil
}

func (s *Server) syncPipelineRepo(ctx context.Context, repo model.PipelineRepository, commitHint string) (map[string]any, error) {
	token, err := resolveGitTokenRef(repo.TokenRef)
	if err != nil {
		return nil, err
	}

	var (
		files  []fetchedPipelineFile
		commit string
	)
	switch strings.ToLower(repo.Provider) {
	case "github":
		files, commit, err = s.fetchGitHubPipelines(ctx, repo, token)
	case "gitlab":
		files, commit, err = s.fetchGitLabPipelines(ctx, repo, token)
	case "bitbucket":
		files, commit, err = s.fetchBitbucketPipelines(ctx, repo, token)
	default:
		return nil, fmt.Errorf("unsupported git provider: %s", repo.Provider)
	}
	if err != nil {
		return nil, err
	}
	if commitHint != "" {
		commit = commitHint
	}

	seenPaths := make(map[string]bool, len(files))
	upserted := make([]string, 0, len(files))
	var validationErrors []string

	for _, f := range files {
		var p model.Pipeline
		if err := json.Unmarshal(f.Content, &p); err != nil {
			validationErrors = append(validationErrors, fmt.Sprintf("%s: invalid JSON: %v", f.Path, err))
			continue
		}
		p.Name = strings.TrimSpace(p.Name)
		if p.Name == "" {
			validationErrors = append(validationErrors, fmt.Sprintf("%s: pipeline name is required", f.Path))
			continue
		}
		if p.Application == "" {
			p.Application = repo.Application
		} else {
			p.Application = strings.ToLower(strings.TrimSpace(p.Application))
		}
		if p.Stages == nil {
			p.Stages = []model.StageConfig{}
		}

		// Match existing pipeline by repo+path or application+name.
		for _, ex := range s.pipelines.List() {
			if (ex.SourceRepoID == repo.ID && ex.SourcePath == f.Path) ||
				(strings.ToLower(ex.Application) == p.Application && ex.Name == p.Name) {
				p.ID = ex.ID
				p.Version = ex.Version
				break
			}
		}
		if p.ID == "" {
			p.ID = httpx.NewID()
		}
		p.Version++
		p.Disabled = false
		p.ManagedBy = "git"
		p.SourceCommit = commit
		p.SourceRepoID = repo.ID
		p.SourcePath = f.Path
		p.UpdateTs = model.NowMillis()
		p.LastModifiedBy = "git-sync:" + repo.Provider

		if err := s.pipelines.Put(p.ID, p); err != nil {
			validationErrors = append(validationErrors, fmt.Sprintf("%s: save failed: %v", f.Path, err))
			continue
		}
		seenPaths[f.Path] = true
		upserted = append(upserted, p.Application+"/"+p.Name)
	}

	// Disable pipelines previously synced from this repository that were removed from git.
	disabled := make([]string, 0)
	for _, ex := range s.pipelines.List() {
		if ex.SourceRepoID == repo.ID && ex.ManagedBy == "git" && !seenPaths[ex.SourcePath] && !ex.Disabled {
			ex.Disabled = true
			ex.Version++
			ex.SourceCommit = commit
			ex.UpdateTs = model.NowMillis()
			ex.LastModifiedBy = "git-sync:" + repo.Provider
			_ = s.pipelines.Put(ex.ID, ex)
			disabled = append(disabled, ex.Application+"/"+ex.Name)
		}
	}

	repo.LastSyncedAt = model.NowMillis()
	repo.LastCommit = commit
	repo.LastSyncError = strings.Join(validationErrors, "; ")
	repo.SyncedCount = len(upserted)
	_ = s.pipelineRepos.PutNoHistory(repo.ID, repo)

	return map[string]any{
		"repoId":   repo.ID,
		"commit":   commit,
		"upserted": upserted,
		"disabled": disabled,
		"errors":   validationErrors,
	}, nil
}

func (s *Server) fetchGitHubPipelines(ctx context.Context, repo model.PipelineRepository, token string) ([]fetchedPipelineFile, string, error) {
	base := strings.TrimRight(repo.APIBaseURL, "/")
	if base == "" {
		base = strings.TrimRight(os.Getenv("GONDOLIER_GITHUB_API_URL"), "/")
	}
	if base == "" {
		base = "https://api.github.com"
	}
	dirPath := strings.Trim(repo.Path, "/")
	listURL := fmt.Sprintf("%s/repos/%s/contents/%s?ref=%s", base, repo.Slug, dirPath, url.QueryEscape(repo.Branch))

	headers := map[string]string{"Accept": "application/vnd.github+json"}
	if token != "" {
		headers["Authorization"] = "Bearer " + token
	}

	raw, status, err := s.doProviderGET(ctx, listURL, headers)
	if err != nil {
		return nil, "", err
	}
	if status == http.StatusNotFound {
		return nil, "", nil
	}
	if status >= 400 {
		return nil, "", fmt.Errorf("github contents API returned %d: %s", status, strings.TrimSpace(string(raw)))
	}

	var entries []struct {
		Name        string `json:"name"`
		Path        string `json:"path"`
		Type        string `json:"type"`
		SHA         string `json:"sha"`
		DownloadURL string `json:"download_url"`
		Content     string `json:"content"`
		Encoding    string `json:"encoding"`
	}
	if err := json.Unmarshal(raw, &entries); err != nil {
		return nil, "", fmt.Errorf("decode github contents: %w", err)
	}

	var out []fetchedPipelineFile
	lastSHA := ""
	for _, e := range entries {
		if e.Type != "file" || !strings.HasSuffix(strings.ToLower(e.Name), ".json") {
			continue
		}
		if lastSHA == "" && e.SHA != "" {
			lastSHA = e.SHA
		}
		var content []byte
		if e.Content != "" && strings.EqualFold(e.Encoding, "base64") {
			cleaned := strings.ReplaceAll(e.Content, "\n", "")
			content, err = base64.StdEncoding.DecodeString(cleaned)
			if err != nil {
				return nil, "", fmt.Errorf("decode base64 %s: %w", e.Path, err)
			}
		} else if e.DownloadURL != "" {
			content, status, err = s.doProviderGET(ctx, e.DownloadURL, headers)
			if err != nil || status >= 400 {
				return nil, "", fmt.Errorf("fetch github file %s failed (status=%d, err=%v)", e.Path, status, err)
			}
		} else {
			fileURL := fmt.Sprintf("%s/repos/%s/contents/%s?ref=%s", base, repo.Slug, e.Path, url.QueryEscape(repo.Branch))
			fraw, fstatus, ferr := s.doProviderGET(ctx, fileURL, headers)
			if ferr != nil || fstatus >= 400 {
				return nil, "", fmt.Errorf("fetch github file %s failed (status=%d, err=%v)", e.Path, fstatus, ferr)
			}
			var single struct {
				Content  string `json:"content"`
				Encoding string `json:"encoding"`
			}
			if err := json.Unmarshal(fraw, &single); err != nil {
				return nil, "", err
			}
			cleaned := strings.ReplaceAll(single.Content, "\n", "")
			content, err = base64.StdEncoding.DecodeString(cleaned)
			if err != nil {
				return nil, "", err
			}
		}
		out = append(out, fetchedPipelineFile{Path: e.Path, Content: content})
	}
	return out, lastSHA, nil
}

func (s *Server) fetchGitLabPipelines(ctx context.Context, repo model.PipelineRepository, token string) ([]fetchedPipelineFile, string, error) {
	base := strings.TrimRight(repo.APIBaseURL, "/")
	if base == "" {
		base = strings.TrimRight(os.Getenv("GONDOLIER_GITLAB_API_URL"), "/")
	}
	if base == "" {
		base = "https://gitlab.com/api/v4"
	}
	escapedSlug := url.PathEscape(repo.Slug)
	dirPath := strings.Trim(repo.Path, "/")
	treeURL := fmt.Sprintf("%s/projects/%s/repository/tree?path=%s&ref=%s&per_page=100",
		base, escapedSlug, url.QueryEscape(dirPath), url.QueryEscape(repo.Branch))

	headers := map[string]string{"Accept": "application/json"}
	if token != "" {
		headers["PRIVATE-TOKEN"] = token
	}

	raw, status, err := s.doProviderGET(ctx, treeURL, headers)
	if err != nil {
		return nil, "", err
	}
	if status == http.StatusNotFound {
		return nil, "", nil
	}
	if status >= 400 {
		return nil, "", fmt.Errorf("gitlab tree API returned %d: %s", status, strings.TrimSpace(string(raw)))
	}

	var entries []struct {
		ID   string `json:"id"`
		Name string `json:"name"`
		Type string `json:"type"`
		Path string `json:"path"`
	}
	if err := json.Unmarshal(raw, &entries); err != nil {
		return nil, "", fmt.Errorf("decode gitlab tree: %w", err)
	}

	var out []fetchedPipelineFile
	lastSHA := ""
	for _, e := range entries {
		if e.Type != "blob" || !strings.HasSuffix(strings.ToLower(e.Name), ".json") {
			continue
		}
		if lastSHA == "" && e.ID != "" {
			lastSHA = e.ID
		}
		fileURL := fmt.Sprintf("%s/projects/%s/repository/files/%s/raw?ref=%s",
			base, escapedSlug, url.PathEscape(e.Path), url.QueryEscape(repo.Branch))
		content, fstatus, ferr := s.doProviderGET(ctx, fileURL, headers)
		if ferr != nil || fstatus >= 400 {
			return nil, "", fmt.Errorf("fetch gitlab file %s failed (status=%d, err=%v)", e.Path, fstatus, ferr)
		}
		out = append(out, fetchedPipelineFile{Path: e.Path, Content: content})
	}
	return out, lastSHA, nil
}

func (s *Server) fetchBitbucketPipelines(ctx context.Context, repo model.PipelineRepository, token string) ([]fetchedPipelineFile, string, error) {
	base := strings.TrimRight(repo.APIBaseURL, "/")
	if base == "" {
		base = strings.TrimRight(os.Getenv("GONDOLIER_BITBUCKET_API_URL"), "/")
	}
	if base == "" {
		base = "https://api.bitbucket.org/2.0"
	}
	dirPath := strings.Trim(repo.Path, "/")
	listURL := fmt.Sprintf("%s/repositories/%s/src/%s/%s", base, repo.Slug, url.PathEscape(repo.Branch), dirPath)

	headers := map[string]string{"Accept": "application/json"}
	if token != "" {
		headers["Authorization"] = "Bearer " + token
	}

	raw, status, err := s.doProviderGET(ctx, listURL, headers)
	if err != nil {
		return nil, "", err
	}
	if status == http.StatusNotFound {
		return nil, "", nil
	}
	if status >= 400 {
		return nil, "", fmt.Errorf("bitbucket src API returned %d: %s", status, strings.TrimSpace(string(raw)))
	}

	var listing struct {
		Values []struct {
			Path   string `json:"path"`
			Type   string `json:"type"`
			Commit struct {
				Hash string `json:"hash"`
			} `json:"commit"`
		} `json:"values"`
	}
	if err := json.Unmarshal(raw, &listing); err != nil {
		return nil, "", fmt.Errorf("decode bitbucket src: %w", err)
	}

	var out []fetchedPipelineFile
	lastSHA := ""
	for _, e := range listing.Values {
		if e.Type != "commit_file" || !strings.HasSuffix(strings.ToLower(e.Path), ".json") {
			continue
		}
		if lastSHA == "" && e.Commit.Hash != "" {
			lastSHA = e.Commit.Hash
		}
		fileURL := fmt.Sprintf("%s/repositories/%s/src/%s/%s", base, repo.Slug, url.PathEscape(repo.Branch), e.Path)
		content, fstatus, ferr := s.doProviderGET(ctx, fileURL, headers)
		if ferr != nil || fstatus >= 400 {
			return nil, "", fmt.Errorf("fetch bitbucket file %s failed (status=%d, err=%v)", e.Path, fstatus, ferr)
		}
		out = append(out, fetchedPipelineFile{Path: e.Path, Content: content})
	}
	return out, lastSHA, nil
}

func (s *Server) doProviderGET(ctx context.Context, rawURL string, headers map[string]string) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, 0, err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	return data, resp.StatusCode, err
}
