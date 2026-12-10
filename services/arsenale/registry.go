package arsenale

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"gondolier/fondamenta/metrics"
	"gondolier/fondamenta/model"
	"gondolier/fondamenta/netguard"
)

// StartPoller continuously polls all enabled Docker Registry v2 accounts for new tags/digests.
func (s *Server) StartPoller(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	// Run initial baseline scan on startup so pre-existing tags are indexed without storming Campanile.
	_, _ = s.PollRegistries(ctx, false)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_, _ = s.PollRegistries(ctx, true)
		}
	}
}

// PollRegistries queries all enabled Docker Registry v2 accounts.
// When emitEvents is true (and the account has completed its initial baseline scan), newly discovered
// or updated tags emit "docker" events to Campanile so matching pipelines start automatically.
func (s *Server) PollRegistries(ctx context.Context, emitEvents bool) ([]model.Artifact, error) {
	var discovered []model.Artifact
	var firstErr error

	for _, acc := range s.registries.List() {
		if !acc.Enabled || strings.TrimSpace(acc.Address) == "" {
			continue
		}
		s.mu.Lock()
		alreadySeeded := s.seededAccounts[acc.Name]
		s.mu.Unlock()

		shouldEmit := emitEvents && alreadySeeded
		arts, err := s.pollSingleRegistry(ctx, acc, shouldEmit)
		if err != nil {
			metrics.Default().IncCounter("gondolier_arsenale_registry_polls_total", "Total Docker Registry v2 poll attempts.", map[string]string{"registry": acc.Name, "status": "error"}, 1)
			slog.Debug("arsenale docker registry poll warning", "registry", acc.Name, "err", err)
			if firstErr == nil {
				firstErr = err
			}
			continue
		}

		metrics.Default().IncCounter("gondolier_arsenale_registry_polls_total", "Total Docker Registry v2 poll attempts.", map[string]string{"registry": acc.Name, "status": "ok"}, 1)
		s.mu.Lock()
		s.seededAccounts[acc.Name] = true
		s.mu.Unlock()

		discovered = append(discovered, arts...)
	}
	return discovered, firstErr
}

func (s *Server) pollSingleRegistry(ctx context.Context, acc model.DockerRegistryAccount, emitEvents bool) ([]model.Artifact, error) {
	baseURL := strings.TrimRight(acc.Address, "/")
	if !strings.HasPrefix(baseURL, "http://") && !strings.HasPrefix(baseURL, "https://") {
		baseURL = "http://" + baseURL
	}

	pullHost := strings.TrimSpace(acc.ClientAddress)
	if pullHost == "" {
		pullHost = strings.TrimPrefix(strings.TrimPrefix(baseURL, "https://"), "http://")
	}

	var extraAllowed []string
	if s.initRegURL != "" && strings.EqualFold(baseURL, s.initRegURL) {
		extraAllowed = append(extraAllowed, s.initRegURL)
	}
	ngCfg := netguard.ConfigFromEnv(extraAllowed...)
	ngCfg.Timeout = 8 * time.Second
	ngCfg.InsecureSkipVerify = acc.Insecure
	httpCli := netguard.NewClient(ngCfg)
	defer httpCli.CloseIdleConnections()

	repos := acc.Repositories
	if len(repos) == 0 {
		var cat struct {
			Repositories []string `json:"repositories"`
		}
		if err := registryGetJSON(ctx, httpCli, acc, baseURL+"/v2/_catalog?n=500", &cat); err != nil {
			return nil, err
		}
		repos = cat.Repositories
	}

	var newlyFound []model.Artifact
	now := model.NowMillis()

	for _, repo := range repos {
		var tl struct {
			Name string   `json:"name"`
			Tags []string `json:"tags"`
		}
		if err := registryGetJSON(ctx, httpCli, acc, fmt.Sprintf("%s/v2/%s/tags/list", baseURL, repo), &tl); err != nil {
			continue
		}
		for _, tag := range tl.Tags {
			digest := registryHeadDigest(ctx, httpCli, acc, baseURL, repo, tag)
			tagKey := fmt.Sprintf("%s/%s:%s", acc.Name, repo, tag)

			prev, exists := s.tags.Get(tagKey)
			isChanged := !exists || (digest != "" && prev.Digest != "" && prev.Digest != digest)
			if !isChanged {
				continue
			}

			fullRepo := fmt.Sprintf("%s/%s", pullHost, repo)
			ref := fmt.Sprintf("%s:%s", fullRepo, tag)
			rec := model.DockerTagRecord{
				Account:    acc.Name,
				Repository: repo,
				Tag:        tag,
				Digest:     digest,
				Reference:  ref,
				FirstSeen:  now,
			}
			_ = s.tags.PutNoHistory(tagKey, rec)

			art := model.Artifact{
				Type:            "docker/image",
				Name:            fullRepo,
				Version:         tag,
				Reference:       ref,
				ArtifactAccount: acc.Name,
				Metadata: map[string]any{
					"registry":   pullHost,
					"repository": repo,
					"digest":     digest,
				},
			}
			_ = s.artifacts.PutNoHistory(art.Reference, art)
			metrics.Default().IncCounter("gondolier_arsenale_discovered_tags_total", "Total Docker tags discovered by Arsenale.", map[string]string{"registry": acc.Name}, 1)

			if emitEvents {
				newlyFound = append(newlyFound, art)
				slog.Info("arsenale discovered new docker image tag", "account", acc.Name, "reference", ref, "digest", digest)
				s.emitDockerEvent(acc.Name, pullHost, repo, tag, digest, art)
			}
		}
	}

	return newlyFound, nil
}

func (s *Server) emitDockerEvent(account, registryHost, repo, tag, digest string, art model.Artifact) {
	if s.campanile.BaseURL == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = s.campanile.DoJSON(ctx, http.MethodPost, "/", model.Event{
		Details: model.EventDetails{
			Source:  "arsenale",
			Type:    "docker",
			Created: model.NowMillis(),
		},
		Content: map[string]any{
			"account":    account,
			"registry":   registryHost,
			"repository": repo,
			"tag":        tag,
			"digest":     digest,
			"reference":  art.Reference,
			"artifacts":  []model.Artifact{art},
		},
	}, nil)
}

func registryGetJSON(ctx context.Context, cli *http.Client, acc model.DockerRegistryAccount, urlStr string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	if acc.Username != "" {
		req.SetBasicAuth(acc.Username, acc.Password)
	}
	resp, err := cli.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode >= 400 {
		return fmt.Errorf("registry GET %s -> %d: %s", urlStr, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return json.Unmarshal(raw, out)
}

func registryHeadDigest(ctx context.Context, cli *http.Client, acc model.DockerRegistryAccount, baseURL, repo, tag string) string {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, fmt.Sprintf("%s/v2/%s/manifests/%s", baseURL, repo, tag), nil)
	if err != nil {
		return ""
	}
	req.Header.Set("Accept", strings.Join([]string{
		"application/vnd.oci.image.index.v1+json",
		"application/vnd.oci.image.manifest.v1+json",
		"application/vnd.docker.distribution.manifest.list.v2+json",
		"application/vnd.docker.distribution.manifest.v2+json",
	}, ", "))
	if acc.Username != "" {
		req.SetBasicAuth(acc.Username, acc.Password)
	}
	resp, err := cli.Do(req)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	return resp.Header.Get("Docker-Content-Digest")
}
