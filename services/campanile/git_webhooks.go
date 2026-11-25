package campanile

import (
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
)

const (
	defaultMaxWebhookBodyBytes int64   = 2 << 20 // 2 MiB
	defaultRatePerMin          float64 = 120
	defaultRateBurst           int     = 30
)

var errWebhookBodyTooLarge = errors.New("webhook payload exceeds maximum allowed size")

type rateBucket struct {
	tokens float64
	last   time.Time
}

type webhookLimiter struct {
	mu           sync.Mutex
	maxBodyBytes int64
	ratePerSec   float64
	burst        float64
	buckets      map[string]*rateBucket
}

func newWebhookLimiter() *webhookLimiter {
	maxBytes := defaultMaxWebhookBodyBytes
	if v := os.Getenv("GONDOLIER_WEBHOOK_MAX_BYTES"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			maxBytes = n
		}
	}
	perMin := defaultRatePerMin
	if v := os.Getenv("GONDOLIER_WEBHOOK_RATE_LIMIT"); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil && f > 0 {
			perMin = f
		}
	}
	burst := defaultRateBurst
	if v := os.Getenv("GONDOLIER_WEBHOOK_RATE_BURST"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			burst = n
		}
	}
	return &webhookLimiter{
		maxBodyBytes: maxBytes,
		ratePerSec:   perMin / 60.0,
		burst:        float64(burst),
		buckets:      make(map[string]*rateBucket),
	}
}

func (l *webhookLimiter) allow(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	b, ok := l.buckets[key]
	if !ok {
		b = &rateBucket{tokens: l.burst, last: now}
		l.buckets[key] = b
	}
	elapsed := now.Sub(b.last).Seconds()
	b.tokens += elapsed * l.ratePerSec
	if b.tokens > l.burst {
		b.tokens = l.burst
	}
	b.last = now
	if b.tokens < 1.0 {
		return false
	}
	b.tokens -= 1.0
	return true
}

func (l *webhookLimiter) maxBytes() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.maxBodyBytes
}

// SetWebhookLimits overrides body size limit and per-source rate limits (useful for tests).
func (s *Server) SetWebhookLimits(maxBytes int64, perMin float64, burst int) {
	s.limiter.mu.Lock()
	defer s.limiter.mu.Unlock()
	if maxBytes > 0 {
		s.limiter.maxBodyBytes = maxBytes
	}
	if perMin > 0 {
		s.limiter.ratePerSec = perMin / 60.0
	}
	if burst > 0 {
		s.limiter.burst = float64(burst)
		s.limiter.buckets = make(map[string]*rateBucket)
	}
}

func (s *Server) registerGitWebhookRoutes() {
	s.mux.HandleFunc("POST /webhooks/git/{provider}", s.handleGitWebhook)
	s.mux.HandleFunc("POST /webhooks/webhook/{source}", s.handleSecuredWebhook)
}

func readLimitedBody(r *http.Request, maxBytes int64) ([]byte, error) {
	if r.Body == nil {
		return nil, nil
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, errWebhookBodyTooLarge
	}
	return data, nil
}

func providerSecret(provider string) string {
	return os.Getenv("GONDOLIER_GIT_" + strings.ToUpper(provider) + "_SECRET")
}

func genericWebhookSecret(source string) string {
	norm := sanitizeEnvKey(source)
	if norm != "" {
		if v := os.Getenv("GONDOLIER_WEBHOOK_SECRET_" + norm); v != "" {
			return v
		}
	}
	return os.Getenv("GONDOLIER_WEBHOOK_SECRET")
}

func sanitizeEnvKey(s string) string {
	var b strings.Builder
	for _, r := range strings.ToUpper(s) {
		if (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return strings.Trim(b.String(), "_")
}

func verifyHMACSHA256(body []byte, headerVal, secret string) bool {
	if secret == "" || headerVal == "" {
		return false
	}
	sigHex := strings.TrimPrefix(strings.TrimSpace(headerVal), "sha256=")
	if sigHex == strings.TrimSpace(headerVal) {
		return false
	}
	got, err := hex.DecodeString(sigHex)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return hmac.Equal(got, mac.Sum(nil))
}

func verifyHMACSHA1(body []byte, headerVal, secret string) bool {
	if secret == "" || headerVal == "" {
		return false
	}
	sigHex := strings.TrimPrefix(strings.TrimSpace(headerVal), "sha1=")
	if sigHex == strings.TrimSpace(headerVal) {
		return false
	}
	got, err := hex.DecodeString(sigHex)
	if err != nil {
		return false
	}
	mac := hmac.New(sha1.New, []byte(secret))
	mac.Write(body)
	return hmac.Equal(got, mac.Sum(nil))
}

func verifyGitSignature(provider string, r *http.Request, body []byte, secret string) bool {
	if secret == "" {
		return true
	}
	switch strings.ToLower(provider) {
	case "github":
		return verifyHMACSHA256(body, r.Header.Get("X-Hub-Signature-256"), secret)
	case "gitlab":
		tok := r.Header.Get("X-Gitlab-Token")
		if tok == "" {
			return false
		}
		return subtle.ConstantTimeCompare([]byte(tok), []byte(secret)) == 1
	case "bitbucket":
		sig := r.Header.Get("X-Hub-Signature")
		if strings.HasPrefix(sig, "sha1=") {
			return verifyHMACSHA1(body, sig, secret)
		}
		return verifyHMACSHA256(body, sig, secret)
	default:
		return false
	}
}

func verifyGenericWebhookSignature(r *http.Request, body []byte, secret string) bool {
	if secret == "" {
		return true
	}
	return verifyHMACSHA256(body, r.Header.Get("X-Gondolier-Signature"), secret)
}

type gitWebhookEvent struct {
	Provider     string
	EventType    string // push, tag, pr
	Project      string
	Slug         string
	FullSlug     string
	Branch       string
	TargetBranch string
	Tag          string
	Hash         string
	Author       string
	RepoURL      string
	Ignored      bool
	Artifacts    []model.Artifact
	RawPayload   map[string]any
}

func (s *Server) handleGitWebhook(w http.ResponseWriter, r *http.Request) {
	provider := strings.ToLower(strings.TrimSpace(r.PathValue("provider")))
	switch provider {
	case "github", "gitlab", "bitbucket":
	default:
		httpx.WriteError(w, http.StatusBadRequest, "unsupported git provider: "+provider)
		return
	}

	if !s.limiter.allow("git:" + provider) {
		httpx.WriteError(w, http.StatusTooManyRequests, "webhook rate limit exceeded")
		return
	}

	rawBody, err := readLimitedBody(r, s.limiter.maxBytes())
	if err != nil {
		if errors.Is(err, errWebhookBodyTooLarge) {
			httpx.WriteError(w, http.StatusRequestEntityTooLarge, err.Error())
			return
		}
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	if sec := providerSecret(provider); sec != "" {
		if !verifyGitSignature(provider, r, rawBody, sec) {
			httpx.WriteError(w, http.StatusUnauthorized, "invalid git webhook signature")
			return
		}
	}

	ge, err := parseGitWebhook(provider, r, rawBody)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid git webhook payload: "+err.Error())
		return
	}
	if ge.Ignored {
		httpx.WriteJSON(w, http.StatusOK, map[string]any{
			"provider": provider,
			"ignored":  true,
		})
		return
	}

	ev := model.Event{
		ID: httpx.NewID(),
		Details: model.EventDetails{
			Source:  provider,
			Type:    "git",
			Created: model.NowMillis(),
		},
		Content: map[string]any{
			"source":       provider,
			"provider":     provider,
			"type":         "git",
			"eventType":    ge.EventType,
			"project":      ge.Project,
			"slug":         ge.Slug,
			"fullSlug":     ge.FullSlug,
			"branch":       ge.Branch,
			"targetBranch": ge.TargetBranch,
			"tag":          ge.Tag,
			"hash":         ge.Hash,
			"author":       ge.Author,
			"repoUrl":      ge.RepoURL,
			"artifacts":    ge.Artifacts,
			"payload":      ge.RawPayload,
		},
	}
	_ = s.events.PutNoHistory(ev.ID, ev)

	triggered, authFailed := s.processEventWithAuth(r.Context(), ev, func(secret string) bool {
		return verifyGitSignature(provider, r, rawBody, secret)
	})
	if authFailed > 0 && len(triggered) == 0 {
		httpx.WriteError(w, http.StatusUnauthorized, "invalid trigger webhook signature")
		return
	}

	var syncedRepos []string
	if ge.EventType == "push" {
		syncedRepos = s.syncMatchingPipelineRepos(r.Context(), ge)
	}

	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"eventId":     ev.ID,
		"provider":    provider,
		"eventType":   ge.EventType,
		"project":     ge.Project,
		"slug":        ge.FullSlug,
		"branch":      ge.Branch,
		"hash":        ge.Hash,
		"author":      ge.Author,
		"triggered":   triggered,
		"syncedRepos": syncedRepos,
	})
}

func (s *Server) handleSecuredWebhook(w http.ResponseWriter, r *http.Request) {
	source := r.PathValue("source")
	if !s.limiter.allow("webhook:" + source) {
		httpx.WriteError(w, http.StatusTooManyRequests, "webhook rate limit exceeded")
		return
	}

	rawBody, err := readLimitedBody(r, s.limiter.maxBytes())
	if err != nil {
		if errors.Is(err, errWebhookBodyTooLarge) {
			httpx.WriteError(w, http.StatusRequestEntityTooLarge, err.Error())
			return
		}
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	if sec := genericWebhookSecret(source); sec != "" {
		if !verifyGenericWebhookSignature(r, rawBody, sec) {
			httpx.WriteError(w, http.StatusUnauthorized, "invalid webhook signature")
			return
		}
	}

	var payload map[string]any
	if len(strings.TrimSpace(string(rawBody))) > 0 {
		if err := json.Unmarshal(rawBody, &payload); err != nil {
			httpx.WriteError(w, http.StatusBadRequest, "invalid JSON payload: "+err.Error())
			return
		}
	}
	if payload == nil {
		payload = map[string]any{}
	}

	content := map[string]any{
		"source":  source,
		"type":    "webhook",
		"payload": payload,
	}
	if rawArts, ok := payload["artifacts"]; ok && rawArts != nil {
		content["artifacts"] = rawArts
	}

	ev := model.Event{
		ID: httpx.NewID(),
		Details: model.EventDetails{
			Source:  source,
			Type:    "webhook",
			Created: model.NowMillis(),
		},
		Content: content,
	}
	_ = s.events.PutNoHistory(ev.ID, ev)

	triggered, authFailed := s.processEventWithAuth(r.Context(), ev, func(secret string) bool {
		return verifyGenericWebhookSignature(r, rawBody, secret)
	})
	if authFailed > 0 && len(triggered) == 0 {
		httpx.WriteError(w, http.StatusUnauthorized, "invalid trigger webhook signature")
		return
	}

	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"eventId":   ev.ID,
		"source":    source,
		"type":      "webhook",
		"triggered": triggered,
	})
}

func parseGitWebhook(provider string, r *http.Request, body []byte) (gitWebhookEvent, error) {
	var raw map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		return gitWebhookEvent{}, err
	}

	var ge gitWebhookEvent
	ge.Provider = provider
	ge.RawPayload = raw

	switch provider {
	case "github":
		ghEvent := strings.ToLower(strings.TrimSpace(r.Header.Get("X-GitHub-Event")))
		if ghEvent == "ping" {
			ge.Ignored = true
			return ge, nil
		}
		if ghEvent == "" {
			if _, ok := raw["pull_request"]; ok {
				ghEvent = "pull_request"
			} else {
				ghEvent = "push"
			}
		}
		repo := mapAt(raw, "repository")
		ge.FullSlug = strAt(repo, "full_name")
		ge.Slug = strAt(repo, "name")
		if owner := mapAt(repo, "owner"); owner != nil {
			ge.Project = firstNonEmpty(strAt(owner, "login"), strAt(owner, "name"))
		}
		splitFullSlug(&ge)
		ge.RepoURL = firstNonEmpty(strAt(repo, "html_url"), strAt(repo, "clone_url"))

		switch ghEvent {
		case "push":
			ref := strAt(raw, "ref")
			if strings.HasPrefix(ref, "refs/tags/") {
				ge.EventType = "tag"
				ge.Tag = strings.TrimPrefix(ref, "refs/tags/")
				ge.Branch = ge.Tag
			} else {
				ge.EventType = "push"
				ge.Branch = strings.TrimPrefix(ref, "refs/heads/")
			}
			ge.Hash = firstNonEmpty(strAt(raw, "after"), strAt(mapAt(raw, "head_commit"), "id"))
			ge.Author = firstNonEmpty(
				strAt(mapAt(raw, "pusher"), "name"),
				strAt(mapAt(mapAt(raw, "head_commit"), "author"), "name"),
				strAt(mapAt(raw, "sender"), "login"),
			)
		case "pull_request":
			ge.EventType = "pr"
			pr := mapAt(raw, "pull_request")
			ge.Branch = strAt(mapAt(pr, "head"), "ref")
			ge.TargetBranch = strAt(mapAt(pr, "base"), "ref")
			ge.Hash = strAt(mapAt(pr, "head"), "sha")
			ge.Author = firstNonEmpty(strAt(mapAt(pr, "user"), "login"), strAt(mapAt(raw, "sender"), "login"))
		case "create":
			if strings.EqualFold(strAt(raw, "ref_type"), "tag") {
				ge.EventType = "tag"
				ge.Tag = strAt(raw, "ref")
				ge.Branch = ge.Tag
				ge.Author = strAt(mapAt(raw, "sender"), "login")
			} else {
				ge.Ignored = true
				return ge, nil
			}
		default:
			ge.Ignored = true
			return ge, nil
		}

	case "gitlab":
		glEvent := strings.ToLower(strings.TrimSpace(r.Header.Get("X-Gitlab-Event")))
		objKind := strings.ToLower(strAt(raw, "object_kind"))
		proj := mapAt(raw, "project")
		ge.FullSlug = strAt(proj, "path_with_namespace")
		ge.Project = strAt(proj, "namespace")
		ge.Slug = firstNonEmpty(strAt(proj, "path"), strAt(proj, "name"))
		splitFullSlug(&ge)
		ge.RepoURL = firstNonEmpty(strAt(proj, "web_url"), strAt(proj, "git_http_url"))

		switch {
		case objKind == "tag_push" || strings.Contains(glEvent, "tag"):
			ge.EventType = "tag"
			ge.Tag = strings.TrimPrefix(strAt(raw, "ref"), "refs/tags/")
			ge.Branch = ge.Tag
			ge.Hash = firstNonEmpty(strAt(raw, "checkout_sha"), strAt(raw, "after"))
			ge.Author = firstNonEmpty(strAt(raw, "user_username"), strAt(raw, "user_name"))
		case objKind == "merge_request" || strings.Contains(glEvent, "merge request"):
			ge.EventType = "pr"
			attrs := mapAt(raw, "object_attributes")
			ge.Branch = strAt(attrs, "source_branch")
			ge.TargetBranch = strAt(attrs, "target_branch")
			ge.Hash = strAt(mapAt(attrs, "last_commit"), "id")
			ge.Author = firstNonEmpty(strAt(mapAt(raw, "user"), "username"), strAt(mapAt(raw, "user"), "name"))
		case objKind == "push" || strings.Contains(glEvent, "push") || glEvent == "":
			ge.EventType = "push"
			ge.Branch = strings.TrimPrefix(strAt(raw, "ref"), "refs/heads/")
			ge.Hash = firstNonEmpty(strAt(raw, "checkout_sha"), strAt(raw, "after"))
			ge.Author = firstNonEmpty(strAt(raw, "user_username"), strAt(raw, "user_name"))
		default:
			ge.Ignored = true
			return ge, nil
		}

	case "bitbucket":
		bbEvent := strings.ToLower(strings.TrimSpace(r.Header.Get("X-Event-Key")))
		repo := mapAt(raw, "repository")
		ge.FullSlug = strAt(repo, "full_name")
		ge.Slug = strAt(repo, "name")
		if ws := mapAt(repo, "workspace"); ws != nil {
			ge.Project = strAt(ws, "slug")
		}
		splitFullSlug(&ge)
		ge.RepoURL = strAt(mapAt(mapAt(repo, "links"), "html"), "href")
		actor := mapAt(raw, "actor")
		ge.Author = firstNonEmpty(strAt(actor, "nickname"), strAt(actor, "display_name"))

		switch {
		case bbEvent == "repo:push" || bbEvent == "":
			ge.EventType = "push"
			if changes, ok := mapAt(raw, "push")["changes"].([]any); ok && len(changes) > 0 {
				if ch0, ok := changes[0].(map[string]any); ok {
					newObj := mapAt(ch0, "new")
					if strings.EqualFold(strAt(newObj, "type"), "tag") {
						ge.EventType = "tag"
						ge.Tag = strAt(newObj, "name")
						ge.Branch = ge.Tag
					} else {
						ge.Branch = strAt(newObj, "name")
					}
					ge.Hash = strAt(mapAt(newObj, "target"), "hash")
				}
			}
		case strings.HasPrefix(bbEvent, "pullrequest:"):
			ge.EventType = "pr"
			pr := mapAt(raw, "pullrequest")
			src := mapAt(pr, "source")
			dst := mapAt(pr, "destination")
			ge.Branch = strAt(mapAt(src, "branch"), "name")
			ge.TargetBranch = strAt(mapAt(dst, "branch"), "name")
			ge.Hash = strAt(mapAt(src, "commit"), "hash")
		default:
			ge.Ignored = true
			return ge, nil
		}
	}

	// Build git/repo artifact for this event.
	artRef := ge.RepoURL
	if artRef == "" {
		artRef = ge.FullSlug
	}
	if ge.Hash != "" {
		artRef = artRef + "@" + ge.Hash
	}
	ge.Artifacts = []model.Artifact{
		{
			Type:      "git/repo",
			Name:      ge.FullSlug,
			Version:   ge.Hash,
			Reference: artRef,
			Location:  ge.Branch,
			Metadata: map[string]any{
				"provider":  ge.Provider,
				"project":   ge.Project,
				"slug":      ge.Slug,
				"branch":    ge.Branch,
				"commit":    ge.Hash,
				"author":    ge.Author,
				"eventType": ge.EventType,
			},
		},
	}
	// Preserve any extra artifacts explicitly embedded in the webhook payload.
	if rawArts, ok := raw["artifacts"]; ok && rawArts != nil {
		b, _ := json.Marshal(rawArts)
		var extra []model.Artifact
		if json.Unmarshal(b, &extra) == nil && len(extra) > 0 {
			ge.Artifacts = append(ge.Artifacts, extra...)
		}
	}

	return ge, nil
}

func splitFullSlug(ge *gitWebhookEvent) {
	if ge.FullSlug != "" {
		parts := strings.SplitN(ge.FullSlug, "/", 2)
		if len(parts) == 2 {
			if ge.Project == "" {
				ge.Project = parts[0]
			}
			if ge.Slug == "" {
				ge.Slug = parts[1]
			}
		}
	} else if ge.Project != "" && ge.Slug != "" {
		ge.FullSlug = ge.Project + "/" + ge.Slug
	} else if ge.Slug != "" {
		ge.FullSlug = ge.Slug
	}
}

func matchesGitTrigger(t model.Trigger, ev model.Event) bool {
	if ev.Details.Type != "git" {
		return false
	}
	provider := firstNonEmpty(strAt(ev.Content, "provider"), ev.Details.Source)
	project := strAt(ev.Content, "project")
	slug := strAt(ev.Content, "slug")
	fullSlug := strAt(ev.Content, "fullSlug")
	branch := strAt(ev.Content, "branch")
	eventType := strAt(ev.Content, "eventType")

	if t.Source != "" && !strings.EqualFold(t.Source, provider) {
		return false
	}
	if t.Project != "" && !strings.EqualFold(t.Project, project) {
		return false
	}
	if t.Slug != "" && !strings.EqualFold(t.Slug, slug) && !strings.EqualFold(t.Slug, fullSlug) {
		return false
	}
	if t.Branch != "" && t.Branch != branch {
		pat := t.Branch
		if !strings.HasPrefix(pat, "^") {
			pat = "^" + pat
		}
		if !strings.HasSuffix(pat, "$") {
			pat = pat + "$"
		}
		re, err := regexp.Compile(pat)
		if err != nil || !re.MatchString(branch) {
			return false
		}
	}
	if len(t.Events) > 0 {
		matched := false
		for _, want := range t.Events {
			if strings.EqualFold(want, eventType) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

func (s *Server) syncMatchingPipelineRepos(ctx context.Context, ge gitWebhookEvent) []string {
	if s.archivio.BaseURL == "" {
		return nil
	}
	var repos []model.PipelineRepository
	if err := s.archivio.DoJSON(ctx, http.MethodGet, "/pipelineRepos", nil, &repos); err != nil {
		return nil
	}
	var synced []string
	for _, repo := range repos {
		if !repo.Enabled {
			continue
		}
		if !strings.EqualFold(repo.Provider, ge.Provider) {
			continue
		}
		if !strings.EqualFold(repo.Slug, ge.FullSlug) && !strings.EqualFold(repo.Slug, ge.Slug) {
			continue
		}
		if repo.Branch != "" && repo.Branch != ge.Branch {
			continue
		}
		var resp map[string]any
		if err := s.archivio.DoJSON(ctx, http.MethodPost, fmt.Sprintf("/pipelineRepos/%s/sync", repo.ID), map[string]any{
			"commit": ge.Hash,
			"branch": ge.Branch,
		}, &resp); err == nil {
			synced = append(synced, repo.ID)
		}
	}
	return synced
}

func mapAt(m map[string]any, key string) map[string]any {
	if m == nil {
		return nil
	}
	v, _ := m[key].(map[string]any)
	return v
}

func strAt(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	v, _ := m[key].(string)
	return v
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
