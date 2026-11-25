package campanile

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"gondolier/fondamenta/model"
)

func signSHA256(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

type fakeOrchestrator struct {
	mu       sync.Mutex
	requests []struct {
		Pipeline model.Pipeline `json:"pipeline"`
		Trigger  model.Trigger  `json:"trigger"`
	}
}

func (f *fakeOrchestrator) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /orchestrate", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Pipeline model.Pipeline `json:"pipeline"`
			Trigger  model.Trigger  `json:"trigger"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		f.mu.Lock()
		f.requests = append(f.requests, req)
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ref":"/pipelines/exec-1","id":"exec-1"}`))
	})
	return mux
}

func (f *fakeOrchestrator) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.requests)
}

func newTestCampanile(t *testing.T, pipelines []model.Pipeline) (*Server, *fakeOrchestrator) {
	t.Helper()
	arch := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/pipelines":
			_ = json.NewEncoder(w).Encode(pipelines)
		case "/pipelineRepos":
			_, _ = w.Write([]byte(`[]`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(arch.Close)

	orch := &fakeOrchestrator{}
	dogeSrv := httptest.NewServer(orch.handler())
	t.Cleanup(dogeSrv.Close)

	srv, err := New("", arch.URL, dogeSrv.URL)
	if err != nil {
		t.Fatal(err)
	}
	return srv, orch
}

func TestGitHubWebhookSignatureAndMatching(t *testing.T) {
	t.Setenv("GONDOLIER_GIT_GITHUB_SECRET", "top-secret-gh")

	pipelines := []model.Pipeline{
		{
			ID:          "p-gh",
			Name:        "Deploy Main",
			Application: "shop",
			Triggers: []model.Trigger{
				{
					Type:    "git",
					Source:  "github",
					Project: "acme",
					Slug:    "shop",
					Branch:  "release/.*",
					Events:  []string{"push"},
					Enabled: true,
				},
			},
		},
	}
	srv, orch := newTestCampanile(t, pipelines)

	payload := map[string]any{
		"ref":   "refs/heads/release/2.1",
		"after": "abc123def456",
		"repository": map[string]any{
			"full_name": "acme/shop",
			"name":      "shop",
			"html_url":  "https://github.com/acme/shop",
			"owner":     map[string]any{"login": "acme"},
		},
		"pusher": map[string]any{"name": "alice"},
	}
	body, _ := json.Marshal(payload)

	// 1. Missing signature -> 401 and no execution
	req := httptest.NewRequest(http.MethodPost, "/webhooks/git/github", bytes.NewReader(body))
	req.Header.Set("X-GitHub-Event", "push")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for missing signature, got %d", rec.Code)
	}
	if orch.count() != 0 {
		t.Fatalf("expected 0 executions on invalid sig, got %d", orch.count())
	}

	// 2. Wrong signature -> 401
	req2 := httptest.NewRequest(http.MethodPost, "/webhooks/git/github", bytes.NewReader(body))
	req2.Header.Set("X-GitHub-Event", "push")
	req2.Header.Set("X-Hub-Signature-256", signSHA256("wrong-secret", body))
	rec2 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for wrong signature, got %d", rec2.Code)
	}

	// 3. Valid signature -> 200 and execution started with trigger metadata + git/repo artifact
	req3 := httptest.NewRequest(http.MethodPost, "/webhooks/git/github", bytes.NewReader(body))
	req3.Header.Set("X-GitHub-Event", "push")
	req3.Header.Set("X-Hub-Signature-256", signSHA256("top-secret-gh", body))
	rec3 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusOK {
		t.Fatalf("expected 200 for valid signature, got %d: %s", rec3.Code, rec3.Body.String())
	}
	if orch.count() != 1 {
		t.Fatalf("expected 1 execution, got %d", orch.count())
	}
	gotTrig := orch.requests[0].Trigger
	if gotTrig.Hash != "abc123def456" || gotTrig.Branch != "release/2.1" || gotTrig.Author != "alice" {
		t.Fatalf("unexpected trigger fields: %+v", gotTrig)
	}
	if len(gotTrig.Artifacts) != 1 || gotTrig.Artifacts[0].Type != "git/repo" || gotTrig.Artifacts[0].Version != "abc123def456" {
		t.Fatalf("expected git/repo artifact, got %+v", gotTrig.Artifacts)
	}
}

func TestGitLabAndBitbucketVerificationAndEvents(t *testing.T) {
	t.Setenv("GONDOLIER_GIT_GITLAB_SECRET", "gl-token-123")
	t.Setenv("GONDOLIER_GIT_BITBUCKET_SECRET", "bb-hmac-456")

	pipelines := []model.Pipeline{
		{
			ID:          "p-gl-mr",
			Name:        "MR Check",
			Application: "api",
			Triggers: []model.Trigger{
				{Type: "git", Source: "gitlab", Slug: "team/api", Events: []string{"pr"}, Enabled: true},
			},
		},
		{
			ID:          "p-bb-tag",
			Name:        "Tag Release",
			Application: "api",
			Triggers: []model.Trigger{
				{Type: "git", Source: "bitbucket", Slug: "ws/api", Branch: "v.*", Events: []string{"tag"}, Enabled: true},
			},
		},
	}
	srv, orch := newTestCampanile(t, pipelines)

	// GitLab Merge Request with wrong token -> 401
	glBody := []byte(`{"object_kind":"merge_request","project":{"path_with_namespace":"team/api","namespace":"team","path":"api"},"object_attributes":{"source_branch":"feat/x","target_branch":"main","last_commit":{"id":"glsha1"}},"user":{"username":"bob"}}`)
	req := httptest.NewRequest(http.MethodPost, "/webhooks/git/gitlab", bytes.NewReader(glBody))
	req.Header.Set("X-Gitlab-Event", "Merge Request Hook")
	req.Header.Set("X-Gitlab-Token", "bad")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for bad gitlab token, got %d", rec.Code)
	}

	// GitLab valid token -> triggers MR pipeline
	req2 := httptest.NewRequest(http.MethodPost, "/webhooks/git/gitlab", bytes.NewReader(glBody))
	req2.Header.Set("X-Gitlab-Event", "Merge Request Hook")
	req2.Header.Set("X-Gitlab-Token", "gl-token-123")
	rec2 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK || orch.count() != 1 {
		t.Fatalf("expected gitlab MR to trigger 1 pipeline, code=%d count=%d", rec2.Code, orch.count())
	}

	// Bitbucket tag push with valid HMAC -> triggers Tag Release pipeline
	bbBody := []byte(`{"repository":{"full_name":"ws/api","name":"api","workspace":{"slug":"ws"}},"actor":{"nickname":"carol"},"push":{"changes":[{"new":{"type":"tag","name":"v1.4.0","target":{"hash":"bbsha9"}}}]}}`)
	req3 := httptest.NewRequest(http.MethodPost, "/webhooks/git/bitbucket", bytes.NewReader(bbBody))
	req3.Header.Set("X-Event-Key", "repo:push")
	req3.Header.Set("X-Hub-Signature", signSHA256("bb-hmac-456", bbBody))
	rec3 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusOK || orch.count() != 2 {
		t.Fatalf("expected bitbucket tag to trigger pipeline, code=%d count=%d body=%s", rec3.Code, orch.count(), rec3.Body.String())
	}
	if orch.requests[1].Trigger.Hash != "bbsha9" || orch.requests[1].Trigger.EventType != "tag" {
		t.Fatalf("unexpected bitbucket trigger: %+v", orch.requests[1].Trigger)
	}
}

func TestPerTriggerSecretRefAndGenericWebhookHMACAndLimits(t *testing.T) {
	t.Setenv("MY_TRIGGER_SECRET", "per-trig-sec")
	t.Setenv("GONDOLIER_WEBHOOK_SECRET_CI_BUILD", "ci-hmac-secret")

	pipelines := []model.Pipeline{
		{
			ID:          "p-sec",
			Name:        "PerTriggerSecret",
			Application: "app",
			Triggers: []model.Trigger{
				{Type: "git", Source: "github", Slug: "org/app", SecretRef: "MY_TRIGGER_SECRET", Enabled: true},
			},
		},
		{
			ID:          "p-wh",
			Name:        "GenericWH",
			Application: "app",
			Triggers: []model.Trigger{
				{Type: "webhook", Source: "ci-build", Enabled: true},
			},
		},
	}
	srv, orch := newTestCampanile(t, pipelines)

	// Per-trigger secretRef: invalid sig -> 401, no execution
	ghBody := []byte(`{"ref":"refs/heads/main","after":"111","repository":{"full_name":"org/app"}}`)
	req := httptest.NewRequest(http.MethodPost, "/webhooks/git/github", bytes.NewReader(ghBody))
	req.Header.Set("X-GitHub-Event", "push")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized || orch.count() != 0 {
		t.Fatalf("expected 401 when trigger secretRef fails, got code=%d count=%d", rec.Code, orch.count())
	}

	// Per-trigger secretRef: valid sig -> 200
	req2 := httptest.NewRequest(http.MethodPost, "/webhooks/git/github", bytes.NewReader(ghBody))
	req2.Header.Set("X-GitHub-Event", "push")
	req2.Header.Set("X-Hub-Signature-256", signSHA256("per-trig-sec", ghBody))
	rec2 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK || orch.count() != 1 {
		t.Fatalf("expected 200 with valid per-trigger secretRef, got code=%d count=%d", rec2.Code, orch.count())
	}

	// Generic webhook HMAC: invalid -> 401, valid -> 200 with artifacts
	whBody := []byte(`{"artifacts":[{"type":"docker/image","name":"app","reference":"app:v2"}]}`)
	req3 := httptest.NewRequest(http.MethodPost, "/webhooks/webhook/ci-build", bytes.NewReader(whBody))
	rec3 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unsigned generic webhook, got %d", rec3.Code)
	}

	req4 := httptest.NewRequest(http.MethodPost, "/webhooks/webhook/ci-build", bytes.NewReader(whBody))
	req4.Header.Set("X-Gondolier-Signature", signSHA256("ci-hmac-secret", whBody))
	rec4 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec4, req4)
	if rec4.Code != http.StatusOK || orch.count() != 2 {
		t.Fatalf("expected 200 for signed generic webhook, code=%d count=%d", rec4.Code, orch.count())
	}
	if len(orch.requests[1].Trigger.Artifacts) != 1 || orch.requests[1].Trigger.Artifacts[0].Reference != "app:v2" {
		t.Fatalf("expected webhook artifacts propagated, got %+v", orch.requests[1].Trigger.Artifacts)
	}

	// Body limit -> 413 and rate limit -> 429
	srv.SetWebhookLimits(32, 60, 1)
	bigReq := httptest.NewRequest(http.MethodPost, "/webhooks/webhook/other", bytes.NewReader(bytes.Repeat([]byte("a"), 64)))
	bigRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(bigRec, bigReq)
	if bigRec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversized body, got %d", bigRec.Code)
	}

	// Second request to same source exceeds burst=1 -> 429
	rlReq := httptest.NewRequest(http.MethodPost, "/webhooks/webhook/other", bytes.NewReader([]byte(`{}`)))
	rlRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rlRec, rlReq)
	if rlRec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 for rate limited source, got %d", rlRec.Code)
	}
}
