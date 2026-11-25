package gondolier_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gondolier/fondamenta/client"
	"gondolier/fondamenta/config"
	"gondolier/fondamenta/model"
	"gondolier/services/ancora"
	"gondolier/services/archivio"
	"gondolier/services/arsenale"
	"gondolier/services/campanile"
	"gondolier/services/consiglio"
	"gondolier/services/dogana"
	"gondolier/services/doge"
	"gondolier/services/murano"
	"gondolier/services/piazza"
	"gondolier/services/vaporetto"
	"gondolier/services/vedetta"
)

type testCluster struct {
	doganaURL string
	piazzaURL string
	servers   []*httptest.Server
}

func startTestCluster(t *testing.T, consiglioEnabled bool) *testCluster {
	t.Helper()
	var srvs []*httptest.Server
	add := func(h http.Handler) string {
		s := httptest.NewServer(h)
		srvs = append(srvs, s)
		return s.URL
	}

	f50, err := archivio.New("")
	if err != nil {
		t.Fatal(err)
	}
	f50URL := add(f50.Handler())

	cd, err := vaporetto.New("")
	if err != nil {
		t.Fatal(err)
	}
	cdURL := add(cd.Handler())

	fi, err := consiglio.New("", f50URL, cdURL)
	if err != nil {
		t.Fatal(err)
	}
	fiURL := add(fi.Handler())

	ro, err := murano.New("")
	if err != nil {
		t.Fatal(err)
	}
	roURL := add(ro.Handler())

	ka, err := vedetta.New("", f50URL)
	if err != nil {
		t.Fatal(err)
	}
	kaURL := add(ka.Handler())

	// Wire circular Campanile <-> Doge URLs via mux placeholders? We can create Doge after Campanile if we use an atomic/pre-bound server,
	// or start Campanile & Doge with known listeners. Easiest: create Campanile with a mutable forwarder? No, httptest.NewUnstartedServer lets us get URL after Start or use net.Listen!
	// Let's pre-allocate Campanile & Doge with real listeners via httptest.NewUnstartedServer.
	campanileHolder := httptest.NewUnstartedServer(nil)
	dogeHolder := httptest.NewUnstartedServer(nil)
	campanileURL := "http://" + campanileHolder.Listener.Addr().String()
	dogeURL := "http://" + dogeHolder.Listener.Addr().String()

	ig, err := arsenale.New("", campanileURL)
	if err != nil {
		t.Fatal(err)
	}
	igURL := add(ig.Handler())

	ec, err := campanile.New("", f50URL, dogeURL)
	if err != nil {
		t.Fatal(err)
	}
	campanileHolder.Config.Handler = ec.Handler()
	campanileHolder.Start()
	srvs = append(srvs, campanileHolder)

	or, err := doge.New(doge.Config{
		ArchivioURL:  f50URL,
		VaporettoURL: cdURL,
		CampanileURL: campanileURL,
		ArsenaleURL:  igURL,
		MuranoURL:    roURL,
		VedettaURL:   kaURL,
	})
	if err != nil {
		t.Fatal(err)
	}
	dogeHolder.Config.Handler = or.Handler()
	dogeHolder.Start()
	srvs = append(srvs, dogeHolder)

	ke, err := ancora.New("", f50URL, cdURL, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	keURL := add(ke.Handler())

	cfg := config.Config{
		ConsiglioEnabled: consiglioEnabled,
		TrustUserHeader:  true,
		ArchivioURL:      f50URL,
		VaporettoURL:     cdURL,
		DogeURL:          dogeURL,
		CampanileURL:     campanileURL,
		ArsenaleURL:      igURL,
		MuranoURL:        roURL,
		ConsiglioURL:     fiURL,
		VedettaURL:       kaURL,
		AncoraURL:        keURL,
	}
	ga := dogana.New(cfg)
	doganaURL := add(ga.Handler())

	dk, err := piazza.New(doganaURL)
	if err != nil {
		t.Fatal(err)
	}
	piazzaURL := add(dk.Handler())

	tc := &testCluster{doganaURL: doganaURL, piazzaURL: piazzaURL, servers: srvs}
	t.Cleanup(func() {
		for _, s := range tc.servers {
			s.Close()
		}
	})
	return tc
}

func TestEndToEndPlatformWorkflow(t *testing.T) {
	tc := startTestCluster(t, false)
	ctx := context.Background()
	c := client.New(tc.doganaURL)
	c.User = "admin"

	// 1. Verify all 10 backend services report UP through Dogana
	var svcs []map[string]any
	if err := c.DoJSON(ctx, http.MethodGet, "/system/services", nil, &svcs); err != nil {
		t.Fatalf("system/services failed: %v", err)
	}
	if len(svcs) != 10 {
		t.Fatalf("expected 10 services, got %d", len(svcs))
	}
	for _, sv := range svcs {
		if sv["status"] != "UP" {
			t.Fatalf("service %v not UP: %v", sv["service"], sv["status"])
		}
	}

	// 2. Verify Piazza Web UI serves HTML and proxies /api/version
	resp, err := http.Get(tc.piazzaURL + "/")
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("piazza UI failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(body), "GONDOLIER") {
		t.Fatalf("expected Piazza UI HTML to contain GONDOLIER")
	}

	// 3. Create Application in Archivio via Dogana
	var app model.Application
	if err := c.DoJSON(ctx, http.MethodPost, "/applications", model.Application{
		Name:  "checkout",
		Email: "checkout@gondolier.local",
	}, &app); err != nil {
		t.Fatalf("create app: %v", err)
	}

	// 4. Create Full Multi-Stage DAG Pipeline:
	//    1: Bake Image (Murano)
	//    2: Deploy Staging Red/Black using pipeline expressions from Bake Image (Vaporetto)
	//    3: Manual Judgment (Doge)
	//    4: Vedetta Canary Analysis (Vedetta)
	//    5: Deploy K8s Manifest (Vaporetto)
	pipe := model.Pipeline{
		Name:        "Full CD Delivery",
		Application: "checkout",
		Triggers: []model.Trigger{
			{Type: "webhook", Source: "github", Enabled: true, PayloadConstraints: map[string]string{"branch": "main"}},
		},
		Notifications: []model.Notification{
			{Type: "slack", Address: "#checkout-releases", Level: "pipeline", When: []string{"pipeline.complete"}},
		},
		Stages: []model.StageConfig{
			{
				RefID: "1", Type: "bake", Name: "Bake Image",
				Config: map[string]any{"package": "checkout", "baseOs": "ubuntu-24.04", "region": "us-east-1"},
			},
			{
				RefID: "2", RequisiteStageRefIds: []string{"1"}, Type: "deploy", Name: "Deploy Staging",
				Config: map[string]any{
					"stack": "staging", "account": "local-dev", "region": "us-east-1",
					"strategy": "redblack", "desired": 2,
					"image": "${ #stage('Bake Image')['outputs']['imageName'] }",
				},
			},
			{
				RefID: "3", RequisiteStageRefIds: []string{"2"}, Type: "manualJudgment", Name: "Approve Canary",
				Config: map[string]any{"instructions": "Approve?"},
			},
			{
				RefID: "4", RequisiteStageRefIds: []string{"3"}, Type: "vedettaCanary", Name: "Canary Check",
				Config: map[string]any{"passThreshold": 75, "marginalThreshold": 50},
			},
			{
				RefID: "5", RequisiteStageRefIds: []string{"4"}, Type: "deployManifest", Name: "Deploy K8s",
				Config: map[string]any{"account": "k8s-local", "namespace": "production", "name": "checkout-k8s", "replicas": 3},
			},
		},
	}
	if err := c.DoJSON(ctx, http.MethodPost, "/pipelines", pipe, &pipe); err != nil {
		t.Fatalf("save pipeline: %v", err)
	}

	// 5. Trigger Pipeline via Dogana
	var trigResp map[string]any
	if err := c.DoJSON(ctx, http.MethodPost, "/pipelines/checkout/Full%20CD%20Delivery", model.Trigger{Type: "manual"}, &trigResp); err != nil {
		t.Fatalf("trigger pipeline: %v", err)
	}
	execID := trigResp["id"].(string)

	// Wait until stage 3 (manualJudgment) is RUNNING
	var stageID string
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var ex model.Execution
		if err := c.DoJSON(ctx, http.MethodGet, "/pipelines/"+execID, nil, &ex); err == nil {
			for _, st := range ex.Stages {
				if st.RefID == "3" && st.Status == model.StatusRunning {
					stageID = st.ID
					break
				}
			}
		}
		if stageID != "" {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if stageID == "" {
		t.Fatalf("manualJudgment stage did not enter RUNNING state")
	}

	// Approve Manual Judgment
	if err := c.DoJSON(ctx, http.MethodPatch, "/pipelines/"+execID+"/stages/"+stageID, map[string]any{
		"judgmentStatus": "continue",
		"judgmentInput":  "LGTM",
	}, nil); err != nil {
		t.Fatalf("approve manual judgment: %v", err)
	}

	// Wait for execution completion
	var finalExec model.Execution
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if err := c.DoJSON(ctx, http.MethodGet, "/pipelines/"+execID, nil, &finalExec); err == nil && finalExec.Status.IsComplete() {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if finalExec.Status != model.StatusSucceeded {
		t.Fatalf("expected pipeline SUCCEEDED, got %s (stages=%+v)", finalExec.Status, finalExec.Stages)
	}

	// Verify ServerGroups were created in Vaporetto with expression-interpolated baked image
	var sgs []model.ServerGroup
	if err := c.DoJSON(ctx, http.MethodGet, "/applications/checkout/serverGroups", nil, &sgs); err != nil {
		t.Fatalf("list serverGroups: %v", err)
	}
	if len(sgs) < 2 {
		t.Fatalf("expected >= 2 serverGroups (local staging + k8s prod), got %d", len(sgs))
	}
	foundBaked := false
	for _, sg := range sgs {
		if strings.HasPrefix(sg.Image, "checkout-ubuntu-24-04-") {
			foundBaked = true
		}
	}
	if !foundBaked {
		t.Fatalf("expected expression-evaluated baked image name in server groups, got %+v", sgs)
	}

	// 6. Test Red/Black second deployment + Rollback in Vaporetto
	deployV2 := []map[string]map[string]any{
		{"createServerGroup": {
			"application": "checkout", "stack": "staging", "account": "local-dev",
			"region": "us-east-1", "strategy": "redblack", "desired": 2, "image": "checkout:v2",
		}},
	}
	if err := c.DoJSON(ctx, http.MethodPost, "/ops", deployV2, nil); err != nil {
		t.Fatalf("deploy v2: %v", err)
	}
	rollback := []map[string]map[string]any{
		{"rollbackCluster": {
			"application": "checkout", "cluster": "checkout-staging", "account": "local-dev", "region": "us-east-1",
		}},
	}
	if err := c.DoJSON(ctx, http.MethodPost, "/ops", rollback, nil); err != nil {
		t.Fatalf("rollback cluster: %v", err)
	}

	// 7. Test Campanile Webhook Trigger automatically starts pipeline
	var whResp map[string]any
	if err := c.DoJSON(ctx, http.MethodPost, "/webhooks/webhook/github", map[string]any{"branch": "main"}, &whResp); err != nil {
		t.Fatalf("webhook trigger: %v", err)
	}
	triggered, _ := whResp["triggered"].([]any)
	if len(triggered) != 1 {
		t.Fatalf("expected 1 triggered pipeline from github webhook, got %v", whResp)
	}

	// 8. Test Ancora Managed Delivery reconciliation loop
	if err := c.DoJSON(ctx, http.MethodPost, "/managed/delivery-configs", model.DeliveryConfig{
		Name:        "checkout-gitops",
		Application: "checkout",
		Environments: []model.DeliveryEnvironment{
			{
				Name: "qa",
				Resources: []model.ManagedResource{
					{
						Kind:     "local/cluster@v1",
						Metadata: map[string]any{"name": "qa-cluster"},
						Spec: map[string]any{
							"account": "local-dev", "region": "us-east-1", "stack": "qa",
							"image": "checkout:qa-1", "desired": 2,
						},
					},
				},
			},
		},
	}, nil); err != nil {
		t.Fatalf("save delivery config: %v", err)
	}
	var recResp map[string]any
	if err := c.DoJSON(ctx, http.MethodPost, "/managed/reconcile", nil, &recResp); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	actions, _ := recResp["actions"].([]any)
	if len(actions) != 1 {
		t.Fatalf("expected 1 ancora actuation on first reconcile, got %v", recResp)
	}
	// Second reconcile should detect ResourceValid (0 drift actions)
	if err := c.DoJSON(ctx, http.MethodPost, "/managed/reconcile", nil, &recResp); err != nil {
		t.Fatalf("reconcile 2: %v", err)
	}
	if a2, _ := recResp["actions"].([]any); len(a2) != 0 {
		t.Fatalf("expected 0 actions on steady state, got %v", a2)
	}
}

func TestConsiglioRBACEnforcement(t *testing.T) {
	tc := startTestCluster(t, true)
	ctx := context.Background()

	admin := client.New(tc.doganaURL)
	admin.User = "admin"

	// Create restricted app allowing only "secops" role to WRITE/EXECUTE
	if err := admin.DoJSON(ctx, http.MethodPost, "/applications", model.Application{
		Name:  "vault",
		Email: "sec@gondolier.local",
		Permissions: model.Permissions{
			model.AuthRead:    {"developers", "secops"},
			model.AuthWrite:   {"secops"},
			model.AuthExecute: {"secops"},
		},
	}, nil); err != nil {
		t.Fatalf("create restricted app: %v", err)
	}

	// Assign alice -> developers only; bob -> secops
	_ = admin.DoJSON(ctx, http.MethodPut, "/roles/alice", map[string]any{"roles": []string{"developers"}}, nil)
	_ = admin.DoJSON(ctx, http.MethodPut, "/roles/bob", map[string]any{"roles": []string{"secops"}}, nil)

	alice := client.New(tc.doganaURL)
	alice.User = "alice"
	if err := alice.DoJSON(ctx, http.MethodGet, "/applications/vault", nil, nil); err != nil {
		t.Fatalf("expected alice READ to succeed: %v", err)
	}
	if err := alice.DoJSON(ctx, http.MethodPost, "/pipelines", model.Pipeline{Name: "p1", Application: "vault"}, nil); err == nil {
		t.Fatalf("expected alice WRITE on vault to be forbidden")
	}

	bob := client.New(tc.doganaURL)
	bob.User = "bob"
	if err := bob.DoJSON(ctx, http.MethodPost, "/pipelines", model.Pipeline{Name: "p1", Application: "vault"}, nil); err != nil {
		t.Fatalf("expected bob WRITE on vault to succeed: %v", err)
	}
}

func TestBlueGreenCanaryFailureAutoRollback(t *testing.T) {
	tc := startTestCluster(t, false)
	ctx := context.Background()
	c := client.New(tc.doganaURL)
	c.User = "admin"

	// 1. Create application and seed initial v000 server group.
	if err := c.DoJSON(ctx, http.MethodPost, "/applications", model.Application{
		Name:  "payments-bg",
		Email: "payments@gondolier.local",
	}, nil); err != nil {
		t.Fatalf("create app: %v", err)
	}
	seedOps := []map[string]map[string]any{
		{"createServerGroup": {
			"application": "payments-bg", "stack": "prod", "account": "local-dev",
			"region": "us-east-1", "strategy": "none", "desired": 2, "image": "payments-bg:v1.0.0",
		}},
	}
	if err := c.DoJSON(ctx, http.MethodPost, "/ops", seedOps, nil); err != nil {
		t.Fatalf("seed v000: %v", err)
	}

	// 2. Create pipeline: Deploy Blue/Green (with rollback.onCanaryFailure) -> Vedetta Canary (configured to fail via degraded inlineMetrics).
	pipe := model.Pipeline{
		Name:        "BlueGreen Canary Rollback",
		Application: "payments-bg",
		Stages: []model.StageConfig{
			{
				RefID: "1", Type: "deploy", Name: "Deploy Blue/Green",
				Config: map[string]any{
					"stack": "prod", "account": "local-dev", "region": "us-east-1",
					"strategy": "bluegreen", "desired": 2, "image": "payments-bg:v2.0.0-bad",
					"rollback": map[string]any{"onCanaryFailure": true},
				},
			},
			{
				RefID: "2", RequisiteStageRefIds: []string{"1"}, Type: "vedettaCanary", Name: "Canary Gate",
				Config: map[string]any{
					"passThreshold":     75,
					"marginalThreshold": 50,
					"inlineCanaryConfig": map[string]any{
						"name": "strict-error-canary",
						"metrics": []map[string]any{
							{
								"name":   "http_5xx_rate",
								"groups": []string{"errors"},
								"analysisConfigurations": map[string]any{
									"canary": map[string]any{"direction": "increase", "critical": true},
								},
							},
						},
						"classifier": map[string]any{"groupWeights": map[string]float64{"errors": 100}},
						"judge":      map[string]any{"name": "MannWhitneyJudge-v1.0"},
					},
					"inlineMetrics": map[string]any{
						"http_5xx_rate": map[string]any{
							"control":    []float64{0.1, 0.12, 0.09, 0.11, 0.10, 0.12, 0.08, 0.11},
							"experiment": []float64{15.0, 18.0, 20.0, 17.5, 19.0, 21.0, 16.5, 22.0},
						},
					},
				},
			},
		},
	}
	if err := c.DoJSON(ctx, http.MethodPost, "/pipelines", pipe, &pipe); err != nil {
		t.Fatalf("save pipeline: %v", err)
	}

	// 3. Trigger pipeline and wait for completion.
	var trigResp map[string]any
	if err := c.DoJSON(ctx, http.MethodPost, "/pipelines/payments-bg/BlueGreen%20Canary%20Rollback", model.Trigger{Type: "manual"}, &trigResp); err != nil {
		t.Fatalf("trigger pipeline: %v", err)
	}
	execID := trigResp["id"].(string)

	var finalExec model.Execution
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if err := c.DoJSON(ctx, http.MethodGet, "/pipelines/"+execID, nil, &finalExec); err == nil && finalExec.Status.IsComplete() {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if finalExec.Status != model.StatusTerminal {
		t.Fatalf("expected execution TERMINAL after canary failure + rollback, got %s", finalExec.Status)
	}
	if !finalExec.RolledBack || finalExec.RollbackReason == "" {
		t.Fatalf("expected rolledBack=true with reason, got rolledBack=%v reason=%q", finalExec.RolledBack, finalExec.RollbackReason)
	}

	// 4. Verify synthetic rollback stage is visible and SUCCEEDED.
	foundRollbackStage := false
	for _, st := range finalExec.Stages {
		if st.Type == "rollback" && st.SyntheticStageOwner != "" && st.Status == model.StatusSucceeded {
			foundRollbackStage = true
		}
	}
	if !foundRollbackStage {
		t.Fatalf("expected synthetic rollback stage SUCCEEDED, got stages=%+v", finalExec.Stages)
	}

	// 5. Verify previous server group (v000) is serving and bad group (v001) is disabled.
	var sgs []model.ServerGroup
	if err := c.DoJSON(ctx, http.MethodGet, "/applications/payments-bg/serverGroups", nil, &sgs); err != nil {
		t.Fatalf("list serverGroups: %v", err)
	}
	byName := map[string]model.ServerGroup{}
	for _, sg := range sgs {
		byName[sg.Name] = sg
	}
	if byName["payments-bg-prod-v000"].Disabled {
		t.Fatalf("expected payments-bg-prod-v000 to be serving after automatic rollback, got %+v", byName["payments-bg-prod-v000"])
	}
	if !byName["payments-bg-prod-v001"].Disabled {
		t.Fatalf("expected payments-bg-prod-v001 to be disabled after automatic rollback, got %+v", byName["payments-bg-prod-v001"])
	}
}

func TestGitHubPushTemplatedPipelineWithExpectedArtifact(t *testing.T) {
	t.Setenv("GONDOLIER_GIT_GITHUB_SECRET", "e2e-gh-secret")

	tc := startTestCluster(t, false)
	ctx := context.Background()
	c := client.New(tc.doganaURL)
	c.User = "admin"

	// 1. Create application
	if err := c.DoJSON(ctx, http.MethodPost, "/applications", model.Application{
		Name:  "payments",
		Email: "payments@gondolier.local",
	}, nil); err != nil {
		t.Fatalf("create app: %v", err)
	}

	// 2. Save versioned PipelineTemplate with variables and expectedArtifactId stage
	tpl := model.PipelineTemplate{
		ID:      "k8s-service",
		Version: "v1",
		Variables: []model.TemplateVariable{
			{Name: "namespace", Type: "string", Required: true},
			{Name: "replicas", Type: "int", DefaultValue: 2},
		},
		Stages: []model.StageConfig{
			{
				RefID: "bake",
				Type:  "bakeManifest",
				Name:  "Bake ${ templateVariables.namespace } Manifest",
				Config: map[string]any{
					"templateRenderer":   "TEMPLATE",
					"outputName":         "payments-svc",
					"namespace":          "${ templateVariables.namespace }",
					"expectedArtifactId": "docker-image",
				},
			},
			{
				RefID:                "deploy",
				RequisiteStageRefIds: []string{"bake"},
				Type:                 "deployManifest",
				Name:                 "Deploy to ${ templateVariables.namespace }",
				Config: map[string]any{
					"account":            "k8s-local",
					"namespace":          "${ templateVariables.namespace }",
					"expectedArtifactId": "docker-image",
					"manifests": []any{
						map[string]any{
							"apiVersion": "apps/v1",
							"kind":       "Deployment",
							"metadata":   map[string]any{"name": "payments-svc", "namespace": "${ templateVariables.namespace }"},
							"spec": map[string]any{
								"replicas": "${ templateVariables.replicas }",
								"template": map[string]any{
									"spec": map[string]any{
										"containers": []any{
											map[string]any{"name": "payments", "image": "registry.local/payments:placeholder"},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}
	if err := c.DoJSON(ctx, http.MethodPost, "/pipelineTemplates", tpl, nil); err != nil {
		t.Fatalf("save pipeline template: %v", err)
	}

	// 3. Save templatedPipeline with GitHub push trigger and expected docker artifact
	pipe := model.Pipeline{
		Name:        "Payments GitOps Deploy",
		Application: "payments",
		Type:        "templatedPipeline",
		Template:    &model.TemplateRef{ID: "k8s-service", Version: "v1"},
		Variables:   map[string]any{"namespace": "prod", "replicas": 3},
		Triggers: []model.Trigger{
			{
				Type:    "git",
				Source:  "github",
				Project: "acme",
				Slug:    "payments",
				Branch:  "main",
				Events:  []string{"push"},
				Enabled: true,
			},
		},
		ExpectedArtifacts: []model.ExpectedArtifact{
			{
				ID:          "docker-image",
				DisplayName: "payments-image",
				MatchArtifact: model.Artifact{
					Type: "docker/image",
					Name: "registry.local/payments",
				},
				Required: true,
			},
		},
	}
	if err := c.DoJSON(ctx, http.MethodPost, "/pipelines", pipe, nil); err != nil {
		t.Fatalf("save templated pipeline: %v", err)
	}

	// 4. Send unsigned GitHub push webhook through Dogana -> 401
	ghPayload := map[string]any{
		"ref":   "refs/heads/main",
		"after": "deadbeef1234",
		"repository": map[string]any{
			"full_name": "acme/payments",
			"name":      "payments",
			"html_url":  "https://github.com/acme/payments",
			"owner":     map[string]any{"login": "acme"},
		},
		"pusher": map[string]any{"name": "release-bot"},
		"artifacts": []map[string]any{
			{
				"type":      "docker/image",
				"name":      "registry.local/payments",
				"version":   "deadbeef1234",
				"reference": "registry.local/payments:deadbeef1234",
			},
		},
	}
	rawBody, _ := json.Marshal(ghPayload)

	badReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, tc.doganaURL+"/webhooks/git/github", bytes.NewReader(rawBody))
	badReq.Header.Set("Content-Type", "application/json")
	badReq.Header.Set("X-GitHub-Event", "push")
	badResp, err := http.DefaultClient.Do(badReq)
	if err != nil {
		t.Fatalf("bad webhook request failed: %v", err)
	}
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unsigned github webhook, got %d", badResp.StatusCode)
	}

	// 5. Send HMAC-signed GitHub push webhook -> triggers templated pipeline
	mac := hmac.New(sha256.New, []byte("e2e-gh-secret"))
	mac.Write(rawBody)
	sig := "sha256=" + hex.EncodeToString(mac.Sum(nil))

	goodReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, tc.doganaURL+"/webhooks/git/github", bytes.NewReader(rawBody))
	goodReq.Header.Set("Content-Type", "application/json")
	goodReq.Header.Set("X-GitHub-Event", "push")
	goodReq.Header.Set("X-Hub-Signature-256", sig)
	goodResp, err := http.DefaultClient.Do(goodReq)
	if err != nil {
		t.Fatalf("signed webhook request failed: %v", err)
	}
	defer goodResp.Body.Close()
	if goodResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(goodResp.Body)
		t.Fatalf("expected 200 for signed github webhook, got %d: %s", goodResp.StatusCode, string(b))
	}
	var whOut struct {
		Triggered []string `json:"triggered"`
	}
	_ = json.NewDecoder(goodResp.Body).Decode(&whOut)
	if len(whOut.Triggered) != 1 {
		t.Fatalf("expected 1 triggered execution, got %v", whOut.Triggered)
	}
	execID := strings.TrimPrefix(whOut.Triggered[0], "/pipelines/")

	// 6. Wait for execution to complete SUCCEEDED
	var finalExec model.Execution
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if err := c.DoJSON(ctx, http.MethodGet, "/pipelines/"+execID, nil, &finalExec); err == nil && finalExec.Status.IsComplete() {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if finalExec.Status != model.StatusSucceeded {
		t.Fatalf("expected templated pipeline SUCCEEDED, got %s (err=%s, stages=%+v)", finalExec.Status, finalExec.Error, finalExec.Stages)
	}

	// 7. Verify Vaporetto deployed the manifest with substituted expected docker image & template namespace
	var sgs []model.ServerGroup
	if err := c.DoJSON(ctx, http.MethodGet, "/applications/payments/serverGroups", nil, &sgs); err != nil {
		t.Fatalf("list serverGroups: %v", err)
	}
	if len(sgs) == 0 || sgs[0].Image != "registry.local/payments:deadbeef1234" || sgs[0].Region != "prod" {
		t.Fatalf("expected deployed server group with image=registry.local/payments:deadbeef1234 in prod, got %+v", sgs)
	}
}
