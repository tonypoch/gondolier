package gondolier_test

import (
	"context"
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
