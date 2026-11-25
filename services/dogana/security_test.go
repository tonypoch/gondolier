package dogana_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gondolier/fondamenta/config"
	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
	"gondolier/services/archivio"
	"gondolier/services/arsenale"
	"gondolier/services/consiglio"
	"gondolier/services/dogana"
	"gondolier/services/vaporetto"
)

func setupSecurityStack(t *testing.T, tweak func(*config.Config)) (*dogana.Server, *httptest.Server, *httptest.Server, *httptest.Server) {
	t.Helper()
	arch, err := archivio.New("")
	if err != nil {
		t.Fatal(err)
	}
	archSrv := httptest.NewServer(arch.Handler())
	t.Cleanup(archSrv.Close)

	vap, err := vaporetto.New("")
	if err != nil {
		t.Fatal(err)
	}
	vapSrv := httptest.NewServer(vap.Handler())
	t.Cleanup(vapSrv.Close)

	cons, err := consiglio.New("", archSrv.URL, vapSrv.URL)
	if err != nil {
		t.Fatal(err)
	}
	consSrv := httptest.NewServer(cons.Handler())
	t.Cleanup(consSrv.Close)

	ars, err := arsenale.New("", "")
	if err != nil {
		t.Fatal(err)
	}
	arsSrv := httptest.NewServer(ars.Handler())
	t.Cleanup(arsSrv.Close)

	cfg := config.Default()
	cfg.DataDir = ""
	cfg.ConsiglioEnabled = true
	cfg.AuthEnabled = false
	cfg.TrustUserHeader = false
	cfg.ArchivioURL = archSrv.URL
	cfg.VaporettoURL = vapSrv.URL
	cfg.ConsiglioURL = consSrv.URL
	cfg.ArsenaleURL = arsSrv.URL
	cfg.SessionSecret = "test-session-secret-key"
	if tweak != nil {
		tweak(&cfg)
	}

	srv := dogana.New(cfg)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return srv, ts, archSrv, consSrv
}

func TestEveryRegisteredRouteHasExplicitPolicy(t *testing.T) {
	srv, _, _, _ := setupSecurityStack(t, nil)
	patterns := srv.RegisteredPatterns()
	policies := srv.RegisteredRoutes()

	if len(patterns) < 40 {
		t.Fatalf("expected >= 40 registered routes, got %d", len(patterns))
	}
	for _, p := range patterns {
		pol, ok := policies[p]
		if !ok {
			t.Errorf("registered route %q has no authorization policy", p)
			continue
		}
		if pol.Kind == "" {
			t.Errorf("registered route %q has empty PolicyKind", p)
		}
		if pol.Kind == dogana.PolicyApp && pol.Verb == "" {
			t.Errorf("app-scoped route %q has empty Verb", p)
		}
		if pol.Kind == dogana.PolicyAccount && pol.Verb == "" {
			t.Errorf("account-scoped route %q has empty Verb", p)
		}
	}
}

func TestUntrustedUserHeaderIgnoredByDefault(t *testing.T) {
	_, ts, _, _ := setupSecurityStack(t, func(c *config.Config) {
		c.TrustUserHeader = false
		c.AuthToken = "super-secret-bearer"
	})

	// 1. Spoofed X-GONDOLIER-USER: admin without trusted auth must be ignored -> treated as anonymous -> 403 on admin route.
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/roles", nil)
	req.Header.Set(httpx.HeaderUser, "admin")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected spoofed X-GONDOLIER-USER: admin to be rejected (403), got %d", resp.StatusCode)
	}

	// 2. Same request with valid Bearer AuthToken succeeds!
	reqAuth, _ := http.NewRequest(http.MethodGet, ts.URL+"/roles", nil)
	reqAuth.Header.Set("Authorization", "Bearer super-secret-bearer")
	reqAuth.Header.Set(httpx.HeaderUser, "admin")
	respAuth, err := http.DefaultClient.Do(reqAuth)
	if err != nil {
		t.Fatal(err)
	}
	respAuth.Body.Close()
	if respAuth.StatusCode != http.StatusOK {
		t.Fatalf("expected valid Bearer token to access /roles (200), got %d", respAuth.StatusCode)
	}
}

func TestAuthorizationAllowDenyMatrixAndListFiltering(t *testing.T) {
	_, ts, archSrv, consSrv := setupSecurityStack(t, func(c *config.Config) {
		c.TrustUserHeader = true
	})

	// Seed two apps:
	// - "public-app" readable by developers & secops
	// - "vault-app" readable/writable ONLY by secops
	postJSON := func(url string, v any) {
		b, _ := json.Marshal(v)
		r, err := http.Post(url, "application/json", bytes.NewReader(b))
		if err != nil {
			t.Fatal(err)
		}
		r.Body.Close()
	}
	putJSON := func(url string, v any) {
		b, _ := json.Marshal(v)
		req, _ := http.NewRequest(http.MethodPut, url, bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		r, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		r.Body.Close()
	}

	postJSON(archSrv.URL+"/v2/applications", model.Application{
		Name: "public-app",
		Permissions: model.Permissions{
			model.AuthRead:    {"developers", "secops"},
			model.AuthWrite:   {"developers", "secops"},
			model.AuthExecute: {"developers", "secops"},
		},
	})
	postJSON(archSrv.URL+"/v2/applications", model.Application{
		Name: "vault-app",
		Permissions: model.Permissions{
			model.AuthRead:    {"secops"},
			model.AuthWrite:   {"secops"},
			model.AuthExecute: {"secops"},
		},
	})

	putJSON(consSrv.URL+"/roles/devuser", map[string]any{"user": "devuser", "admin": false, "roles": []string{"developers"}})
	putJSON(consSrv.URL+"/roles/secuser", map[string]any{"user": "secuser", "admin": false, "roles": []string{"secops"}})

	doAs := func(user, method, path string, body any) *http.Response {
		var rdr *bytes.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			rdr = bytes.NewReader(b)
		} else {
			rdr = bytes.NewReader(nil)
		}
		req, _ := http.NewRequest(method, ts.URL+path, rdr)
		req.Header.Set(httpx.HeaderUser, user)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	// List filtering: devuser must only see public-app, NOT vault-app.
	resp := doAs("devuser", http.MethodGet, "/applications", nil)
	var devApps []model.Application
	_ = json.NewDecoder(resp.Body).Decode(&devApps)
	resp.Body.Close()
	if len(devApps) != 1 || devApps[0].Name != "public-app" {
		t.Fatalf("expected devuser to see only [public-app], got %+v", devApps)
	}

	// Admin sees both apps.
	respA := doAs("admin", http.MethodGet, "/applications", nil)
	var adminApps []model.Application
	_ = json.NewDecoder(respA.Body).Decode(&adminApps)
	respA.Body.Close()
	if len(adminApps) != 2 {
		t.Fatalf("expected admin to see 2 apps, got %d", len(adminApps))
	}

	// Matrix checks:
	cases := []struct {
		name   string
		user   string
		method string
		path   string
		body   any
		want   int
	}{
		{"devuser READ public-app", "devuser", http.MethodGet, "/applications/public-app", nil, http.StatusOK},
		{"devuser READ vault-app denied", "devuser", http.MethodGet, "/applications/vault-app", nil, http.StatusForbidden},
		{"devuser WRITE vault-app pipeline denied", "devuser", http.MethodPost, "/pipelines", model.Pipeline{Name: "p1", Application: "vault-app"}, http.StatusForbidden},
		{"secuser WRITE vault-app pipeline allowed", "secuser", http.MethodPost, "/pipelines", model.Pipeline{Name: "p1", Application: "vault-app"}, http.StatusOK},
		{"devuser admin route /roles denied", "devuser", http.MethodGet, "/roles", nil, http.StatusForbidden},
		{"devuser admin route /credentials POST denied", "devuser", http.MethodPost, "/credentials", model.Account{Name: "prod-k8s", Type: "kubernetes"}, http.StatusForbidden},
		{"devuser admin route /dockerRegistry/accounts POST denied", "devuser", http.MethodPost, "/dockerRegistry/accounts", model.DockerRegistryAccount{Name: "r1", Address: "https://reg.example"}, http.StatusForbidden},
		{"devuser admin route /audit denied", "devuser", http.MethodGet, "/audit", nil, http.StatusForbidden},
		{"admin /credentials POST allowed", "admin", http.MethodPost, "/credentials", model.Account{Name: "prod-k8s", Type: "kubernetes", CloudProvider: "kubernetes", Permissions: model.Permissions{model.AuthRead: {"secops"}, model.AuthWrite: {"secops"}}}, http.StatusOK},
		{"devuser /ops on restricted account denied", "devuser", http.MethodPost, "/ops", []map[string]map[string]any{{"createServerGroup": {"application": "public-app", "account": "prod-k8s"}}}, http.StatusForbidden},
		{"admin /audit allowed", "admin", http.MethodGet, "/audit", nil, http.StatusOK},
	}

	for _, tc := range cases {
		r := doAs(tc.user, tc.method, tc.path, tc.body)
		r.Body.Close()
		if r.StatusCode != tc.want {
			t.Errorf("[%s] got status %d, want %d", tc.name, r.StatusCode, tc.want)
		}
	}
}

func TestAuditLogRecordsMutationsAndDenialsWithoutSecrets(t *testing.T) {
	_, ts, _, _ := setupSecurityStack(t, func(c *config.Config) {
		c.TrustUserHeader = true
	})

	since := time.Now().UTC().Add(-time.Second).Format(time.RFC3339)

	// 1. Trigger a denied request (anonymous -> POST /credentials)
	reqDeny, _ := http.NewRequest(http.MethodPost, ts.URL+"/credentials", strings.NewReader(`{"name":"secret-acc","bearerToken":"SUPER_SECRET_VALUE"}`))
	reqDeny.Header.Set("Content-Type", "application/json")
	respDeny, err := http.DefaultClient.Do(reqDeny)
	if err != nil {
		t.Fatal(err)
	}
	respDeny.Body.Close()
	if respDeny.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403, got %d", respDeny.StatusCode)
	}

	// 2. Trigger an allowed mutation (admin -> POST /applications)
	reqAllow, _ := http.NewRequest(http.MethodPost, ts.URL+"/applications", strings.NewReader(`{"name":"payments","email":"ops@example.com"}`))
	reqAllow.Header.Set("Content-Type", "application/json")
	reqAllow.Header.Set(httpx.HeaderUser, "admin")
	respAllow, err := http.DefaultClient.Do(reqAllow)
	if err != nil {
		t.Fatal(err)
	}
	respAllow.Body.Close()
	if respAllow.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", respAllow.StatusCode)
	}

	// 3. Query /audit as admin filtered by app=payments&user=admin&since=...
	reqAudit, _ := http.NewRequest(http.MethodGet, ts.URL+"/audit?app=payments&user=admin&since="+since, nil)
	reqAudit.Header.Set(httpx.HeaderUser, "admin")
	respAudit, err := http.DefaultClient.Do(reqAudit)
	if err != nil {
		t.Fatal(err)
	}
	var records []dogana.AuditRecord
	rawAudit := new(bytes.Buffer)
	_, _ = rawAudit.ReadFrom(respAudit.Body)
	respAudit.Body.Close()
	if err := json.Unmarshal(rawAudit.Bytes(), &records); err != nil {
		t.Fatalf("decode audit: %v", err)
	}
	if len(records) == 0 {
		t.Fatalf("expected >=1 audit record for app=payments, got 0")
	}
	if records[0].User != "admin" || records[0].Resource != "payments" || records[0].Result != "allow" {
		t.Fatalf("unexpected audit record: %+v", records[0])
	}

	// 4. Query all audit records and confirm denied event is logged and NO secret leaked.
	reqAll, _ := http.NewRequest(http.MethodGet, ts.URL+"/audit", nil)
	reqAll.Header.Set(httpx.HeaderUser, "admin")
	respAll, err := http.DefaultClient.Do(reqAll)
	if err != nil {
		t.Fatal(err)
	}
	rawAll := new(bytes.Buffer)
	_, _ = rawAll.ReadFrom(respAll.Body)
	respAll.Body.Close()
	if strings.Contains(rawAll.String(), "SUPER_SECRET_VALUE") {
		t.Fatalf("audit log leaked request body secret!")
	}
	var allRecs []dogana.AuditRecord
	_ = json.Unmarshal(rawAll.Bytes(), &allRecs)
	foundDeny := false
	for _, r := range allRecs {
		if r.Result == "deny" && r.Status == http.StatusForbidden {
			foundDeny = true
			break
		}
	}
	if !foundDeny {
		t.Fatalf("expected denied audit record in %+v", allRecs)
	}
}

func TestCSRFProtectionOnCookieAuthenticatedMutations(t *testing.T) {
	_, ts, _, _ := setupSecurityStack(t, func(c *config.Config) {
		c.OIDCEnabled = true
	})

	// Sign a valid session cookie using the OIDC callback or helper via /auth/oidc/callback?
	// Easier: test with a forged-origin vs matching-origin vs double-submit CSRF token by running an OIDC mock login.
	// Reuse mock OIDC flow:
	var idpURL string
	idp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			_ = json.NewEncoder(w).Encode(map[string]string{
				"issuer":                 idpURL,
				"authorization_endpoint": idpURL + "/authorize",
				"token_endpoint":         idpURL + "/token",
				"userinfo_endpoint":      idpURL + "/userinfo",
			})
		case "/authorize":
			http.Redirect(w, r, r.URL.Query().Get("redirect_uri")+"?code=c1&state="+r.URL.Query().Get("state"), http.StatusFound)
		case "/token":
			_ = json.NewEncoder(w).Encode(map[string]string{"access_token": "tok"})
		case "/userinfo":
			_ = json.NewEncoder(w).Encode(map[string]any{"preferred_username": "alice", "groups": []string{"developers"}})
		}
	}))
	defer idp.Close()
	idpURL = idp.URL

	_, doganaTS, _, _ := setupSecurityStack(t, func(c *config.Config) {
		c.OIDCEnabled = true
		c.OIDCIssuerURL = idpURL
		c.OIDCClientID = "cid"
	})

	// Perform login to obtain session + csrf cookies.
	clientNoRedirect := &http.Client{CheckRedirect: func(req *http.Request, via []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	r1, err := clientNoRedirect.Get(doganaTS.URL + "/auth/oidc/login")
	if err != nil {
		t.Fatal(err)
	}
	stateCookies := r1.Cookies()
	authLoc := r1.Header.Get("Location")
	r1.Body.Close()

	r2, err := clientNoRedirect.Get(authLoc)
	if err != nil {
		t.Fatal(err)
	}
	cbLoc := r2.Header.Get("Location")
	r2.Body.Close()

	cbReq, _ := http.NewRequest(http.MethodGet, cbLoc, nil)
	for _, ck := range stateCookies {
		cbReq.AddCookie(ck)
	}
	r3, err := clientNoRedirect.Do(cbReq)
	if err != nil {
		t.Fatal(err)
	}
	sessCookies := r3.Cookies()
	r3.Body.Close()

	var csrfVal string
	for _, ck := range sessCookies {
		if ck.Name == "gondolier_csrf" {
			csrfVal = ck.Value
		}
	}
	if csrfVal == "" {
		t.Fatalf("expected gondolier_csrf cookie to be set on OIDC login")
	}

	// 1. Cookie-authenticated POST without CSRF token or Origin must be rejected (403).
	reqNoCSRF, _ := http.NewRequest(http.MethodPost, doganaTS.URL+"/applications", strings.NewReader(`{"name":"csrf-app"}`))
	for _, ck := range sessCookies {
		reqNoCSRF.AddCookie(ck)
	}
	respNoCSRF, err := http.DefaultClient.Do(reqNoCSRF)
	if err != nil {
		t.Fatal(err)
	}
	respNoCSRF.Body.Close()
	if respNoCSRF.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 when missing CSRF token and Origin, got %d", respNoCSRF.StatusCode)
	}

	// 2. Cross-site Origin must be rejected (403).
	reqBadOrigin, _ := http.NewRequest(http.MethodPost, doganaTS.URL+"/applications", strings.NewReader(`{"name":"csrf-app"}`))
	reqBadOrigin.Header.Set("Origin", "https://evil.attacker.example")
	for _, ck := range sessCookies {
		reqBadOrigin.AddCookie(ck)
	}
	respBadOrigin, err := http.DefaultClient.Do(reqBadOrigin)
	if err != nil {
		t.Fatal(err)
	}
	respBadOrigin.Body.Close()
	if respBadOrigin.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for cross-site Origin, got %d", respBadOrigin.StatusCode)
	}

	// 3. Valid double-submit X-CSRF-Token must succeed (200).
	reqGoodCSRF, _ := http.NewRequest(http.MethodPost, doganaTS.URL+"/applications", strings.NewReader(`{"name":"csrf-app"}`))
	reqGoodCSRF.Header.Set(httpx.HeaderCSRFToken, csrfVal)
	for _, ck := range sessCookies {
		reqGoodCSRF.AddCookie(ck)
	}
	respGoodCSRF, err := http.DefaultClient.Do(reqGoodCSRF)
	if err != nil {
		t.Fatal(err)
	}
	respGoodCSRF.Body.Close()
	if respGoodCSRF.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 with valid X-CSRF-Token, got %d", respGoodCSRF.StatusCode)
	}
	_ = ts
}

func TestAuthEndpointRateLimiting(t *testing.T) {
	t.Setenv("GONDOLIER_AUTH_RATE_LIMIT", "6")
	t.Setenv("GONDOLIER_AUTH_RATE_BURST", "3")

	_, ts, _, _ := setupSecurityStack(t, nil)

	var got429 bool
	for i := 0; i < 6; i++ {
		resp, err := http.Get(ts.URL + "/auth/oidc/config")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode == http.StatusTooManyRequests {
			if resp.Header.Get("Retry-After") == "" {
				t.Errorf("expected Retry-After header on 429")
			}
			got429 = true
			break
		}
	}
	if !got429 {
		t.Fatalf("expected 429 Too Many Requests after exceeding /auth/* burst")
	}
}
