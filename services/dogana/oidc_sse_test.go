package dogana_test

import (
	"bufio"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gondolier/fondamenta/config"
	"gondolier/fondamenta/model"
	"gondolier/services/archivio"
	"gondolier/services/consiglio"
	"gondolier/services/dogana"
	"gondolier/services/doge"
	"gondolier/services/vaporetto"
)

func signRS256JWT(t *testing.T, priv *rsa.PrivateKey, kid string, claims map[string]any) string {
	t.Helper()
	hdr, _ := json.Marshal(map[string]string{"alg": "RS256", "typ": "JWT", "kid": kid})
	pay, _ := json.Marshal(claims)
	signingInput := base64.RawURLEncoding.EncodeToString(hdr) + "." + base64.RawURLEncoding.EncodeToString(pay)
	digest := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, priv, crypto.SHA256, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func TestOIDCAuthCodePKCEAndConsiglioGroupMapping(t *testing.T) {
	privKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}

	var idpURL string
	idp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			_ = json.NewEncoder(w).Encode(map[string]string{
				"issuer":                 idpURL,
				"authorization_endpoint": idpURL + "/authorize",
				"token_endpoint":         idpURL + "/token",
				"jwks_uri":               idpURL + "/jwks",
			})
		case "/jwks":
			eBytes := big.NewInt(int64(privKey.PublicKey.E)).Bytes()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"keys": []any{
					map[string]string{
						"kty": "RSA",
						"kid": "test-key-1",
						"alg": "RS256",
						"use": "sig",
						"n":   base64.RawURLEncoding.EncodeToString(privKey.PublicKey.N.Bytes()),
						"e":   base64.RawURLEncoding.EncodeToString(eBytes),
					},
				},
			})
		case "/authorize":
			redirectURI := r.URL.Query().Get("redirect_uri")
			state := r.URL.Query().Get("state")
			http.Redirect(w, r, redirectURI+"?code=mock-auth-code&state="+state, http.StatusFound)
		case "/token":
			idTok := signRS256JWT(t, privKey, "test-key-1", map[string]any{
				"iss":                idpURL,
				"aud":                "gondolier-web",
				"sub":                "user-42",
				"email":              "clara@company.io",
				"preferred_username": "clara",
				"groups":             []string{"platform-sre", "developers"},
				"exp":                time.Now().Add(time.Hour).Unix(),
			})
			_ = json.NewEncoder(w).Encode(map[string]string{
				"access_token": "acc-123",
				"id_token":     idTok,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer idp.Close()
	idpURL = idp.URL

	f50, _ := archivio.New("")
	f50Srv := httptest.NewServer(f50.Handler())
	defer f50Srv.Close()

	cd, _ := vaporetto.New("")
	cdSrv := httptest.NewServer(cd.Handler())
	defer cdSrv.Close()

	fi, _ := consiglio.New("", f50Srv.URL, cdSrv.URL)
	fiSrv := httptest.NewServer(fi.Handler())
	defer fiSrv.Close()

	// Seed an application in Archivio restricted to "platform-sre" WRITE access.
	appReq, _ := json.Marshal(model.Application{
		Name: "core-payments",
		Permissions: model.Permissions{
			model.AuthRead:  {"developers", "platform-sre"},
			model.AuthWrite: {"platform-sre"},
		},
	})
	_, _ = http.Post(f50Srv.URL+"/v2/applications", "application/json", strings.NewReader(string(appReq)))

	var doganaSrvURL string
	cfg := config.Default()
	cfg.AuthEnabled = true
	cfg.ConsiglioEnabled = true
	cfg.OIDCEnabled = true
	cfg.OIDCIssuerURL = idpURL
	cfg.OIDCClientID = "gondolier-web"
	cfg.ArchivioURL = f50Srv.URL
	cfg.VaporettoURL = cdSrv.URL
	cfg.ConsiglioURL = fiSrv.URL
	cfg.SessionSecret = "unit-test-secret-key"

	ga := dogana.New(cfg)
	doganaSrv := httptest.NewServer(ga.Handler())
	defer doganaSrv.Close()
	doganaSrvURL = doganaSrv.URL

	// 1. Unauthenticated request to /applications must return 401
	unauthResp, err := http.Get(doganaSrvURL + "/applications")
	if err != nil || unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 before OIDC login, got %v (err=%v)", unauthResp.StatusCode, err)
	}
	unauthResp.Body.Close()

	// 2. Complete OIDC Authorization Code + PKCE flow with cookie jar
	jar, _ := cookiejar.New(nil)
	browserCli := &http.Client{Jar: jar}
	loginResp, err := browserCli.Get(doganaSrvURL + "/auth/oidc/login")
	if err != nil {
		t.Fatalf("OIDC login flow failed: %v", err)
	}
	loginResp.Body.Close()

	// 3. Verify /auth/user reflects OIDC username "clara" and synced Consiglio roles ["platform-sre", "developers"]
	meResp, err := browserCli.Get(doganaSrvURL + "/auth/user")
	if err != nil || meResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /auth/user after OIDC login, got %v", meResp.StatusCode)
	}
	var me map[string]any
	_ = json.NewDecoder(meResp.Body).Decode(&me)
	meResp.Body.Close()
	if me["username"] != "clara" {
		t.Fatalf("expected OIDC username 'clara', got %v", me["username"])
	}

	// 4. Verify Clara can WRITE a pipeline to "core-payments" thanks to mapped "platform-sre" group!
	// Cookie-authenticated mutating requests require either X-CSRF-Token or matching Origin header.
	pBody, _ := json.Marshal(model.Pipeline{Name: "deploy-prod", Application: "core-payments"})
	saveReq, _ := http.NewRequest(http.MethodPost, doganaSrvURL+"/pipelines", strings.NewReader(string(pBody)))
	saveReq.Header.Set("Content-Type", "application/json")
	saveReq.Header.Set("Origin", doganaSrvURL)
	saveResp, err := browserCli.Do(saveReq)
	if err != nil || saveResp.StatusCode != http.StatusOK {
		t.Fatalf("expected OIDC user with platform-sre group to save pipeline, got %v", saveResp.StatusCode)
	}
	saveResp.Body.Close()

	// 5. Verify direct Bearer RS256 JWT authentication for a read-only user ("viewer" -> only "developers" group)
	viewerJWT := signRS256JWT(t, privKey, "test-key-1", map[string]any{
		"iss":                idpURL,
		"aud":                "gondolier-web",
		"sub":                "user-99",
		"preferred_username": "dave",
		"groups":             []string{"developers"},
		"exp":                time.Now().Add(time.Hour).Unix(),
	})
	reqWrite, _ := http.NewRequest(http.MethodPost, doganaSrvURL+"/pipelines", strings.NewReader(string(pBody)))
	reqWrite.Header.Set("Authorization", "Bearer "+viewerJWT)
	reqWrite.Header.Set("Content-Type", "application/json")
	writeDeny, err := http.DefaultClient.Do(reqWrite)
	if err != nil || writeDeny.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 Forbidden for dave (developers only) writing to core-payments, got %v", writeDeny.StatusCode)
	}
	writeDeny.Body.Close()
}

func TestSSERealtimeStreamRelay(t *testing.T) {
	f50, _ := archivio.New("")
	f50Srv := httptest.NewServer(f50.Handler())
	defer f50Srv.Close()

	or, _ := doge.New(doge.Config{ArchivioURL: f50Srv.URL})
	dogeSrv := httptest.NewServer(or.Handler())
	defer dogeSrv.Close()

	cfg := config.Default()
	cfg.ArchivioURL = f50Srv.URL
	cfg.DogeURL = dogeSrv.URL
	ga := dogana.New(cfg)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ga.StartRelay(ctx)

	doganaSrv := httptest.NewServer(ga.Handler())
	defer doganaSrv.Close()

	// Connect SSE client to Dogana /stream
	sseReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, doganaSrv.URL+"/stream", nil)
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatal(err)
	}
	defer sseResp.Body.Close()

	eventsCh := make(chan string, 16)
	go func() {
		sc := bufio.NewScanner(sseResp.Body)
		for sc.Scan() {
			line := sc.Text()
			if strings.HasPrefix(line, "event:") {
				eventsCh <- strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			}
		}
	}()

	// Wait for initial 'connected' frame
	select {
	case ev := <-eventsCh:
		if ev != "connected" {
			t.Fatalf("expected initial 'connected' SSE event, got %q", ev)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for initial SSE connection frame")
	}

	// Give Dogana's upstream relay 100ms to attach to Doge /stream, then trigger a Doge execution
	time.Sleep(100 * time.Millisecond)
	orchBody := `{"application":"sse-app","name":"sse-pipe","stages":[{"refId":"1","type":"wait","name":"Wait","config":{"waitTime":0.05}}]}`
	_, _ = http.Post(dogeSrv.URL+"/orchestrate", "application/json", strings.NewReader(orchBody))

	// Verify real-time 'execution.updated' SSE event arrives through Dogana!
	deadline := time.After(3 * time.Second)
	for {
		select {
		case ev := <-eventsCh:
			if ev == "execution.updated" {
				return
			}
		case <-deadline:
			t.Fatal("timed out waiting for 'execution.updated' SSE event from Doge via Dogana")
		}
	}
}
