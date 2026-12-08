package dogana

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"gondolier/fondamenta/config"
	"gondolier/fondamenta/httpx"
)

const (
	cookieSession = "gondolier_session"
	cookieState   = "gondolier_oidc_state"
)

type oidcDiscovery struct {
	Issuer                string `json:"issuer"`
	AuthorizationEndpoint string `json:"authorization_endpoint"`
	TokenEndpoint         string `json:"token_endpoint"`
	UserinfoEndpoint      string `json:"userinfo_endpoint"`
	JWKSURI               string `json:"jwks_uri"`
}

type jwkKey struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Alg string `json:"alg"`
	Use string `json:"use"`
	N   string `json:"n"`
	E   string `json:"e"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

type jwksDoc struct {
	Keys []jwkKey `json:"keys"`
}

type sessionPayload struct {
	User   string   `json:"user"`
	Email  string   `json:"email,omitempty"`
	Groups []string `json:"groups,omitempty"`
	Admin  bool     `json:"admin"`
	Exp    int64    `json:"exp"`
}

type oidcProvider struct {
	cfg        config.Config
	httpClient *http.Client

	mu            sync.RWMutex
	discovery     *oidcDiscovery
	jwks          *jwksDoc
	jwksExp       time.Time
	jwksLastFetch time.Time
	revoked       map[string]int64
}

func newOIDCProvider(cfg config.Config) *oidcProvider {
	return &oidcProvider{
		cfg:        cfg,
		httpClient: &http.Client{Timeout: 10 * time.Second},
		revoked:    make(map[string]int64),
	}
}

func (p *oidcProvider) getDiscovery(ctx context.Context) (*oidcDiscovery, error) {
	if strings.EqualFold(p.cfg.OIDCProviderType, "github") {
		authURL := p.cfg.OIDCAuthURL
		if authURL == "" {
			authURL = "https://github.com/login/oauth/authorize"
		}
		tokURL := p.cfg.OIDCTokenURL
		if tokURL == "" {
			tokURL = "https://github.com/login/oauth/access_token"
		}
		uiURL := p.cfg.OIDCUserInfoURL
		if uiURL == "" {
			uiURL = "https://api.github.com/user"
		}
		return &oidcDiscovery{
			Issuer:                "https://github.com",
			AuthorizationEndpoint: authURL,
			TokenEndpoint:         tokURL,
			UserinfoEndpoint:      uiURL,
		}, nil
	}

	p.mu.RLock()
	if p.discovery != nil {
		d := p.discovery
		p.mu.RUnlock()
		return d, nil
	}
	p.mu.RUnlock()

	if p.cfg.OIDCIssuerURL == "" {
		if p.cfg.OIDCAuthURL != "" && p.cfg.OIDCTokenURL != "" {
			d := &oidcDiscovery{
				AuthorizationEndpoint: p.cfg.OIDCAuthURL,
				TokenEndpoint:         p.cfg.OIDCTokenURL,
				UserinfoEndpoint:      p.cfg.OIDCUserInfoURL,
			}
			p.mu.Lock()
			p.discovery = d
			p.mu.Unlock()
			return d, nil
		}
		return nil, fmt.Errorf("oidcIssuerUrl is not configured")
	}

	wellKnown := strings.TrimRight(p.cfg.OIDCIssuerURL, "/") + "/.well-known/openid-configuration"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, wellKnown, nil)
	if err != nil {
		return nil, err
	}
	resp, err := p.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("oidc discovery HTTP %d", resp.StatusCode)
	}
	var doc oidcDiscovery
	if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
		return nil, err
	}
	p.mu.Lock()
	p.discovery = &doc
	p.mu.Unlock()
	return &doc, nil
}

func (p *oidcProvider) getJWKS(ctx context.Context, jwksURI string, forceRefresh bool) (*jwksDoc, error) {
	now := time.Now()
	p.mu.RLock()
	if p.jwks != nil && now.Before(p.jwksExp) && (!forceRefresh || now.Sub(p.jwksLastFetch) < 5*time.Second) {
		j := p.jwks
		p.mu.RUnlock()
		return j, nil
	}
	p.mu.RUnlock()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, jwksURI, nil)
	if err != nil {
		return nil, err
	}
	resp, err := p.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("jwks fetch HTTP %d", resp.StatusCode)
	}
	var doc jwksDoc
	if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
		return nil, err
	}
	p.mu.Lock()
	p.jwks = &doc
	p.jwksLastFetch = time.Now()
	p.jwksExp = p.jwksLastFetch.Add(5 * time.Minute)
	p.mu.Unlock()
	return &doc, nil
}

// verifyIDToken verifies RS256, ES256, or HS256 JWTs and validates standard OIDC claims (iss, aud, exp).
func (p *oidcProvider) verifyIDToken(ctx context.Context, rawJWT string) (map[string]any, error) {
	parts := strings.Split(rawJWT, ".")
	if len(parts) != 3 {
		return nil, fmt.Errorf("invalid JWT format")
	}
	hdrBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, fmt.Errorf("decode JWT header: %w", err)
	}
	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, fmt.Errorf("decode JWT payload: %w", err)
	}
	sigBytes, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return nil, fmt.Errorf("decode JWT signature: %w", err)
	}

	var hdr struct {
		Alg string `json:"alg"`
		Kid string `json:"kid"`
	}
	if err := json.Unmarshal(hdrBytes, &hdr); err != nil {
		return nil, err
	}

	signingInput := []byte(parts[0] + "." + parts[1])

	switch hdr.Alg {
	case "HS256":
		if p.cfg.OIDCClientSecret == "" {
			return nil, fmt.Errorf("HS256 requires oidcClientSecret")
		}
		mac := hmac.New(sha256.New, []byte(p.cfg.OIDCClientSecret))
		mac.Write(signingInput)
		if !hmac.Equal(sigBytes, mac.Sum(nil)) {
			return nil, fmt.Errorf("invalid HS256 JWT signature")
		}

	case "RS256", "ES256":
		disc, err := p.getDiscovery(ctx)
		if err != nil || disc.JWKSURI == "" {
			return nil, fmt.Errorf("JWKS URI unavailable for %s verification", hdr.Alg)
		}
		jwks, err := p.getJWKS(ctx, disc.JWKSURI, false)
		if err != nil {
			return nil, err
		}
		key, ok := selectJWK(jwks.Keys, hdr.Kid, hdr.Alg)
		if !ok {
			// Handle IdP signing key rotation by forcing a rate-limited JWKS refresh once.
			if refreshed, rerr := p.getJWKS(ctx, disc.JWKSURI, true); rerr == nil {
				key, ok = selectJWK(refreshed.Keys, hdr.Kid, hdr.Alg)
			}
		}
		if !ok {
			return nil, fmt.Errorf("matching JWK kid=%q not found", hdr.Kid)
		}
		if hdr.Alg == "RS256" {
			if err := verifyRS256(key, signingInput, sigBytes); err != nil {
				return nil, err
			}
		} else {
			if err := verifyES256(key, signingInput, sigBytes); err != nil {
				return nil, err
			}
		}

	default:
		return nil, fmt.Errorf("unsupported JWT alg %q", hdr.Alg)
	}

	var claims map[string]any
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		return nil, err
	}

	now := time.Now().Unix()
	expF, hasExp := claims["exp"].(float64)
	if !hasExp {
		return nil, fmt.Errorf("JWT missing required exp claim")
	}
	if int64(expF) < now {
		return nil, fmt.Errorf("JWT expired")
	}
	if p.cfg.OIDCIssuerURL != "" {
		if iss, _ := claims["iss"].(string); iss != "" && strings.TrimRight(iss, "/") != strings.TrimRight(p.cfg.OIDCIssuerURL, "/") {
			return nil, fmt.Errorf("JWT issuer mismatch: %s", iss)
		}
	}
	if p.cfg.OIDCClientID != "" {
		if !audMatches(claims["aud"], p.cfg.OIDCClientID) {
			return nil, fmt.Errorf("JWT audience mismatch")
		}
	}
	return claims, nil
}

func selectJWK(keys []jwkKey, kid, alg string) (jwkKey, bool) {
	for _, k := range keys {
		if kid != "" && k.Kid == kid {
			return k, true
		}
	}
	for _, k := range keys {
		if (alg == "RS256" && k.Kty == "RSA") || (alg == "ES256" && k.Kty == "EC") {
			return k, true
		}
	}
	return jwkKey{}, false
}

func verifyRS256(k jwkKey, signingInput, sig []byte) error {
	nb, err := base64.RawURLEncoding.DecodeString(k.N)
	if err != nil {
		return err
	}
	eb, err := base64.RawURLEncoding.DecodeString(k.E)
	if err != nil {
		return err
	}
	eInt := 0
	for _, b := range eb {
		eInt = (eInt << 8) | int(b)
	}
	pub := &rsa.PublicKey{
		N: new(big.Int).SetBytes(nb),
		E: eInt,
	}
	digest := sha256.Sum256(signingInput)
	return rsa.VerifyPKCS1v15(pub, crypto.SHA256, digest[:], sig)
}

func verifyES256(k jwkKey, signingInput, sig []byte) error {
	if len(sig) != 64 {
		return fmt.Errorf("invalid ES256 signature length")
	}
	xb, err := base64.RawURLEncoding.DecodeString(k.X)
	if err != nil {
		return err
	}
	yb, err := base64.RawURLEncoding.DecodeString(k.Y)
	if err != nil {
		return err
	}
	pub := &ecdsa.PublicKey{
		Curve: elliptic.P256(),
		X:     new(big.Int).SetBytes(xb),
		Y:     new(big.Int).SetBytes(yb),
	}
	digest := sha256.Sum256(signingInput)
	rInt := new(big.Int).SetBytes(sig[:32])
	sInt := new(big.Int).SetBytes(sig[32:])
	if !ecdsa.Verify(pub, digest[:], rInt, sInt) {
		return fmt.Errorf("invalid ES256 signature")
	}
	return nil
}

func audMatches(aud any, want string) bool {
	if aud == nil {
		return true
	}
	switch x := aud.(type) {
	case string:
		return x == want
	case []any:
		for _, it := range x {
			if s, ok := it.(string); ok && s == want {
				return true
			}
		}
	}
	return false
}

func extractIdentityAndGroups(claims map[string]any, groupsClaim string) (user string, email string, groups []string) {
	email, _ = claims["email"].(string)
	for _, k := range []string{"preferred_username", "email", "login", "sub"} {
		if v, ok := claims[k].(string); ok && strings.TrimSpace(v) != "" {
			user = strings.TrimSpace(v)
			break
		}
	}
	if user == "" {
		user = "oidc-user"
	}

	seen := map[string]bool{}
	addGroup := func(g string) {
		g = strings.TrimPrefix(strings.TrimSpace(g), "/")
		if g != "" && !seen[g] {
			seen[g] = true
			groups = append(groups, g)
		}
	}

	for _, claimKey := range []string{groupsClaim, "groups", "roles"} {
		if claimKey == "" {
			continue
		}
		if arr, ok := claims[claimKey].([]any); ok {
			for _, v := range arr {
				if s, ok := v.(string); ok {
					addGroup(s)
				}
			}
		} else if s, ok := claims[claimKey].(string); ok {
			for _, p := range strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == ' ' }) {
				addGroup(p)
			}
		}
	}
	// Keycloak realm_access.roles support
	if ra, ok := claims["realm_access"].(map[string]any); ok {
		if arr, ok := ra["roles"].([]any); ok {
			for _, v := range arr {
				if s, ok := v.(string); ok {
					addGroup(s)
				}
			}
		}
	}
	return user, email, groups
}

// signSession creates an HMAC-SHA256 signed token for browser sessions.
func (p *oidcProvider) signSession(sp sessionPayload) (string, error) {
	raw, err := json.Marshal(sp)
	if err != nil {
		return "", err
	}
	b64 := base64.RawURLEncoding.EncodeToString(raw)
	mac := hmac.New(sha256.New, []byte(p.cfg.SessionSecret))
	mac.Write([]byte(b64))
	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return b64 + "." + sig, nil
}

func (p *oidcProvider) revokeSession(tok string, exp int64) {
	if tok == "" {
		return
	}
	now := time.Now().Unix()
	p.mu.Lock()
	if p.revoked == nil {
		p.revoked = make(map[string]int64)
	}
	for k, v := range p.revoked {
		if v < now {
			delete(p.revoked, k)
		}
	}
	p.revoked[tok] = exp
	p.mu.Unlock()
}

func (p *oidcProvider) isSessionRevoked(tok string) bool {
	p.mu.RLock()
	exp, ok := p.revoked[tok]
	p.mu.RUnlock()
	return ok && exp >= time.Now().Unix()
}

func (p *oidcProvider) verifySession(tok string) (sessionPayload, error) {
	if p.isSessionRevoked(tok) {
		return sessionPayload{}, fmt.Errorf("session revoked")
	}
	parts := strings.Split(tok, ".")
	if len(parts) != 2 {
		return sessionPayload{}, fmt.Errorf("malformed session token")
	}
	mac := hmac.New(sha256.New, []byte(p.cfg.SessionSecret))
	mac.Write([]byte(parts[0]))
	expectedSig, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil || !hmac.Equal(expectedSig, mac.Sum(nil)) {
		return sessionPayload{}, fmt.Errorf("invalid session signature")
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return sessionPayload{}, err
	}
	var sp sessionPayload
	if err := json.Unmarshal(raw, &sp); err != nil {
		return sessionPayload{}, err
	}
	if sp.Exp < time.Now().Unix() {
		return sessionPayload{}, fmt.Errorf("session expired")
	}
	return sp, nil
}

func randomURLSafe(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return base64.RawURLEncoding.EncodeToString(b)
}

func pkceS256Challenge(verifier string) string {
	sum := sha256.Sum256([]byte(verifier))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// --- Dogana HTTP Handlers for OIDC / OAuth2 ---

func (s *Server) handleOIDCConfig(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"enabled":      s.cfg.OIDCEnabled,
		"providerType": s.cfg.OIDCProviderType,
		"issuerUrl":    s.cfg.OIDCIssuerURL,
		"loginUrl":     "/auth/oidc/login",
		"logoutUrl":    "/auth/logout",
	})
}

func (s *Server) handleOIDCLogin(w http.ResponseWriter, r *http.Request) {
	if !s.cfg.OIDCEnabled {
		httpx.WriteError(w, http.StatusBadRequest, "OIDC is not enabled")
		return
	}
	disc, err := s.oidc.getDiscovery(r.Context())
	if err != nil {
		httpx.WriteError(w, http.StatusBadGateway, "OIDC discovery failed: "+err.Error())
		return
	}

	state := randomURLSafe(18)
	verifier := randomURLSafe(32)
	stateCookieVal, _ := s.oidc.signSession(sessionPayload{
		User:  state,
		Email: verifier,
		Exp:   time.Now().Add(10 * time.Minute).Unix(),
	})
	secureCookie := httpx.IsHTTPS(r) || (s.cfg.TLSCertFile != "" && s.cfg.TLSKeyFile != "")
	http.SetCookie(w, &http.Cookie{
		Name:     cookieState,
		Value:    stateCookieVal,
		Path:     "/",
		HttpOnly: true,
		Secure:   secureCookie,
		SameSite: http.SameSiteLaxMode,
	})

	redirectURI := s.resolveRedirectURI(r)
	scopes := s.cfg.OIDCScopes
	if strings.EqualFold(s.cfg.OIDCProviderType, "github") && scopes == "openid profile email groups" {
		scopes = "read:user user:email read:org"
	}

	q := url.Values{
		"response_type":         {"code"},
		"client_id":             {s.cfg.OIDCClientID},
		"redirect_uri":          {redirectURI},
		"scope":                 {scopes},
		"state":                 {state},
		"code_challenge":        {pkceS256Challenge(verifier)},
		"code_challenge_method": {"S256"},
	}
	http.Redirect(w, r, disc.AuthorizationEndpoint+"?"+q.Encode(), http.StatusFound)
}

func (s *Server) handleOIDCCallback(w http.ResponseWriter, r *http.Request) {
	if !s.cfg.OIDCEnabled {
		httpx.WriteError(w, http.StatusBadRequest, "OIDC is not enabled")
		return
	}
	code := r.URL.Query().Get("code")
	state := r.URL.Query().Get("state")
	if code == "" || state == "" {
		httpx.WriteError(w, http.StatusBadRequest, "missing code or state")
		return
	}

	stCookie, err := r.Cookie(cookieState)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "missing OIDC state cookie")
		return
	}
	stPayload, err := s.oidc.verifySession(stCookie.Value)
	if err != nil || stPayload.User != state {
		httpx.WriteError(w, http.StatusBadRequest, "invalid OIDC state")
		return
	}

	disc, err := s.oidc.getDiscovery(r.Context())
	if err != nil {
		httpx.WriteError(w, http.StatusBadGateway, err.Error())
		return
	}

	form := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code},
		"redirect_uri":  {s.resolveRedirectURI(r)},
		"client_id":     {s.cfg.OIDCClientID},
		"code_verifier": {stPayload.Email},
	}
	if s.cfg.OIDCClientSecret != "" {
		form.Set("client_secret", s.cfg.OIDCClientSecret)
	}

	tokReq, err := http.NewRequestWithContext(r.Context(), http.MethodPost, disc.TokenEndpoint, strings.NewReader(form.Encode()))
	if err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	tokReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	tokReq.Header.Set("Accept", "application/json")

	tokResp, err := s.oidc.httpClient.Do(tokReq)
	if err != nil {
		httpx.WriteError(w, http.StatusBadGateway, "token exchange failed: "+err.Error())
		return
	}
	defer tokResp.Body.Close()
	rawTok, _ := io.ReadAll(io.LimitReader(tokResp.Body, 1<<20))
	if tokResp.StatusCode >= 400 {
		httpx.WriteError(w, http.StatusBadGateway, "token endpoint error: "+string(rawTok))
		return
	}

	var tokData struct {
		AccessToken string `json:"access_token"`
		IDToken     string `json:"id_token"`
	}
	if err := json.Unmarshal(rawTok, &tokData); err != nil {
		httpx.WriteError(w, http.StatusBadGateway, "decode token response: "+err.Error())
		return
	}

	var claims map[string]any
	if tokData.IDToken != "" {
		claims, err = s.oidc.verifyIDToken(r.Context(), tokData.IDToken)
		if err != nil {
			httpx.WriteError(w, http.StatusUnauthorized, "id_token verification failed: "+err.Error())
			return
		}
	} else if disc.UserinfoEndpoint != "" && tokData.AccessToken != "" {
		claims, err = s.fetchUserInfoClaims(r.Context(), disc.UserinfoEndpoint, tokData.AccessToken)
		if err != nil {
			httpx.WriteError(w, http.StatusUnauthorized, "userinfo fetch failed: "+err.Error())
			return
		}
	} else {
		httpx.WriteError(w, http.StatusUnauthorized, "no id_token or userinfo available")
		return
	}

	user, email, groups := extractIdentityAndGroups(claims, s.cfg.OIDCGroupsClaim)
	isAdmin := s.cfg.OIDCAdminGroup != "" && slices.Contains(groups, s.cfg.OIDCAdminGroup)

	// Automatically sync mapped OIDC groups into Consiglio RBAC roles!
	s.syncOIDCUserToConsiglio(r.Context(), user, groups, isAdmin)

	sessToken, err := s.oidc.signSession(sessionPayload{
		User:   user,
		Email:  email,
		Groups: groups,
		Admin:  isAdmin,
		Exp:    time.Now().Add(12 * time.Hour).Unix(),
	})
	if err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}

	secureCookie := httpx.IsHTTPS(r) || (s.cfg.TLSCertFile != "" && s.cfg.TLSKeyFile != "")
	csrfToken := randomURLSafe(24)
	http.SetCookie(w, &http.Cookie{Name: cookieState, Value: "", Path: "/", HttpOnly: true, Secure: secureCookie, MaxAge: -1})
	http.SetCookie(w, &http.Cookie{
		Name:     cookieSession,
		Value:    sessToken,
		Path:     "/",
		HttpOnly: true,
		Secure:   secureCookie,
		SameSite: http.SameSiteLaxMode,
	})
	http.SetCookie(w, &http.Cookie{
		Name:     cookieCSRF,
		Value:    csrfToken,
		Path:     "/",
		HttpOnly: false,
		Secure:   secureCookie,
		SameSite: http.SameSiteLaxMode,
	})

	r.Header.Set(httpx.HeaderUser, user)
	s.recordAudit(r, groups, "GET /auth/oidc/callback", user, http.StatusOK, "login")

	// If invoked via browser UI, redirect to root; if requested with Accept: application/json, return JSON.
	if strings.Contains(r.Header.Get("Accept"), "application/json") {
		httpx.WriteJSON(w, http.StatusOK, map[string]any{
			"authenticated": true,
			"username":      user,
			"email":         email,
			"roles":         groups,
			"admin":         isAdmin,
		})
		return
	}
	http.Redirect(w, r, "/", http.StatusFound)
}

func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) {
	secureCookie := httpx.IsHTTPS(r) || (s.cfg.TLSCertFile != "" && s.cfg.TLSKeyFile != "")
	if c, err := r.Cookie(cookieSession); err == nil && c.Value != "" {
		if sp, verr := s.oidc.verifySession(c.Value); verr == nil {
			s.oidc.revokeSession(c.Value, sp.Exp)
		}
	}
	s.recordAudit(r, nil, "POST /auth/logout", httpx.UserFromRequest(r), http.StatusOK, "logout")
	http.SetCookie(w, &http.Cookie{
		Name:     cookieSession,
		Value:    "",
		Path:     "/",
		HttpOnly: true,
		Secure:   secureCookie,
		SameSite: http.SameSiteLaxMode,
		MaxAge:   -1,
	})
	http.SetCookie(w, &http.Cookie{
		Name:     cookieCSRF,
		Value:    "",
		Path:     "/",
		HttpOnly: false,
		Secure:   secureCookie,
		SameSite: http.SameSiteLaxMode,
		MaxAge:   -1,
	})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"loggedOut": true})
}

func (s *Server) fetchUserInfoClaims(ctx context.Context, endpoint, accessToken string) (map[string]any, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+accessToken)
	req.Header.Set("Accept", "application/json")
	resp, err := s.oidc.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("userinfo returned HTTP %d", resp.StatusCode)
	}
	var claims map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&claims); err != nil {
		return nil, err
	}

	// For GitHub OAuth2, also fetch organization memberships as Consiglio roles!
	if strings.EqualFold(s.cfg.OIDCProviderType, "github") {
		orgReq, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(endpoint, "/user")+"/user/orgs", nil)
		if err == nil {
			orgReq.Header.Set("Authorization", "Bearer "+accessToken)
			orgReq.Header.Set("Accept", "application/json")
			if orgResp, err := s.oidc.httpClient.Do(orgReq); err == nil {
				var orgs []struct {
					Login string `json:"login"`
				}
				_ = json.NewDecoder(orgResp.Body).Decode(&orgs)
				orgResp.Body.Close()
				var groups []any
				for _, o := range orgs {
					if o.Login != "" {
						groups = append(groups, o.Login)
					}
				}
				if len(groups) > 0 {
					claims["groups"] = groups
				}
			}
		}
	}
	return claims, nil
}

func (s *Server) syncOIDCUserToConsiglio(ctx context.Context, user string, groups []string, admin bool) {
	if s.consiglio.BaseURL == "" {
		return
	}
	roles := groups
	if len(roles) == 0 {
		roles = []string{"developers"}
	}
	_ = s.consiglio.DoJSON(ctx, http.MethodPut, "/roles/"+url.PathEscape(user), map[string]any{
		"user":  user,
		"admin": admin,
		"roles": roles,
	}, nil)
}

func (s *Server) resolveRedirectURI(r *http.Request) string {
	if s.cfg.OIDCRedirectURL != "" {
		return s.cfg.OIDCRedirectURL
	}
	scheme := "http"
	if r.TLS != nil || r.Header.Get("X-Forwarded-Proto") == "https" {
		scheme = "https"
	}
	return fmt.Sprintf("%s://%s/auth/oidc/callback", scheme, r.Host)
}
