package httpx

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSecurityHeadersAndHSTS(t *testing.T) {
	h := Wrap("dogana", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		WriteJSON(w, http.StatusOK, map[string]string{"ok": "true"})
	}))

	// Plain HTTP: no HSTS
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/version", nil)
	h.ServeHTTP(rec, req)

	if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Errorf("X-Content-Type-Options = %q, want nosniff", got)
	}
	if got := rec.Header().Get("X-Frame-Options"); got != "DENY" {
		t.Errorf("X-Frame-Options = %q, want DENY", got)
	}
	if got := rec.Header().Get("Referrer-Policy"); got != "strict-origin-when-cross-origin" {
		t.Errorf("Referrer-Policy = %q", got)
	}
	if got := rec.Header().Get("Content-Security-Policy"); !strings.Contains(got, "frame-ancestors 'none'") {
		t.Errorf("CSP missing frame-ancestors 'none': %q", got)
	}
	if got := rec.Header().Get("Strict-Transport-Security"); got != "" {
		t.Errorf("expected no HSTS over plain HTTP, got %q", got)
	}

	// HTTPS: HSTS must be present
	recTLS := httptest.NewRecorder()
	reqTLS := httptest.NewRequest(http.MethodGet, "/version", nil)
	reqTLS.TLS = &tls.ConnectionState{}
	h.ServeHTTP(recTLS, reqTLS)
	if got := recTLS.Header().Get("Strict-Transport-Security"); !strings.Contains(got, "max-age=") {
		t.Errorf("expected HSTS header over TLS, got %q", got)
	}

	// Piazza CSP allows self + inline script for single-page UI
	piazzaH := Wrap("piazza", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	recP := httptest.NewRecorder()
	piazzaH.ServeHTTP(recP, httptest.NewRequest(http.MethodGet, "/", nil))
	if got := recP.Header().Get("Content-Security-Policy"); !strings.Contains(got, "default-src 'self'") {
		t.Errorf("expected Piazza CSP with default-src 'self', got %q", got)
	}
}

func TestCORSRestriction(t *testing.T) {
	h := Wrap("dogana", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	// 1. Default (empty env): cross-origin request gets no ACAO and OPTIONS is rejected.
	t.Setenv("GONDOLIER_CORS_ALLOWED_ORIGINS", "")
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/applications", nil)
	req.Header.Set("Origin", "https://evil.example")
	h.ServeHTTP(rec, req)
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Errorf("expected empty ACAO for disallowed origin, got %q", got)
	}

	recOpt := httptest.NewRecorder()
	reqOpt := httptest.NewRequest(http.MethodOptions, "/applications", nil)
	reqOpt.Header.Set("Origin", "https://evil.example")
	h.ServeHTTP(recOpt, reqOpt)
	if recOpt.Code != http.StatusForbidden {
		t.Errorf("expected 403 on disallowed preflight, got %d", recOpt.Code)
	}

	// 2. Explicit allowed origin: exact echo + Allow-Credentials
	t.Setenv("GONDOLIER_CORS_ALLOWED_ORIGINS", "https://cd.example.com,https://ui.example.com")
	recOK := httptest.NewRecorder()
	reqOK := httptest.NewRequest(http.MethodGet, "/applications", nil)
	reqOK.Header.Set("Origin", "https://cd.example.com")
	h.ServeHTTP(recOK, reqOK)
	if got := recOK.Header().Get("Access-Control-Allow-Origin"); got != "https://cd.example.com" {
		t.Errorf("expected ACAO https://cd.example.com, got %q", got)
	}
	if got := recOK.Header().Get("Access-Control-Allow-Credentials"); got != "true" {
		t.Errorf("expected ACAC true for explicit origin, got %q", got)
	}

	// 3. Wildcard '*': never emit Allow-Credentials
	t.Setenv("GONDOLIER_CORS_ALLOWED_ORIGINS", "*")
	recWild := httptest.NewRecorder()
	reqWild := httptest.NewRequest(http.MethodGet, "/applications", nil)
	reqWild.Header.Set("Origin", "https://any.example.com")
	h.ServeHTTP(recWild, reqWild)
	if got := recWild.Header().Get("Access-Control-Allow-Origin"); got != "*" {
		t.Errorf("expected ACAO *, got %q", got)
	}
	if got := recWild.Header().Get("Access-Control-Allow-Credentials"); got != "" {
		t.Errorf("must never set Allow-Credentials with wildcard ACAO, got %q", got)
	}
}

func TestPanicRecoveryHidesStackTrace(t *testing.T) {
	h := Wrap("dogana", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("sensitive-internal-secret-value")
	}))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/boom", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}
	body := rec.Body.String()
	if strings.Contains(body, "sensitive-internal-secret-value") || strings.Contains(body, "goroutine") {
		t.Fatalf("panic recovery leaked details to client: %s", body)
	}
}

func TestBodyLimitEnforcement(t *testing.T) {
	t.Setenv("GONDOLIER_MAX_BODY_BYTES", "64")
	h := Wrap("dogana", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var dst map[string]any
		if err := DecodeJSON(r, &dst); err != nil {
			WriteError(w, http.StatusRequestEntityTooLarge, "body too large")
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/submit", strings.NewReader(`{"data":"`+strings.Repeat("x", 200)+`"}`))
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversized body, got %d", rec.Code)
	}
}

func TestRateLimiterTokenBucket(t *testing.T) {
	rl := NewRateLimiter(0.5, 3)
	for i := 0; i < 3; i++ {
		ok, _ := rl.Allow("10.0.0.1")
		if !ok {
			t.Fatalf("expected request %d within burst to be allowed", i+1)
		}
	}
	ok, retry := rl.Allow("10.0.0.1")
	if ok || retry < 1 {
		t.Fatalf("expected 4th request to be rate-limited with retry>=1, got ok=%v retry=%d", ok, retry)
	}
	// Different IP has its own bucket
	if ok2, _ := rl.Allow("10.0.0.2"); !ok2 {
		t.Fatalf("expected separate IP bucket to be allowed")
	}
}
