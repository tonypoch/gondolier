package httpx

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"
)

func TestInternalServiceHMACAuth(t *testing.T) {
	t.Setenv("GONDOLIER_INTERNAL_AUTH_SECRET", "mesh-shared-secret-xyz")

	h := Wrap("archivio", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		WriteJSON(w, http.StatusOK, map[string]bool{"ok": true})
	}))

	// 1. /health is always exempt
	hw := httptest.NewRecorder()
	h.ServeHTTP(hw, httptest.NewRequest(http.MethodGet, "/health", nil))
	if hw.Code != http.StatusOK {
		t.Fatalf("/health should bypass internal auth, got %d", hw.Code)
	}

	// 2. Unsigned direct call to internal service -> 401
	unauthW := httptest.NewRecorder()
	h.ServeHTTP(unauthW, httptest.NewRequest(http.MethodGet, "/pipelines", nil))
	if unauthW.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unsigned internal call, got %d", unauthW.Code)
	}

	// 3. Properly signed call -> 200
	req := httptest.NewRequest(http.MethodGet, "/pipelines", nil)
	req.Header.Set(HeaderUser, "alice")
	SignInternalRequest(req)
	okW := httptest.NewRecorder()
	h.ServeHTTP(okW, req)
	if okW.Code != http.StatusOK {
		t.Fatalf("expected 200 for signed internal call, got %d body=%s", okW.Code, okW.Body.String())
	}

	// 4. Tampering with X-GONDOLIER-USER invalidates signature -> 401
	req.Header.Set(HeaderUser, "admin")
	tamperW := httptest.NewRecorder()
	h.ServeHTTP(tamperW, req)
	if tamperW.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 when user header tampered, got %d", tamperW.Code)
	}

	// 5. Expired timestamp -> 401
	staleReq := httptest.NewRequest(http.MethodGet, "/pipelines", nil)
	oldTS := strconv.FormatInt(time.Now().Add(-5*time.Minute).Unix(), 10)
	staleReq.Header.Set(HeaderInternalTimestamp, oldTS)
	staleReq.Header.Set(HeaderInternalSig, "sha256="+computeInternalSig("mesh-shared-secret-xyz", "GET", "/pipelines", oldTS, ""))
	staleW := httptest.NewRecorder()
	h.ServeHTTP(staleW, staleReq)
	if staleW.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for stale timestamp, got %d", staleW.Code)
	}

	// 6. Edge service (dogana) does not require internal HMAC
	doganaH := Wrap("dogana", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		WriteJSON(w, http.StatusOK, map[string]bool{"edge": true})
	}))
	edgeW := httptest.NewRecorder()
	doganaH.ServeHTTP(edgeW, httptest.NewRequest(http.MethodGet, "/applications", nil))
	if edgeW.Code != http.StatusOK {
		t.Fatalf("edge service dogana should not require internal HMAC, got %d", edgeW.Code)
	}
}
