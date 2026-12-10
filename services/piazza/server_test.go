package piazza

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPiazzaServesNewUIElementsAndProxiesAPI(t *testing.T) {
	doganaMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/notifications/test" && r.Method == http.MethodPost {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"SENT"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer doganaMock.Close()

	srv, err := New(doganaMock.URL)
	if err != nil {
		t.Fatalf("new piazza: %v", err)
	}

	// Verify index.html enforces strict CSP (no unsafe-inline scripts, external /app.js)
	// and serves all expected UI elements across index.html + /app.js.
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	w := httptest.NewRecorder()
	srv.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("GET / status=%d", w.Code)
	}
	csp := w.Header().Get("Content-Security-Policy")
	if !strings.Contains(csp, "script-src 'self';") || strings.Contains(csp, "script-src 'self' 'unsafe-inline'") {
		t.Fatalf("expected strict script-src 'self' CSP without unsafe-inline, got %q", csp)
	}
	html := w.Body.String()
	if strings.Contains(html, " onclick=") || strings.Contains(html, " onchange=") || strings.Contains(html, " oninput=") {
		t.Fatalf("index.html must not contain inline on*= event handlers under strict CSP")
	}
	if !strings.Contains(html, `<script src="/app.js" defer></script>`) {
		t.Fatalf("index.html must load external /app.js")
	}

	jsReq := httptest.NewRequest(http.MethodGet, "/app.js", nil)
	jsW := httptest.NewRecorder()
	srv.Handler().ServeHTTP(jsW, jsReq)
	if jsW.Code != http.StatusOK || !strings.Contains(jsW.Header().Get("Content-Type"), "javascript") {
		t.Fatalf("GET /app.js status=%d ct=%q", jsW.Code, jsW.Header().Get("Content-Type"))
	}
	combined := html + "\n" + jsW.Body.String()
	requiredTokens := []string{
		"gdl-dag-svg",
		"gdl-stage-logs",
		"gdlLogLevelFilter",
		"gdlLogAutoScroll",
		"gdlHistoryPanel",
		"gdlHistoryDiffContainer",
		"gdlRestoreRevBtn",
		"tabBtnNotifications",
		"notificationsStageEditor",
		"gdlNewNotifType",
		"sendTestNotification",
		"computeLineDiff",
		"stage.log",
		"pbRollbackOnFailure",
		"pbExpectedArtifactsList",
		"addExpectedArtifact",
		"gdlDeployStrategySelect",
		"gdlTrafficMgmtToggle",
		"gdl-rolled-back-badge",
		"view-templates",
		"gdlTemplatesPanel",
		"gdlReposPanel",
		"gdlPlanTemplateBtn",
		"gdlAuditPanel",
		"gdlAuditVerifyBadge",
		"verifyAuditChain",
		"gdlAccountsPanel",
		"saveClusterAccount",
		"deleteClusterAccount",
		"syncKubernetesAccounts",
		"gdlGatewayPanel",
		"applyTrafficSplit",
		"onTrafficSplitSlider",
		"trafficSplit",
		"loadAuditLog",
		"gondolier_csrf",
		"GDL_UI_ACTIONS",
	}
	for _, tok := range requiredTokens {
		if !strings.Contains(combined, tok) {
			t.Errorf("Piazza UI assets missing expected token %q", tok)
		}
	}

	// Verify /api/notifications/test proxies to dogana /notifications/test.
	req2 := httptest.NewRequest(http.MethodPost, "/api/notifications/test", strings.NewReader(`{"type":"slack"}`))
	w2 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(w2, req2)
	if w2.Code != http.StatusOK || !strings.Contains(w2.Body.String(), "SENT") {
		t.Fatalf("POST /api/notifications/test status=%d body=%s", w2.Code, w2.Body.String())
	}
}
