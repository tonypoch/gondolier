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

	// Verify index.html serves all new UI features (DAG, stage logs, revision history/diff, notifications tab).
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	w := httptest.NewRecorder()
	srv.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("GET / status=%d", w.Code)
	}
	html := w.Body.String()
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
		"loadAuditLog",
		"gondolier_csrf",
	}
	for _, tok := range requiredTokens {
		if !strings.Contains(html, tok) {
			t.Errorf("index.html missing expected UI token %q", tok)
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
