package dogana

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"gondolier/fondamenta/config"
)

func TestAuditHashChainDetectsTampering(t *testing.T) {
	cfg := config.Default()
	cfg.DataDir = t.TempDir()
	cfg.ConsiglioEnabled = false
	cfg.TrustUserHeader = true
	gw := New(cfg)

	gw.audit.Record(AuditRecord{User: "admin", Method: "POST", Route: "POST /applications", Resource: "payments", Status: 200, Result: "allow"})
	gw.audit.Record(AuditRecord{User: "admin", Method: "POST", Route: "POST /pipelines", Resource: "payments", Status: 200, Result: "allow"})
	gw.audit.Record(AuditRecord{User: "alice", Method: "DELETE", Route: "DELETE /applications/{app}", Resource: "payments", Status: 403, Result: "deny"})

	// 1. Chain verifies cleanly via GET /audit/verify
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/audit/verify", nil)
	req.Header.Set("X-GONDOLIER-USER", "admin")
	gw.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("GET /audit/verify status=%d body=%s", w.Code, w.Body.String())
	}
	var res AuditVerifyResult
	if err := json.Unmarshal(w.Body.Bytes(), &res); err != nil {
		t.Fatal(err)
	}
	if !res.Valid || res.Total != 3 || res.LastSeq != 3 {
		t.Fatalf("expected valid 3-record chain, got %+v", res)
	}

	// 2. Tamper with record #2 in storage -> VerifyChain must fail at seq 2.
	all := gw.audit.store.List()
	for _, r := range all {
		if r.Seq == 2 {
			r.User = "mallory"
			_ = gw.audit.store.PutNoHistory(r.ID, r)
		}
	}
	res2 := gw.audit.VerifyChain()
	if res2.Valid || res2.BrokenAtSeq != 2 {
		t.Fatalf("expected tampered chain to fail at seq 2, got %+v", res2)
	}
}
