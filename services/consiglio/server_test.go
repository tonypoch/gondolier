package consiglio

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"gondolier/fondamenta/model"
)

func TestConsiglioRoleMatrixAndSync(t *testing.T) {
	archivioSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v2/applications" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]model.Application{
				{
					Name: "payments",
					Permissions: map[model.Authorization][]string{
						model.AuthRead:    {"devs", "viewers"},
						model.AuthWrite:   {"devs"},
						model.AuthExecute: {"devs"},
					},
				},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer archivioSrv.Close()

	vaporettoSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/credentials" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]model.Account{
				{
					Name: "prod-k8s",
					Permissions: map[model.Authorization][]string{
						model.AuthRead:  {"devs"},
						model.AuthWrite: {"ops"},
					},
				},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer vaporettoSrv.Close()

	t.Setenv("GONDOLIER_ANONYMOUS_ROLE", "none")
	srv, err := New("", archivioSrv.URL, vaporettoSrv.URL)
	if err != nil {
		t.Fatal(err)
	}
	h := srv.Handler()

	// Sync apps & accounts from Archivio/Vaporetto.
	syncW := httptest.NewRecorder()
	h.ServeHTTP(syncW, httptest.NewRequest(http.MethodPost, "/roles/sync", nil))
	if syncW.Code != http.StatusOK {
		t.Fatalf("POST /roles/sync status=%d", syncW.Code)
	}

	// Assign viewer role to bob.
	body, _ := json.Marshal(UserRoleMapping{Roles: []string{"viewers"}})
	putW := httptest.NewRecorder()
	h.ServeHTTP(putW, httptest.NewRequest(http.MethodPut, "/roles/bob", bytes.NewReader(body)))
	if putW.Code != http.StatusOK {
		t.Fatalf("PUT /roles/bob status=%d", putW.Code)
	}

	// bob can READ payments, cannot WRITE payments, cannot WRITE prod-k8s.
	for _, tc := range []struct {
		path string
		want int
	}{
		{"/authorize/bob/applications/payments/READ", http.StatusOK},
		{"/authorize/bob/applications/payments/WRITE", http.StatusForbidden},
		{"/authorize/admin/applications/payments/WRITE", http.StatusOK},
		{"/authorize/bob/accounts/prod-k8s/WRITE", http.StatusForbidden},
		{"/authorize/admin/accounts/prod-k8s/WRITE", http.StatusOK},
		{"/authorize/anonymous/applications/payments/READ", http.StatusForbidden},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if w.Code != tc.want {
			t.Fatalf("GET %s status=%d want=%d body=%s", tc.path, w.Code, tc.want, w.Body.String())
		}
	}
}
