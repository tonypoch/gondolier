package dogana

import (
	"net/http"
)

func (s *Server) registerBackupRoutes() {
	s.handle("GET /backup/export", RoutePolicy{Kind: PolicyAdmin}, s.handleBackupExport)
	s.handle("POST /backup/restore", RoutePolicy{Kind: PolicyAdmin}, s.handleBackupRestore)
}

func (s *Server) handleBackupExport(w http.ResponseWriter, r *http.Request) {
	s.proxyJSON(w, r, s.archivio, http.MethodGet, "/backup/export")
}

func (s *Server) handleBackupRestore(w http.ResponseWriter, r *http.Request) {
	q := ""
	if r.URL.RawQuery != "" {
		q = "?" + r.URL.RawQuery
	}
	s.proxyJSON(w, r, s.archivio, http.MethodPost, "/backup/restore"+q)
}
