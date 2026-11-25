package consiglio

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"gondolier/fondamenta/client"
	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
	"gondolier/fondamenta/storage"
)

// UserRoleMapping stores a user's assigned RBAC roles.
type UserRoleMapping struct {
	User  string   `json:"user"`
	Admin bool     `json:"admin"`
	Roles []string `json:"roles"`
}

// Server implements the Consiglio RBAC authorization service.
type Server struct {
	startedAt time.Time
	archivio  *client.Client
	vaporetto *client.Client
	userRoles *storage.Store[UserRoleMapping]

	mu       sync.RWMutex
	apps     map[string]model.Application
	accounts map[string]model.Account
	mux      *http.ServeMux
}

// New creates a new Consiglio authorization service.
func New(dataDir, archivioURL, vaporettoURL string) (*Server, error) {
	dir := ""
	if dataDir != "" {
		dir = filepath.Join(dataDir, "consiglio")
	}
	ur, err := storage.New[UserRoleMapping](dir, "user_roles.json")
	if err != nil {
		return nil, err
	}

	// Ensure default admin and anonymous mappings exist.
	if _, ok := ur.Get("admin"); !ok {
		_ = ur.PutNoHistory("admin", UserRoleMapping{User: "admin", Admin: true, Roles: []string{"admin", "developers", "ops"}})
	}
	if _, ok := ur.Get("anonymous"); !ok {
		anon := defaultAnonymousMapping(os.Getenv("GONDOLIER_ANONYMOUS_ROLE"))
		_ = ur.PutNoHistory("anonymous", anon)
	}

	s := &Server{
		startedAt: time.Now(),
		archivio:  client.New(archivioURL),
		vaporetto: client.New(vaporettoURL),
		userRoles: ur,
		apps:      make(map[string]model.Application),
		accounts:  make(map[string]model.Account),
		mux:       http.NewServeMux(),
	}
	s.routes()
	return s, nil
}

// Handler returns the HTTP handler for Consiglio.
func (s *Server) Handler() http.Handler {
	return httpx.Wrap("consiglio", s.mux)
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /health", s.handleHealth)
	s.mux.HandleFunc("GET /roles", s.handleListRoles)
	s.mux.HandleFunc("PUT /roles/{user}", s.handleSetUserRoles)
	s.mux.HandleFunc("DELETE /roles/{user}", s.handleDeleteUserRoles)
	s.mux.HandleFunc("POST /roles/sync", s.handleSync)
	s.mux.HandleFunc("GET /authorize/{user}", s.handleAuthorizeUser)
	s.mux.HandleFunc("GET /authorize/{user}/applications/{app}/{auth}", s.handleCheckAppAuth)
	s.mux.HandleFunc("GET /authorize/{user}/accounts/{account}/{auth}", s.handleCheckAccountAuth)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, httpx.HealthResponse{
		Service: "consiglio",
		Status:  "UP",
		Version: "1.0.0",
		Uptime:  time.Since(s.startedAt).Round(time.Second).String(),
	})
}

func (s *Server) handleListRoles(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, s.userRoles.List())
}

func (s *Server) handleSetUserRoles(w http.ResponseWriter, r *http.Request) {
	user := r.PathValue("user")
	var req UserRoleMapping
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	req.User = user
	if err := s.userRoles.PutNoHistory(user, req); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusOK, req)
}

func (s *Server) handleDeleteUserRoles(w http.ResponseWriter, r *http.Request) {
	_ = s.userRoles.Delete(r.PathValue("user"))
	w.WriteHeader(http.StatusNoContent)
}

// Sync refreshes application & account permission definitions from Archivio and Vaporetto.
func (s *Server) Sync(ctx context.Context) error {
	var apps []model.Application
	if s.archivio.BaseURL != "" {
		_ = s.archivio.DoJSON(ctx, http.MethodGet, "/v2/applications", nil, &apps)
	}
	var accounts []model.Account
	if s.vaporetto.BaseURL != "" {
		_ = s.vaporetto.DoJSON(ctx, http.MethodGet, "/credentials", nil, &accounts)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.apps = make(map[string]model.Application, len(apps))
	for _, a := range apps {
		s.apps[strings.ToLower(a.Name)] = a
	}
	s.accounts = make(map[string]model.Account, len(accounts))
	for _, acc := range accounts {
		s.accounts[acc.Name] = acc
	}
	return nil
}

func (s *Server) handleSync(w http.ResponseWriter, r *http.Request) {
	_ = s.Sync(r.Context())
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"status": "synced",
		"users":  s.userRoles.Count(),
	})
}

func (s *Server) resolvePermission(ctx context.Context, user string) model.UserPermission {
	_ = s.Sync(ctx)
	mapping, ok := s.userRoles.Get(user)
	if !ok {
		mapping = UserRoleMapping{User: user, Roles: []string{}}
	}

	roles := make([]model.Role, 0, len(mapping.Roles))
	for _, r := range mapping.Roles {
		roles = append(roles, model.Role{Name: r, Source: "FILE"})
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	appPerms := make([]model.ApplicationPerm, 0, len(s.apps))
	for _, app := range s.apps {
		auths := evaluatePermissions(mapping, app.Permissions)
		if len(auths) > 0 {
			appPerms = append(appPerms, model.ApplicationPerm{
				Name:           app.Name,
				Authorizations: auths,
			})
		}
	}

	accPerms := make([]model.AccountPerm, 0, len(s.accounts))
	for _, acc := range s.accounts {
		auths := evaluatePermissions(mapping, acc.Permissions)
		if len(auths) > 0 {
			accPerms = append(accPerms, model.AccountPerm{
				Name:           acc.Name,
				Authorizations: auths,
			})
		}
	}

	return model.UserPermission{
		Name:         user,
		Admin:        mapping.Admin,
		Roles:        roles,
		Accounts:     accPerms,
		Applications: appPerms,
	}
}

func evaluatePermissions(u UserRoleMapping, perms model.Permissions) []model.Authorization {
	all := []model.Authorization{model.AuthRead, model.AuthWrite, model.AuthExecute}
	if u.Admin || len(perms) == 0 {
		// Unrestricted resources are accessible by default.
		return all
	}
	var granted []model.Authorization
	for _, verb := range all {
		allowedRoles := perms[verb]
		if len(allowedRoles) == 0 {
			continue
		}
		for _, ur := range u.Roles {
			if slices.Contains(allowedRoles, ur) {
				granted = append(granted, verb)
				break
			}
		}
	}
	return granted
}

func (s *Server) handleAuthorizeUser(w http.ResponseWriter, r *http.Request) {
	user := r.PathValue("user")
	httpx.WriteJSON(w, http.StatusOK, s.resolvePermission(r.Context(), user))
}

func (s *Server) handleCheckAppAuth(w http.ResponseWriter, r *http.Request) {
	user := r.PathValue("user")
	app := strings.ToLower(r.PathValue("app"))
	verb := model.Authorization(strings.ToUpper(r.PathValue("auth")))

	perm := s.resolvePermission(r.Context(), user)
	if perm.Admin {
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"authorized": true})
		return
	}
	for _, ap := range perm.Applications {
		if strings.ToLower(ap.Name) == app {
			if slices.Contains(ap.Authorizations, verb) {
				httpx.WriteJSON(w, http.StatusOK, map[string]any{"authorized": true})
				return
			}
			httpx.WriteError(w, http.StatusForbidden, "user lacks "+string(verb)+" permission on application "+app)
			return
		}
	}
	// If application does not exist yet in Archivio, allow CREATE/WRITE for non-restricted setup.
	s.mu.RLock()
	_, exists := s.apps[app]
	s.mu.RUnlock()
	if !exists {
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"authorized": true})
		return
	}
	httpx.WriteError(w, http.StatusForbidden, "user not authorized on application "+app)
}

func (s *Server) handleCheckAccountAuth(w http.ResponseWriter, r *http.Request) {
	user := r.PathValue("user")
	account := r.PathValue("account")
	verb := model.Authorization(strings.ToUpper(r.PathValue("auth")))

	perm := s.resolvePermission(r.Context(), user)
	if perm.Admin {
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"authorized": true})
		return
	}
	for _, ap := range perm.Accounts {
		if ap.Name == account && slices.Contains(ap.Authorizations, verb) {
			httpx.WriteJSON(w, http.StatusOK, map[string]any{"authorized": true})
			return
		}
	}
	httpx.WriteError(w, http.StatusForbidden, "user lacks "+string(verb)+" permission on account "+account)
}

func defaultAnonymousMapping(raw string) UserRoleMapping {
	raw = strings.TrimSpace(raw)
	if strings.EqualFold(raw, "admin") {
		return UserRoleMapping{User: "anonymous", Admin: true, Roles: []string{"admin", "developers", "ops"}}
	}
	if strings.EqualFold(raw, "none") {
		return UserRoleMapping{User: "anonymous", Admin: false, Roles: []string{}}
	}
	if raw != "" {
		var roles []string
		for _, p := range strings.Split(raw, ",") {
			if r := strings.TrimSpace(p); r != "" {
				roles = append(roles, r)
			}
		}
		return UserRoleMapping{User: "anonymous", Admin: false, Roles: roles}
	}
	return UserRoleMapping{User: "anonymous", Admin: false, Roles: []string{"developers"}}
}
