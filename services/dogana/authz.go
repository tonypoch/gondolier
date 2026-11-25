package dogana

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"

	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
)

const cookieCSRF = "gondolier_csrf"

// PolicyKind categorizes the authorization requirement for a Dogana route.
type PolicyKind string

const (
	PolicyPublic        PolicyKind = "public"
	PolicyAuthenticated PolicyKind = "authenticated"
	PolicyAdmin         PolicyKind = "admin"
	PolicyApp           PolicyKind = "app"
	PolicyAccount       PolicyKind = "account"
)

// RoutePolicy declares the authorization requirement for a registered Dogana route.
type RoutePolicy struct {
	Kind         PolicyKind
	Verb         model.Authorization
	AppParam     string // path parameter holding the application name
	AccountParam string // optional path parameter holding the cloud account name
	AppFromBody  string // JSON body field holding the application name (or "applications" array)
	ExecIDParam  string // path parameter holding a Doge execution ID (resolved to its application)
	OpsAccounts  bool   // inspect Vaporetto /ops payload for target accounts/applications
	TaskPayload  bool   // inspect Doge /tasks payload for target application/accounts
	ProjectsBody bool   // inspect Project payload config.applications
}

type authContextKey struct{}

type reqAuthInfo struct {
	user          string
	authenticated bool
	viaCookie     bool
	roles         []string
}

func authInfoFromContext(ctx context.Context) reqAuthInfo {
	if v, ok := ctx.Value(authContextKey{}).(reqAuthInfo); ok {
		return v
	}
	return reqAuthInfo{user: "anonymous"}
}

func newAuthRateLimiter() *httpx.RateLimiter {
	rpm := 60.0
	if raw := strings.TrimSpace(os.Getenv("GONDOLIER_AUTH_RATE_LIMIT")); raw != "" {
		if n, err := strconv.ParseFloat(raw, 64); err == nil && n > 0 {
			rpm = n
		}
	}
	burst := 20
	if raw := strings.TrimSpace(os.Getenv("GONDOLIER_AUTH_RATE_BURST")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			burst = n
		}
	}
	return httpx.NewRateLimiter(rpm/60.0, burst)
}

// RegisteredRoutes returns a copy of all registered Dogana route patterns and their policies.
func (s *Server) RegisteredRoutes() map[string]RoutePolicy {
	out := make(map[string]RoutePolicy, len(s.routePolicies))
	for k, v := range s.routePolicies {
		out[k] = v
	}
	return out
}

// RegisteredPatterns returns every pattern registered on Dogana's ServeMux.
func (s *Server) RegisteredPatterns() []string {
	out := make([]string, len(s.registeredPatterns))
	copy(out, s.registeredPatterns)
	return out
}

func (s *Server) handle(pattern string, policy RoutePolicy, h http.HandlerFunc) {
	s.registeredPatterns = append(s.registeredPatterns, pattern)
	s.routePolicies[pattern] = policy
	s.mux.HandleFunc(pattern, s.enforcePolicy(pattern, policy, h))
}

func (s *Server) handleHandler(pattern string, policy RoutePolicy, h http.Handler) {
	s.handle(pattern, policy, h.ServeHTTP)
}

func isMutatingMethod(method string) bool {
	switch method {
	case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		return true
	default:
		return false
	}
}

func (s *Server) checkConsiglioAccount(r *http.Request, account string, verb model.Authorization) error {
	if !s.cfg.ConsiglioEnabled || s.consiglio.BaseURL == "" || account == "" {
		return nil
	}
	user := httpx.UserFromRequest(r)
	path := fmt.Sprintf("/authorize/%s/accounts/%s/%s", url.PathEscape(user), url.PathEscape(account), verb)
	return s.consiglio.DoJSON(r.Context(), http.MethodGet, path, nil, nil)
}

func (s *Server) fetchUserPermission(ctx context.Context, user string) (model.UserPermission, error) {
	var perm model.UserPermission
	if s.consiglio.BaseURL == "" {
		return perm, fmt.Errorf("consiglio not configured")
	}
	err := s.consiglio.DoJSON(ctx, http.MethodGet, "/authorize/"+url.PathEscape(user), nil, &perm)
	return perm, err
}

func roleNames(roles []model.Role) []string {
	out := make([]string, 0, len(roles))
	for _, r := range roles {
		out = append(out, r.Name)
	}
	return out
}

func (s *Server) enforcePolicy(pattern string, policy RoutePolicy, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if policy.Kind == PolicyPublic {
			next(w, r)
			return
		}

		// Deny by default if a route somehow has an unrecognized/empty policy kind.
		if policy.Kind == "" {
			s.recordAudit(r, nil, pattern, "", http.StatusForbidden, "deny")
			httpx.WriteError(w, http.StatusForbidden, "route has no authorization policy")
			return
		}

		user := httpx.UserFromRequest(r)
		var roles []string
		var resource string

		if s.cfg.ConsiglioEnabled && s.consiglio.BaseURL != "" {
			perm, permErr := s.fetchUserPermission(r.Context(), user)
			if permErr == nil {
				roles = roleNames(perm.Roles)
			}

			switch policy.Kind {
			case PolicyAuthenticated:
				// Authenticated (or anonymous when AuthEnabled=false) allowed; list handlers filter by READ.

			case PolicyAdmin:
				if permErr != nil || !perm.Admin {
					s.recordAudit(r, roles, pattern, "", http.StatusForbidden, "deny")
					httpx.WriteError(w, http.StatusForbidden, "admin permission required")
					return
				}

			case PolicyApp:
				apps, err := s.resolveTargetApps(r, policy)
				if err != nil {
					httpx.WriteError(w, http.StatusBadRequest, err.Error())
					return
				}
				if len(apps) > 0 {
					resource = strings.Join(apps, ",")
				}
				for _, app := range apps {
					if err := s.checkConsiglioApp(r, app, policy.Verb); err != nil {
						s.recordAudit(r, roles, pattern, app, http.StatusForbidden, "deny")
						httpx.WriteError(w, http.StatusForbidden, err.Error())
						return
					}
				}
				if policy.AccountParam != "" {
					acc := r.PathValue(policy.AccountParam)
					if acc != "" {
						if err := s.checkConsiglioAccount(r, acc, model.AuthRead); err != nil {
							s.recordAudit(r, roles, pattern, acc, http.StatusForbidden, "deny")
							httpx.WriteError(w, http.StatusForbidden, err.Error())
							return
						}
					}
				}

			case PolicyAccount:
				accounts, apps, err := s.resolveAccountTargets(r, policy)
				if err != nil {
					httpx.WriteError(w, http.StatusBadRequest, err.Error())
					return
				}
				if len(accounts) > 0 {
					resource = strings.Join(accounts, ",")
				} else if len(apps) > 0 {
					resource = strings.Join(apps, ",")
				}
				for _, acc := range accounts {
					if err := s.checkConsiglioAccount(r, acc, policy.Verb); err != nil {
						s.recordAudit(r, roles, pattern, acc, http.StatusForbidden, "deny")
						httpx.WriteError(w, http.StatusForbidden, err.Error())
						return
					}
				}
				for _, app := range apps {
					if err := s.checkConsiglioApp(r, app, policy.Verb); err != nil {
						s.recordAudit(r, roles, pattern, app, http.StatusForbidden, "deny")
						httpx.WriteError(w, http.StatusForbidden, err.Error())
						return
					}
				}

			default:
				s.recordAudit(r, roles, pattern, "", http.StatusForbidden, "deny")
				httpx.WriteError(w, http.StatusForbidden, "access denied")
				return
			}
		} else {
			// Extract resource name for audit logging even when Consiglio is disabled.
			if policy.AppParam != "" {
				resource = r.PathValue(policy.AppParam)
			}
		}

		rec := &auditStatusWriter{ResponseWriter: w, status: http.StatusOK}
		next(rec, r)

		if isMutatingMethod(r.Method) {
			res := "allow"
			if rec.status == http.StatusForbidden || rec.status == http.StatusUnauthorized {
				res = "deny"
			} else if rec.status >= 400 {
				res = "error"
			}
			s.recordAudit(r, roles, pattern, resource, rec.status, res)
		}
	}
}

type auditStatusWriter struct {
	http.ResponseWriter
	status int
}

func (a *auditStatusWriter) WriteHeader(code int) {
	a.status = code
	a.ResponseWriter.WriteHeader(code)
}

func (a *auditStatusWriter) Flush() {
	if f, ok := a.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func peekBody(r *http.Request) ([]byte, error) {
	if r.Body == nil {
		return nil, nil
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, httpx.MaxBodyBytes()+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > httpx.MaxBodyBytes() {
		return nil, &http.MaxBytesError{Limit: httpx.MaxBodyBytes()}
	}
	r.Body = io.NopCloser(bytes.NewReader(raw))
	return raw, nil
}

func (s *Server) resolveTargetApps(r *http.Request, p RoutePolicy) ([]string, error) {
	if p.AppParam != "" {
		if app := r.PathValue(p.AppParam); app != "" {
			return []string{app}, nil
		}
	}
	if p.ExecIDParam != "" {
		id := r.PathValue(p.ExecIDParam)
		if id != "" && s.doge.BaseURL != "" {
			var ex model.Execution
			if err := s.doge.DoJSON(r.Context(), http.MethodGet, "/pipelines/"+url.PathEscape(id), nil, &ex); err == nil && ex.Application != "" {
				return []string{ex.Application}, nil
			}
		}
	}
	if p.AppFromBody != "" || p.ProjectsBody {
		raw, err := peekBody(r)
		if err != nil || len(raw) == 0 {
			return nil, err
		}
		var m map[string]any
		if json.Unmarshal(raw, &m) == nil {
			if p.ProjectsBody {
				if cfgMap, ok := m["config"].(map[string]any); ok {
					if arr, ok := cfgMap["applications"].([]any); ok {
						var apps []string
						for _, it := range arr {
							if s, ok := it.(string); ok && s != "" {
								apps = append(apps, s)
							}
						}
						return apps, nil
					}
				}
				return nil, nil
			}
			if v, ok := m[p.AppFromBody].(string); ok && v != "" {
				return []string{v}, nil
			}
			if arr, ok := m[p.AppFromBody].([]any); ok {
				var apps []string
				for _, it := range arr {
					if s, ok := it.(string); ok && s != "" {
						apps = append(apps, s)
					}
				}
				return apps, nil
			}
		}
	}
	return nil, nil
}

func (s *Server) resolveAccountTargets(r *http.Request, p RoutePolicy) (accounts []string, apps []string, err error) {
	if p.AccountParam != "" {
		if acc := r.PathValue(p.AccountParam); acc != "" {
			accounts = append(accounts, acc)
		}
	}
	raw, err := peekBody(r)
	if err != nil || len(raw) == 0 {
		return accounts, apps, err
	}
	if p.OpsAccounts {
		var ops []map[string]map[string]any
		if json.Unmarshal(raw, &ops) == nil {
			for _, op := range ops {
				for _, body := range op {
					if acc, ok := body["account"].(string); ok && acc != "" && !slices.Contains(accounts, acc) {
						accounts = append(accounts, acc)
					}
					if app, ok := body["application"].(string); ok && app != "" && !slices.Contains(apps, app) {
						apps = append(apps, app)
					}
				}
			}
		}
	}
	if p.TaskPayload {
		var task map[string]any
		if json.Unmarshal(raw, &task) == nil {
			if app, ok := task["application"].(string); ok && app != "" {
				apps = append(apps, app)
			}
			if acc, ok := task["account"].(string); ok && acc != "" {
				accounts = append(accounts, acc)
			}
			if jobs, ok := task["job"].([]any); ok {
				for _, j := range jobs {
					if jm, ok := j.(map[string]any); ok {
						if acc, ok := jm["account"].(string); ok && acc != "" && !slices.Contains(accounts, acc) {
							accounts = append(accounts, acc)
						}
						if app, ok := jm["application"].(string); ok && app != "" && !slices.Contains(apps, app) {
							apps = append(apps, app)
						}
					}
				}
			}
		}
	}
	return accounts, apps, nil
}

// checkCSRF validates double-submit CSRF token or same-origin Origin header
// for cookie-authenticated mutating requests.
func checkCSRF(r *http.Request) error {
	// 1. Double-submit token check
	csrfHeader := strings.TrimSpace(r.Header.Get(httpx.HeaderCSRFToken))
	if ck, err := r.Cookie(cookieCSRF); err == nil && ck.Value != "" && csrfHeader != "" {
		if subtle.ConstantTimeCompare([]byte(ck.Value), []byte(csrfHeader)) == 1 {
			return nil
		}
		return fmt.Errorf("CSRF token mismatch")
	}

	// 2. Origin header check
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin != "" {
		u, err := url.Parse(origin)
		if err != nil || u.Host == "" {
			return fmt.Errorf("invalid Origin header")
		}
		if strings.EqualFold(u.Host, r.Host) {
			return nil
		}
		for _, allowed := range httpx.AllowedCORSOrigins() {
			if strings.EqualFold(allowed, strings.TrimRight(origin, "/")) {
				return nil
			}
		}
		return fmt.Errorf("CSRF origin mismatch")
	}

	return fmt.Errorf("CSRF protection: missing X-CSRF-Token or matching Origin header")
}

// canReadApp checks if perm grants READ on appName.
func canReadApp(perm model.UserPermission, appName string) bool {
	if perm.Admin {
		return true
	}
	for _, ap := range perm.Applications {
		if strings.EqualFold(ap.Name, appName) && slices.Contains(ap.Authorizations, model.AuthRead) {
			return true
		}
	}
	return false
}

// canReadAccount checks if perm grants READ on accountName.
func canReadAccount(perm model.UserPermission, accountName string) bool {
	if perm.Admin {
		return true
	}
	for _, ac := range perm.Accounts {
		if ac.Name == accountName && slices.Contains(ac.Authorizations, model.AuthRead) {
			return true
		}
	}
	return false
}
