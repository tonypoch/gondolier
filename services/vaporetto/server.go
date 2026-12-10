package vaporetto

import (
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"gondolier/fondamenta/crypto"
	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
	"gondolier/fondamenta/storage"
)

// Server implements the Vaporetto cloud abstraction and infrastructure cache service.
type Server struct {
	startedAt      time.Time
	mu             sync.RWMutex
	accounts       *storage.Store[model.Account]
	serverGroups   *storage.Store[model.ServerGroup]
	loadBalancers  *storage.Store[model.LoadBalancer]
	securityGroups *storage.Store[model.SecurityGroup]
	tasks          *storage.Store[model.VaporettoTask]
	taskPruner     *storage.RetentionPruner[model.VaporettoTask]
	mux            *http.ServeMux
	k8sClientsMu   sync.Mutex
	k8sClients     map[string]*cachedK8sClient
}

// New creates a new Vaporetto server with default cloud provider accounts.
func New(dataDir string) (*Server, error) {
	dir := ""
	if dataDir != "" {
		dir = filepath.Join(dataDir, "vaporetto")
	}
	accounts, err := storage.New[model.Account](dir, "accounts.json")
	if err != nil {
		return nil, err
	}
	sgs, err := storage.New[model.ServerGroup](dir, "server_groups.json")
	if err != nil {
		return nil, err
	}
	lbs, err := storage.New[model.LoadBalancer](dir, "load_balancers.json")
	if err != nil {
		return nil, err
	}
	secGroups, err := storage.New[model.SecurityGroup](dir, "security_groups.json")
	if err != nil {
		return nil, err
	}
	tasks, err := storage.New[model.VaporettoTask](dir, "tasks.json")
	if err != nil {
		return nil, err
	}

	// Register default cloud accounts for a multi-cloud setup.
	if accounts.Count() == 0 {
		defaults := []model.Account{
			{
				Name:           "local-dev",
				Type:           "local",
				CloudProvider:  "local",
				Environment:    "dev",
				AccountType:    "dev",
				PrimaryAccount: true,
				Regions:        []string{"us-east-1", "eu-west-1"},
			},
			{
				Name:            "k8s-local",
				Type:            "kubernetes",
				CloudProvider:   "kubernetes",
				Environment:     "staging",
				AccountType:     "staging",
				Regions:         []string{"default", "staging", "production", "demo-apps"},
				Namespaces:      []string{"default", "staging", "production", "demo-apps"},
				ProviderVersion: "v2",
				LiveKubernetes:  InClusterAvailable(),
			},
			{
				Name:          "aws-prod",
				Type:          "aws",
				CloudProvider: "aws",
				Environment:   "prod",
				AccountType:   "prod",
				Regions:       []string{"us-east-1", "us-west-2", "eu-central-1"},
			},
		}
		for _, a := range defaults {
			_ = accounts.PutNoHistory(a.Name, a)
		}
	}

	s := &Server{
		startedAt:      time.Now(),
		accounts:       accounts,
		serverGroups:   sgs,
		loadBalancers:  lbs,
		securityGroups: secGroups,
		tasks:          tasks,
		taskPruner: storage.NewRetentionPruner(
			tasks,
			storage.EnvInt("GONDOLIER_TASK_MAX_ENTRIES", 2000),
			time.Duration(storage.EnvInt("GONDOLIER_TASK_RETENTION_DAYS", 14))*24*time.Hour,
			func(t model.VaporettoTask) int64 {
				if t.EndTime > 0 {
					return t.EndTime
				}
				return t.StartTime
			},
			func(t model.VaporettoTask) bool { return !t.Status.Completed },
		),
		mux:        http.NewServeMux(),
		k8sClients: make(map[string]*cachedK8sClient),
	}
	s.routes()
	return s, nil
}

// Handler returns the wrapped HTTP handler for Vaporetto.
func (s *Server) Handler() http.Handler {
	return httpx.Wrap("vaporetto", s.mux)
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /health", s.handleHealth)

	// Accounts / Credentials
	s.mux.HandleFunc("GET /credentials", s.handleListAccounts)
	s.mux.HandleFunc("GET /credentials/{account}", s.handleGetAccount)
	s.mux.HandleFunc("POST /credentials", s.handleUpsertAccount)
	s.mux.HandleFunc("DELETE /credentials/{account}", s.handleDeleteAccount)

	// Atomic Operations & Tasks
	s.mux.HandleFunc("POST /ops", s.handleOps)
	s.mux.HandleFunc("POST /{cloudProvider}/ops", s.handleProviderOps)
	s.mux.HandleFunc("GET /task/{id}", s.handleGetTask)
	s.mux.HandleFunc("GET /tasks", s.handleListTasks)

	// Infrastructure Cache Queries
	s.mux.HandleFunc("GET /applications/{app}/clusters", s.handleAppClusters)
	s.mux.HandleFunc("GET /applications/{app}/clusters/{account}/{cluster}", s.handleGetCluster)
	s.mux.HandleFunc("GET /applications/{app}/serverGroups", s.handleAppServerGroups)
	s.mux.HandleFunc("GET /applications/{app}/serverGroups/{account}/{region}/{name}", s.handleGetServerGroup)
	s.mux.HandleFunc("GET /applications/{app}/loadBalancers", s.handleAppLoadBalancers)
	s.mux.HandleFunc("GET /applications/{app}/securityGroups", s.handleAppSecurityGroups)
	s.mux.HandleFunc("GET /serverGroups", s.handleAllServerGroups)
	s.mux.HandleFunc("GET /search", s.handleSearch)
	s.mux.HandleFunc("POST /kubernetes/sync", s.handleKubernetesSync)
}

func (s *Server) handleKubernetesSync(w http.ResponseWriter, r *http.Request) {
	count := s.SyncAllKubernetes(r.Context())
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"syncedAccounts": count,
	})
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, httpx.HealthResponse{
		Service: "vaporetto",
		Status:  "UP",
		Version: "1.0.0",
		Uptime:  time.Since(s.startedAt).Round(time.Second).String(),
	})
}

func redactAccount(acc model.Account) model.Account {
	acc.BearerToken = ""
	acc.Kubeconfig = ""
	return acc
}

func (s *Server) handleListAccounts(w http.ResponseWriter, r *http.Request) {
	all := s.accounts.List()
	redacted := make([]model.Account, len(all))
	for i, acc := range all {
		redacted[i] = redactAccount(acc)
	}
	httpx.WriteJSON(w, http.StatusOK, redacted)
}

func (s *Server) handleGetAccount(w http.ResponseWriter, r *http.Request) {
	acc, ok := s.accounts.Get(r.PathValue("account"))
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "account not found")
		return
	}
	httpx.WriteJSON(w, http.StatusOK, redactAccount(acc))
}

func (s *Server) handleUpsertAccount(w http.ResponseWriter, r *http.Request) {
	var acc model.Account
	if err := httpx.DecodeJSON(r, &acc); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if acc.Name == "" {
		httpx.WriteError(w, http.StatusBadRequest, "account name is required")
		return
	}
	if acc.CloudProvider == "" {
		acc.CloudProvider = acc.Type
	}
	if acc.Type == "" {
		acc.Type = acc.CloudProvider
	}
	if acc.BearerToken != "" {
		sealed, err := crypto.SealFromEnv(acc.BearerToken)
		if err != nil {
			httpx.WriteError(w, http.StatusInternalServerError, "encrypt bearerToken: "+err.Error())
			return
		}
		acc.BearerToken = sealed
	}
	if acc.Kubeconfig != "" {
		sealed, err := crypto.SealFromEnv(acc.Kubeconfig)
		if err != nil {
			httpx.WriteError(w, http.StatusInternalServerError, "encrypt kubeconfig: "+err.Error())
			return
		}
		acc.Kubeconfig = sealed
	}
	if err := s.accounts.PutNoHistory(acc.Name, acc); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.invalidateK8sClient(acc.Name)
	httpx.WriteJSON(w, http.StatusOK, redactAccount(acc))
}

func (s *Server) handleDeleteAccount(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("account")
	_ = s.accounts.Delete(name)
	s.invalidateK8sClient(name)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleOps(w http.ResponseWriter, r *http.Request) {
	s.runOps(w, r, "")
}

func (s *Server) handleProviderOps(w http.ResponseWriter, r *http.Request) {
	s.runOps(w, r, r.PathValue("cloudProvider"))
}

func (s *Server) runOps(w http.ResponseWriter, r *http.Request, cloudProvider string) {
	// /ops accepts an array of { "<opName>": { ...payload } } objects.
	var ops []map[string]map[string]any
	if err := httpx.DecodeJSON(r, &ops); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid ops payload: "+err.Error())
		return
	}
	task := model.VaporettoTask{
		ID:        httpx.NewID(),
		StartTime: model.NowMillis(),
		Status: model.VaporettoStatus{
			Completed: false,
			Failed:    false,
			Status:    "RUNNING",
			Phase:     "ORCHESTRATION",
		},
	}

	for _, entry := range ops {
		for opName, payload := range entry {
			cp := cloudProvider
			if cp == "" {
				cp = strVal(payload, "cloudProvider", "local")
			}
			if err := s.executeOperation(r.Context(), cp, opName, payload, &task); err != nil {
				task.Status.Completed = true
				task.Status.Failed = true
				task.Status.Status = "TERMINAL: " + err.Error()
				task.EndTime = model.NowMillis()
				s.appendHistory(&task, "ERROR", err.Error())
				_ = s.tasks.PutNoHistory(task.ID, task)
				s.taskPruner.RecordWrite()
				httpx.WriteJSON(w, http.StatusAccepted, map[string]any{
					"id":          task.ID,
					"resourceUri": "/task/" + task.ID,
					"task":        task,
				})
				return
			}
		}
	}

	task.Status.Completed = true
	task.Status.Failed = false
	task.Status.Status = "SUCCEEDED"
	task.EndTime = model.NowMillis()
	s.appendHistory(&task, "ORCHESTRATION", "Orchestration completed.")
	_ = s.tasks.PutNoHistory(task.ID, task)
	s.taskPruner.RecordWrite()

	httpx.WriteJSON(w, http.StatusAccepted, map[string]any{
		"id":          task.ID,
		"resourceUri": "/task/" + task.ID,
		"task":        task,
	})
}

func (s *Server) appendHistory(task *model.VaporettoTask, phase, status string) {
	task.History = append(task.History, model.TaskHistoryEntry{
		Phase:  phase,
		Status: status,
		Time:   model.NowMillis(),
	})
}

func (s *Server) handleGetTask(w http.ResponseWriter, r *http.Request) {
	t, ok := s.tasks.Get(r.PathValue("id"))
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "task not found")
		return
	}
	httpx.WriteJSON(w, http.StatusOK, t)
}

func (s *Server) handleListTasks(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, s.tasks.List())
}

func (s *Server) handleAppClusters(w http.ResponseWriter, r *http.Request) {
	app := strings.ToLower(r.PathValue("app"))
	byAccount := make(map[string]map[string]*model.Cluster)

	for _, sg := range s.serverGroups.List() {
		if strings.ToLower(sg.Application) != app {
			continue
		}
		if byAccount[sg.Account] == nil {
			byAccount[sg.Account] = make(map[string]*model.Cluster)
		}
		cl, ok := byAccount[sg.Account][sg.Cluster]
		if !ok {
			cl = &model.Cluster{
				Name:          sg.Cluster,
				AccountName:   sg.Account,
				Application:   app,
				CloudProvider: sg.CloudProvider,
			}
			byAccount[sg.Account][sg.Cluster] = cl
		}
		cl.ServerGroups = append(cl.ServerGroups, sg)
	}

	// Response format: map[accountName][]Cluster
	res := make(map[string][]model.Cluster)
	for acc, cmap := range byAccount {
		for _, cl := range cmap {
			res[acc] = append(res[acc], *cl)
		}
	}
	httpx.WriteJSON(w, http.StatusOK, res)
}

func (s *Server) handleGetCluster(w http.ResponseWriter, r *http.Request) {
	app := strings.ToLower(r.PathValue("app"))
	account := r.PathValue("account")
	clusterName := r.PathValue("cluster")

	cl := model.Cluster{
		Name:        clusterName,
		AccountName: account,
		Application: app,
	}
	for _, sg := range s.serverGroups.List() {
		if strings.ToLower(sg.Application) == app && sg.Account == account && sg.Cluster == clusterName {
			cl.CloudProvider = sg.CloudProvider
			cl.ServerGroups = append(cl.ServerGroups, sg)
		}
	}
	if len(cl.ServerGroups) == 0 {
		httpx.WriteError(w, http.StatusNotFound, fmt.Sprintf("cluster %s not found in account %s", clusterName, account))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, cl)
}

func (s *Server) handleAppServerGroups(w http.ResponseWriter, r *http.Request) {
	app := strings.ToLower(r.PathValue("app"))
	out := make([]model.ServerGroup, 0)
	for _, sg := range s.serverGroups.List() {
		if strings.ToLower(sg.Application) == app {
			out = append(out, sg)
		}
	}
	httpx.WriteJSON(w, http.StatusOK, out)
}

func (s *Server) handleAllServerGroups(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, s.serverGroups.List())
}

func (s *Server) handleGetServerGroup(w http.ResponseWriter, r *http.Request) {
	account := r.PathValue("account")
	region := r.PathValue("region")
	name := r.PathValue("name")
	sg, ok := s.serverGroups.Get(sgKey(account, region, name))
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "server group not found")
		return
	}
	httpx.WriteJSON(w, http.StatusOK, sg)
}

func (s *Server) handleAppLoadBalancers(w http.ResponseWriter, r *http.Request) {
	app := strings.ToLower(r.PathValue("app"))
	out := make([]model.LoadBalancer, 0)
	for _, lb := range s.loadBalancers.List() {
		if strings.HasPrefix(strings.ToLower(lb.Name), app) {
			out = append(out, lb)
		}
	}
	httpx.WriteJSON(w, http.StatusOK, out)
}

func (s *Server) handleAppSecurityGroups(w http.ResponseWriter, r *http.Request) {
	app := strings.ToLower(r.PathValue("app"))
	out := make([]model.SecurityGroup, 0)
	for _, sg := range s.securityGroups.List() {
		if strings.HasPrefix(strings.ToLower(sg.Name), app) {
			out = append(out, sg)
		}
	}
	httpx.WriteJSON(w, http.StatusOK, out)
}

func (s *Server) handleSearch(w http.ResponseWriter, r *http.Request) {
	q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
	typ := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("type")))

	results := make([]map[string]any, 0)
	if typ == "" || typ == "servergroups" {
		for _, sg := range s.serverGroups.List() {
			if q == "" || strings.Contains(strings.ToLower(sg.Name), q) || strings.Contains(strings.ToLower(sg.Application), q) {
				results = append(results, map[string]any{
					"type":        "serverGroups",
					"name":        sg.Name,
					"application": sg.Application,
					"account":     sg.Account,
					"region":      sg.Region,
					"provider":    sg.CloudProvider,
				})
			}
		}
	}
	if typ == "" || typ == "loadbalancers" {
		for _, lb := range s.loadBalancers.List() {
			if q == "" || strings.Contains(strings.ToLower(lb.Name), q) {
				results = append(results, map[string]any{
					"type":     "loadBalancers",
					"name":     lb.Name,
					"account":  lb.Account,
					"region":   lb.Region,
					"provider": lb.CloudProvider,
				})
			}
		}
	}
	httpx.WriteJSON(w, http.StatusOK, []map[string]any{
		{
			"totalMatches": len(results),
			"results":      results,
		},
	})
}
