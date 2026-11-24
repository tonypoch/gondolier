package ancora

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"gondolier/fondamenta/client"
	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
	"gondolier/fondamenta/storage"
)

// Server implements the Ancora Managed Delivery (Declarative GitOps) reconciliation service.
type Server struct {
	startedAt  time.Time
	vaporetto  *client.Client
	archivio   *client.Client
	deliveries *storage.Store[model.DeliveryConfig]
	events     *storage.Store[[]model.ResourceEvent]
	interval   time.Duration

	mu     sync.Mutex
	paused map[string]bool
	mux    *http.ServeMux
}

// New creates a new Ancora managed delivery server.
func New(dataDir, archivioURL, vaporettoURL string, interval time.Duration) (*Server, error) {
	dir := ""
	if dataDir != "" {
		dir = filepath.Join(dataDir, "ancora")
	}
	deliveries, err := storage.New[model.DeliveryConfig](dir, "deliveries.json")
	if err != nil {
		return nil, err
	}
	events, err := storage.New[[]model.ResourceEvent](dir, "resource_events.json")
	if err != nil {
		return nil, err
	}
	if interval <= 0 {
		interval = 5 * time.Second
	}

	s := &Server{
		startedAt:  time.Now(),
		vaporetto:  client.New(vaporettoURL),
		archivio:   client.New(archivioURL),
		deliveries: deliveries,
		events:     events,
		interval:   interval,
		paused:     make(map[string]bool),
		mux:        http.NewServeMux(),
	}
	s.routes()
	return s, nil
}

// StartReconciler periodically checks all DeliveryConfigs for drift against Vaporetto.
func (s *Server) StartReconciler(ctx context.Context) {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.ReconcileAll(ctx)
		}
	}
}

// Handler returns the wrapped HTTP handler for Ancora.
func (s *Server) Handler() http.Handler {
	return httpx.Wrap("ancora", s.mux)
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /health", s.handleHealth)
	s.mux.HandleFunc("GET /delivery-configs", s.handleListConfigs)
	s.mux.HandleFunc("POST /delivery-configs", s.handleUpsertConfig)
	s.mux.HandleFunc("GET /delivery-configs/{name}", s.handleGetConfig)
	s.mux.HandleFunc("DELETE /delivery-configs/{name}", s.handleDeleteConfig)
	s.mux.HandleFunc("GET /application/{app}", s.handleGetAppSummary)
	s.mux.HandleFunc("POST /application/{app}/pause", s.handlePauseApp)
	s.mux.HandleFunc("DELETE /application/{app}/pause", s.handleResumeApp)
	s.mux.HandleFunc("GET /resources/{id}/events", s.handleResourceEvents)
	s.mux.HandleFunc("POST /reconcile", s.handleForceReconcile)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, httpx.HealthResponse{
		Service: "ancora",
		Status:  "UP",
		Version: "1.0.0",
		Uptime:  time.Since(s.startedAt).Round(time.Second).String(),
	})
}

func (s *Server) handleListConfigs(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, s.deliveries.List())
}

func (s *Server) handleUpsertConfig(w http.ResponseWriter, r *http.Request) {
	var cfg model.DeliveryConfig
	if err := httpx.DecodeJSON(r, &cfg); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if cfg.Name == "" {
		cfg.Name = cfg.Application + "-manifest"
	}
	cfg.Application = strings.ToLower(cfg.Application)
	cfg.UpdatedAt = model.NowMillis()
	if err := s.deliveries.Put(cfg.Name, cfg); err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if s.archivio.BaseURL != "" {
		_ = s.archivio.DoJSON(r.Context(), http.MethodPost, "/deliveries", cfg, nil)
	}
	httpx.WriteJSON(w, http.StatusOK, cfg)
}

func (s *Server) handleGetConfig(w http.ResponseWriter, r *http.Request) {
	cfg, ok := s.deliveries.Get(r.PathValue("name"))
	if !ok {
		httpx.WriteError(w, http.StatusNotFound, "delivery config not found")
		return
	}
	httpx.WriteJSON(w, http.StatusOK, cfg)
}

func (s *Server) handleDeleteConfig(w http.ResponseWriter, r *http.Request) {
	_ = s.deliveries.Delete(r.PathValue("name"))
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handlePauseApp(w http.ResponseWriter, r *http.Request) {
	app := strings.ToLower(r.PathValue("app"))
	s.mu.Lock()
	s.paused[app] = true
	s.mu.Unlock()
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"application": app, "paused": true})
}

func (s *Server) handleResumeApp(w http.ResponseWriter, r *http.Request) {
	app := strings.ToLower(r.PathValue("app"))
	s.mu.Lock()
	delete(s.paused, app)
	s.mu.Unlock()
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"application": app, "paused": false})
}

func (s *Server) handleResourceEvents(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	evs, _ := s.events.Get(id)
	if evs == nil {
		evs = []model.ResourceEvent{}
	}
	httpx.WriteJSON(w, http.StatusOK, evs)
}

func (s *Server) handleForceReconcile(w http.ResponseWriter, r *http.Request) {
	actions := s.ReconcileAll(r.Context())
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"reconciled": true,
		"actions":    actions,
	})
}

func (s *Server) handleGetAppSummary(w http.ResponseWriter, r *http.Request) {
	app := strings.ToLower(r.PathValue("app"))
	s.mu.Lock()
	isPaused := s.paused[app]
	s.mu.Unlock()

	var matched *model.DeliveryConfig
	for _, d := range s.deliveries.List() {
		if strings.EqualFold(d.Application, app) {
			copyD := d
			matched = &copyD
			break
		}
	}
	if matched == nil {
		httpx.WriteJSON(w, http.StatusOK, map[string]any{
			"application":       app,
			"hasManagedConfig":  false,
			"applicationPaused": isPaused,
			"resources":         []any{},
		})
		return
	}

	resources := make([]map[string]any, 0)
	for _, env := range matched.Environments {
		for _, res := range env.Resources {
			rid := resourceID(matched.Application, env.Name, res)
			evs, _ := s.events.Get(rid)
			status := "PENDING"
			if len(evs) > 0 {
				status = evs[len(evs)-1].Type
			}
			resources = append(resources, map[string]any{
				"id":          rid,
				"kind":        res.Kind,
				"environment": env.Name,
				"status":      status,
				"events":      evs,
			})
		}
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"application":       app,
		"hasManagedConfig":  true,
		"applicationPaused": isPaused,
		"deliveryConfig":    matched,
		"resources":         resources,
	})
}

// ReconcileAll checks desired resources against Vaporetto actual state and remediates drift.
func (s *Server) ReconcileAll(ctx context.Context) []string {
	if s.vaporetto.BaseURL == "" {
		return nil
	}
	var actions []string

	for _, cfg := range s.deliveries.List() {
		s.mu.Lock()
		isPaused := s.paused[strings.ToLower(cfg.Application)]
		s.mu.Unlock()
		if isPaused {
			continue
		}

		var actualSGs []model.ServerGroup
		if err := s.vaporetto.DoJSON(ctx, http.MethodGet, "/applications/"+cfg.Application+"/serverGroups", nil, &actualSGs); err != nil {
			continue
		}

		envHealthy := make(map[string]bool)
		for _, env := range cfg.Environments {
			// Check depends-on constraints
			blocked := false
			for _, c := range env.Constraints {
				if c["type"] == "depends-on" {
					if depEnv, ok := c["environment"].(string); ok && !envHealthy[depEnv] {
						blocked = true
						break
					}
				}
			}
			if blocked {
				continue
			}

			allResValid := true
			for _, res := range env.Resources {
				rid := resourceID(cfg.Application, env.Name, res)
				account := strFromMap(res.Spec, "account", "local-dev")
				region := strFromMap(res.Spec, "region", "us-east-1")
				stack := strFromMap(res.Spec, "stack", env.Name)
				image := strFromMap(res.Spec, "image", "gondolier/app:latest")
				desired := intFromMap(res.Spec, "desired", 2)
				cluster := cfg.Application + "-" + stack

				// Find active server group for this cluster.
				var active *model.ServerGroup
				for i := range actualSGs {
					sg := &actualSGs[i]
					if sg.Account == account && sg.Region == region && sg.Cluster == cluster && !sg.Disabled {
						active = sg
						break
					}
				}

				if active == nil {
					allResValid = false
					s.recordEvent(rid, "ResourceDeltaDetected", fmt.Sprintf("Missing active server group for cluster %s in %s/%s", cluster, account, region))
					ops := []map[string]map[string]any{
						{
							"createServerGroup": {
								"application":   cfg.Application,
								"stack":         stack,
								"account":       account,
								"region":        region,
								"image":         image,
								"desired":       desired,
								"strategy":      "redblack",
								"cloudProvider": "local",
							},
						},
					}
					if err := s.vaporetto.DoJSON(ctx, http.MethodPost, "/ops", ops, nil); err == nil {
						msg := fmt.Sprintf("Actuated createServerGroup for %s (image=%s, desired=%d)", cluster, image, desired)
						s.recordEvent(rid, "ResourceActuationLaunched", msg)
						actions = append(actions, msg)
						slog.Info("ancora actuated resource", "resource", rid, "cluster", cluster)
					}
					continue
				}

				// Check image or replica count drift
				if active.Image != image {
					allResValid = false
					s.recordEvent(rid, "ResourceDeltaDetected", fmt.Sprintf("Image drift on %s: actual=%s desired=%s", active.Name, active.Image, image))
					ops := []map[string]map[string]any{
						{
							"createServerGroup": {
								"application":   cfg.Application,
								"stack":         stack,
								"account":       account,
								"region":        region,
								"image":         image,
								"desired":       desired,
								"strategy":      "redblack",
								"cloudProvider": "local",
							},
						},
					}
					if err := s.vaporetto.DoJSON(ctx, http.MethodPost, "/ops", ops, nil); err == nil {
						msg := fmt.Sprintf("Remediated image drift on %s -> %s", cluster, image)
						s.recordEvent(rid, "ResourceActuationLaunched", msg)
						actions = append(actions, msg)
					}
				} else if active.Capacity.Desired != desired {
					allResValid = false
					s.recordEvent(rid, "ResourceDeltaDetected", fmt.Sprintf("Capacity drift on %s: actual=%d desired=%d", active.Name, active.Capacity.Desired, desired))
					ops := []map[string]map[string]any{
						{
							"resizeServerGroup": {
								"account":         account,
								"region":          region,
								"serverGroupName": active.Name,
								"desired":         desired,
							},
						},
					}
					if err := s.vaporetto.DoJSON(ctx, http.MethodPost, "/ops", ops, nil); err == nil {
						msg := fmt.Sprintf("Resized %s to desired=%d", active.Name, desired)
						s.recordEvent(rid, "ResourceActuationLaunched", msg)
						actions = append(actions, msg)
					}
				} else {
					s.recordEventIfChanged(rid, "ResourceValid", fmt.Sprintf("Resource %s matches desired state (image=%s, desired=%d)", active.Name, image, desired))
				}
			}
			envHealthy[env.Name] = allResValid
		}
	}
	return actions
}

func (s *Server) recordEvent(rid, typ, msg string) {
	evs, _ := s.events.Get(rid)
	evs = append(evs, model.ResourceEvent{
		ResourceID: rid,
		Type:       typ,
		Message:    msg,
		Timestamp:  model.NowMillis(),
	})
	if len(evs) > 50 {
		evs = evs[len(evs)-50:]
	}
	_ = s.events.PutNoHistory(rid, evs)
}

func (s *Server) recordEventIfChanged(rid, typ, msg string) {
	evs, _ := s.events.Get(rid)
	if len(evs) > 0 && evs[len(evs)-1].Type == typ && evs[len(evs)-1].Message == msg {
		return
	}
	s.recordEvent(rid, typ, msg)
}

func resourceID(app, env string, res model.ManagedResource) string {
	name := strFromMap(res.Metadata, "name", strFromMap(res.Spec, "stack", env))
	return fmt.Sprintf("%s:%s:%s:%s", res.Kind, app, env, name)
}

func strFromMap(m map[string]any, key, def string) string {
	if m == nil {
		return def
	}
	if v, ok := m[key].(string); ok && v != "" {
		return v
	}
	return def
}

func intFromMap(m map[string]any, key string, def int) int {
	if m == nil {
		return def
	}
	switch x := m[key].(type) {
	case int:
		return x
	case float64:
		return int(x)
	default:
		return def
	}
}
