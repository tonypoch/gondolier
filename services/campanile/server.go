package campanile

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"gondolier/fondamenta/client"
	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
	"gondolier/fondamenta/storage"
)

// NotificationRecord logs a dispatched notification.
type NotificationRecord struct {
	ID        string `json:"id"`
	Type      string `json:"type"`
	Address   string `json:"address"`
	Event     string `json:"event"`
	Message   string `json:"message"`
	Status    string `json:"status"`
	Timestamp int64  `json:"timestamp"`
}

// Server implements the Campanile event bus, trigger matcher, cron scheduler, and notification dispatcher.
type Server struct {
	startedAt     time.Time
	archivio      *client.Client
	doge          *client.Client
	events        *storage.Store[model.Event]
	notifications *storage.Store[NotificationRecord]
	httpClient    *http.Client
	limiter       *webhookLimiter

	mu          sync.Mutex
	lastCronMin string
	stopCh      chan struct{}
	mux         *http.ServeMux
}

// New creates a new Campanile server.
func New(dataDir, archivioURL, dogeURL string) (*Server, error) {
	dir := ""
	if dataDir != "" {
		dir = filepath.Join(dataDir, "campanile")
	}
	events, err := storage.New[model.Event](dir, "events.json")
	if err != nil {
		return nil, err
	}
	notifs, err := storage.New[NotificationRecord](dir, "notifications.json")
	if err != nil {
		return nil, err
	}

	s := &Server{
		startedAt:     time.Now(),
		archivio:      client.New(archivioURL),
		doge:          client.New(dogeURL),
		events:        events,
		notifications: notifs,
		httpClient:    &http.Client{Timeout: 10 * time.Second},
		limiter:       newWebhookLimiter(),
		stopCh:        make(chan struct{}),
		mux:           http.NewServeMux(),
	}
	s.routes()
	return s, nil
}

// StartScheduler runs the background cron trigger scheduler until ctx is cancelled.
func (s *Server) StartScheduler(ctx context.Context) {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stopCh:
			return
		case now := <-ticker.C:
			s.evaluateCronTriggers(ctx, now)
		}
	}
}

// Handler returns the wrapped HTTP handler for Campanile.
func (s *Server) Handler() http.Handler {
	return httpx.Wrap("campanile", s.mux)
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /health", s.handleHealth)
	s.mux.HandleFunc("POST /", s.handleEvent)
	s.mux.HandleFunc("POST /webhooks/{type}/{source}", s.handleWebhook)
	s.registerGitWebhookRoutes()
	s.mux.HandleFunc("GET /events", s.handleListEvents)
	s.mux.HandleFunc("GET /notifications", s.handleListNotifications)
	s.mux.HandleFunc("POST /notifications", s.handleSendNotification)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, httpx.HealthResponse{
		Service: "campanile",
		Status:  "UP",
		Version: "1.0.0",
		Uptime:  time.Since(s.startedAt).Round(time.Second).String(),
	})
}

func (s *Server) handleEvent(w http.ResponseWriter, r *http.Request) {
	var ev model.Event
	if err := httpx.DecodeJSON(r, &ev); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if ev.ID == "" {
		ev.ID = httpx.NewID()
	}
	if ev.Details.Created == 0 {
		ev.Details.Created = model.NowMillis()
	}
	_ = s.events.PutNoHistory(ev.ID, ev)

	triggered := s.processEvent(r.Context(), ev)
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"eventId":   ev.ID,
		"triggered": triggered,
	})
}

func (s *Server) handleWebhook(w http.ResponseWriter, r *http.Request) {
	whType := r.PathValue("type")
	source := r.PathValue("source")
	var payload map[string]any
	if err := httpx.DecodeJSON(r, &payload); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	ev := model.Event{
		ID: httpx.NewID(),
		Details: model.EventDetails{
			Source:  source,
			Type:    whType,
			Created: model.NowMillis(),
		},
		Content: map[string]any{
			"source":  source,
			"type":    whType,
			"payload": payload,
		},
	}
	_ = s.events.PutNoHistory(ev.ID, ev)
	triggered := s.processEvent(r.Context(), ev)
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"eventId":   ev.ID,
		"source":    source,
		"type":      whType,
		"triggered": triggered,
	})
}

func (s *Server) processEvent(ctx context.Context, ev model.Event) []string {
	triggered, _ := s.processEventWithAuth(ctx, ev, nil)
	return triggered
}

func (s *Server) processEventWithAuth(ctx context.Context, ev model.Event, verifySecret func(secret string) bool) ([]string, int) {
	// 1. Handle Doge execution lifecycle notifications (doge:pipeline:starting/complete/failed).
	if strings.HasPrefix(ev.Details.Type, "doge:pipeline:") {
		s.dispatchExecutionNotifications(ctx, ev)
	}

	// 2. Match pipeline triggers stored in Archivio.
	if s.archivio.BaseURL == "" || s.doge.BaseURL == "" {
		return nil, 0
	}
	var pipelines []model.Pipeline
	if err := s.archivio.DoJSON(ctx, http.MethodGet, "/pipelines", nil, &pipelines); err != nil {
		return nil, 0
	}

	var triggered []string
	authFailed := 0
	for _, p := range pipelines {
		if p.Disabled {
			continue
		}
		for _, trig := range p.Triggers {
			if !trig.Enabled {
				continue
			}
			if matchesTrigger(trig, ev) {
				if trig.SecretRef != "" && verifySecret != nil {
					if sec := os.Getenv(trig.SecretRef); sec != "" {
						if !verifySecret(sec) {
							authFailed++
							continue
						}
					}
				}
				execTrigger := trig
				execTrigger.Payload = ev.Content
				if proj, ok := ev.Content["project"].(map[string]any); ok {
					if lb, ok := proj["lastBuild"].(map[string]any); ok {
						execTrigger.BuildInfo = lb
					}
				}
				if tag, ok := ev.Content["tag"].(string); ok && tag != "" {
					execTrigger.Tag = tag
				}
				if repo, ok := ev.Content["repository"].(string); ok && repo != "" {
					execTrigger.Repository = repo
				}
				if src, ok := ev.Content["provider"].(string); ok && src != "" {
					execTrigger.Source = src
				}
				if proj, ok := ev.Content["project"].(string); ok && proj != "" {
					execTrigger.Project = proj
				}
				if slug, ok := ev.Content["fullSlug"].(string); ok && slug != "" {
					execTrigger.Slug = slug
				}
				if br, ok := ev.Content["branch"].(string); ok && br != "" {
					execTrigger.Branch = br
				}
				if h, ok := ev.Content["hash"].(string); ok && h != "" {
					execTrigger.Hash = h
				}
				if au, ok := ev.Content["author"].(string); ok && au != "" {
					execTrigger.Author = au
				}
				if et, ok := ev.Content["eventType"].(string); ok && et != "" {
					execTrigger.EventType = et
				}
				if rawArts, ok := ev.Content["artifacts"]; ok && rawArts != nil {
					b, _ := json.Marshal(rawArts)
					_ = json.Unmarshal(b, &execTrigger.Artifacts)
				}
				if pmap, ok := ev.Content["payload"].(map[string]any); ok {
					execTrigger.Payload = pmap
				}
				execReq := map[string]any{
					"pipeline": p,
					"trigger":  execTrigger,
				}
				var resp map[string]any
				if err := s.doge.DoJSON(ctx, http.MethodPost, "/orchestrate", execReq, &resp); err == nil {
					if ref, ok := resp["ref"].(string); ok {
						triggered = append(triggered, ref)
					} else {
						triggered = append(triggered, p.Application+"/"+p.Name)
					}
				}
			}
		}
	}
	return triggered, authFailed
}

func matchesTrigger(t model.Trigger, ev model.Event) bool {
	switch strings.ToLower(t.Type) {
	case "git":
		return matchesGitTrigger(t, ev)

	case "webhook":
		if ev.Details.Type != "webhook" && ev.Details.Type != "git" {
			return false
		}
		if t.Source != "" && t.Source != ev.Details.Source {
			return false
		}
		if len(t.PayloadConstraints) > 0 {
			pmap, _ := ev.Content["payload"].(map[string]any)
			for k, expected := range t.PayloadConstraints {
				if fmt.Sprintf("%v", pmap[k]) != expected {
					return false
				}
			}
		}
		return true

	case "jenkins", "build":
		if ev.Details.Type != "build" {
			return false
		}
		master, _ := ev.Content["master"].(string)
		proj, _ := ev.Content["project"].(map[string]any)
		job, _ := proj["name"].(string)
		if t.Master != "" && t.Master != master {
			return false
		}
		if t.Job != "" && t.Job != job {
			return false
		}
		return true

	case "docker":
		if ev.Details.Type != "docker" {
			return false
		}
		acc, _ := ev.Content["account"].(string)
		repo, _ := ev.Content["repository"].(string)
		reg, _ := ev.Content["registry"].(string)
		tag, _ := ev.Content["tag"].(string)
		if t.Account != "" && t.Account != acc {
			return false
		}
		if t.Repository != "" {
			fullRepo := repo
			if reg != "" && !strings.HasPrefix(repo, reg+"/") {
				fullRepo = reg + "/" + repo
			}
			if t.Repository != repo && t.Repository != fullRepo {
				return false
			}
		}
		if t.Tag != "" && t.Tag != tag {
			re, err := regexp.Compile("^" + t.Tag + "$")
			if err != nil || !re.MatchString(tag) {
				return false
			}
		}
		return true

	case "pipeline":
		if !strings.HasPrefix(ev.Details.Type, "doge:pipeline:") {
			return false
		}
		app, _ := ev.Content["application"].(string)
		pid, _ := ev.Content["pipelineConfigId"].(string)
		status, _ := ev.Content["status"].(string)
		if t.Application != "" && !strings.EqualFold(t.Application, app) {
			return false
		}
		if t.Pipeline != "" && t.Pipeline != pid {
			return false
		}
		if len(t.Status) > 0 {
			want := strings.ToLower(status)
			if want == "succeeded" {
				want = "successful"
			}
			matched := false
			for _, st := range t.Status {
				if strings.EqualFold(st, status) || strings.EqualFold(st, want) {
					matched = true
					break
				}
			}
			return matched
		}
		return true
	}
	return false
}

func (s *Server) evaluateCronTriggers(ctx context.Context, now time.Time) {
	minuteKey := now.Format("2006-01-02T15:04")
	s.mu.Lock()
	if s.lastCronMin == minuteKey {
		s.mu.Unlock()
		return
	}
	s.lastCronMin = minuteKey
	s.mu.Unlock()

	if s.archivio.BaseURL == "" || s.doge.BaseURL == "" {
		return
	}
	var pipelines []model.Pipeline
	if err := s.archivio.DoJSON(ctx, http.MethodGet, "/pipelines", nil, &pipelines); err != nil {
		return
	}
	for _, p := range pipelines {
		if p.Disabled {
			continue
		}
		for _, trig := range p.Triggers {
			if !trig.Enabled || trig.Type != "cron" || trig.CronExpression == "" {
				continue
			}
			ok, err := CronMatches(trig.CronExpression, now)
			if err == nil && ok {
				slog.Info("campanile cron trigger fired", "application", p.Application, "pipeline", p.Name, "cron", trig.CronExpression)
				_ = s.doge.DoJSON(ctx, http.MethodPost, "/orchestrate", map[string]any{
					"pipeline": p,
					"trigger":  trig,
				}, nil)
			}
		}
	}
}

func (s *Server) dispatchExecutionNotifications(ctx context.Context, ev model.Event) {
	eventKey := strings.TrimPrefix(ev.Details.Type, "doge:") // e.g. pipeline.complete
	eventKey = strings.ReplaceAll(eventKey, ":", ".")

	rawNotifs, ok := ev.Content["notifications"].([]any)
	if !ok {
		return
	}
	app, _ := ev.Content["application"].(string)
	name, _ := ev.Content["name"].(string)
	status, _ := ev.Content["status"].(string)
	execID, _ := ev.Content["executionId"].(string)

	for _, item := range rawNotifs {
		b, _ := json.Marshal(item)
		var n model.Notification
		if err := json.Unmarshal(b, &n); err != nil {
			continue
		}
		if len(n.When) > 0 && !slices.Contains(n.When, eventKey) {
			continue
		}
		msg := fmt.Sprintf("[Gondolier] %s / %s -> %s (execution=%s)", app, name, status, execID)
		if custom := n.Message[eventKey]; custom != "" {
			msg = custom
		}
		s.sendNotification(ctx, n.Type, n.Address, eventKey, msg)
	}
}

func (s *Server) sendNotification(ctx context.Context, typ, address, eventKey, message string) NotificationRecord {
	rec := NotificationRecord{
		ID:        httpx.NewID(),
		Type:      typ,
		Address:   address,
		Event:     eventKey,
		Message:   message,
		Status:    "SENT",
		Timestamp: model.NowMillis(),
	}

	if (typ == "webhook" || typ == "slack") && (strings.HasPrefix(address, "http://") || strings.HasPrefix(address, "https://")) {
		payload, _ := json.Marshal(map[string]any{
			"text":    message,
			"event":   eventKey,
			"source":  "gondolier-campanile",
			"message": message,
		})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, address, bytes.NewReader(payload))
		if err == nil {
			req.Header.Set("Content-Type", "application/json")
			resp, err := s.httpClient.Do(req)
			if err != nil {
				rec.Status = "FAILED: " + err.Error()
			} else {
				_ = resp.Body.Close()
				rec.Status = fmt.Sprintf("HTTP_%d", resp.StatusCode)
			}
		}
	}

	_ = s.notifications.PutNoHistory(rec.ID, rec)
	return rec
}

func (s *Server) handleListEvents(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, s.events.List())
}

func (s *Server) handleListNotifications(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, s.notifications.List())
}

func (s *Server) handleSendNotification(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Type    string `json:"type"`
		Address string `json:"address"`
		Event   string `json:"event"`
		Message string `json:"message"`
	}
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	rec := s.sendNotification(r.Context(), req.Type, req.Address, req.Event, req.Message)
	httpx.WriteJSON(w, http.StatusOK, rec)
}
