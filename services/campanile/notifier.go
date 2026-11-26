package campanile

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"text/template"
	"time"

	"gondolier/fondamenta/exprlang"
	"gondolier/fondamenta/httpx"
	"gondolier/fondamenta/model"
)

// Notifier delivers a rendered notification over a specific channel.
type Notifier interface {
	Type() string
	Send(ctx context.Context, target NotificationTarget, msg RenderedMessage) error
}

// NotificationTarget specifies destination fields for any notification channel.
type NotificationTarget struct {
	Address       string `json:"address,omitempty"`
	ChatID        string `json:"chatId,omitempty"`
	WebhookURL    string `json:"webhookUrl,omitempty"`
	WebhookURLRef string `json:"webhookUrlRef,omitempty"`
}

// RenderedMessage holds the evaluated notification content and metadata.
type RenderedMessage struct {
	Event        string
	Subject      string
	Text         string
	HTML         string
	App          string
	Application  string
	Pipeline     string
	ExecutionID  string
	StageID      string
	StageName    string
	StageType    string
	Status       string
	URL          string
	ApproveURL   string
	Instructions string
	Error        string
}

// NotificationConfig holds channel credentials, endpoints, and retry tuning.
type NotificationConfig struct {
	PublicURL        string
	SMTPHost         string
	SMTPPort         int
	SMTPUsername     string
	SMTPPassword     string
	SMTPFrom         string
	SMTPTLSMode      string // starttls, tls, none
	SMTPInsecureTLS  bool
	TelegramBotToken string
	TelegramBaseURL  string
	WebhookSecrets   map[string]string
	MaxRetries       int
	RetryBaseDelay   time.Duration
	AttemptTimeout   time.Duration
}

// LoadNotificationConfigFromEnv reads notification credentials and settings from environment variables.
func LoadNotificationConfigFromEnv() NotificationConfig {
	port := 587
	if raw := os.Getenv("GONDOLIER_SMTP_PORT"); raw != "" {
		if p, err := strconv.Atoi(raw); err == nil && p > 0 {
			port = p
		}
	}
	pub := strings.TrimRight(os.Getenv("GONDOLIER_PUBLIC_URL"), "/")
	if pub == "" {
		pub = strings.TrimRight(os.Getenv("GONDOLIER_PIAZZA_URL"), "/")
	}
	if pub == "" {
		pub = "http://127.0.0.1:7100"
	}
	tlsMode := strings.ToLower(strings.TrimSpace(os.Getenv("GONDOLIER_SMTP_TLS_MODE")))
	if tlsMode == "" {
		tlsMode = "starttls"
	}
	tgBase := strings.TrimRight(os.Getenv("GONDOLIER_TELEGRAM_BASE_URL"), "/")
	if tgBase == "" {
		tgBase = "https://api.telegram.org"
	}
	return NotificationConfig{
		PublicURL:        pub,
		SMTPHost:         os.Getenv("GONDOLIER_SMTP_HOST"),
		SMTPPort:         port,
		SMTPUsername:     os.Getenv("GONDOLIER_SMTP_USERNAME"),
		SMTPPassword:     os.Getenv("GONDOLIER_SMTP_PASSWORD"),
		SMTPFrom:         os.Getenv("GONDOLIER_SMTP_FROM"),
		SMTPTLSMode:      tlsMode,
		TelegramBotToken: os.Getenv("GONDOLIER_TELEGRAM_BOT_TOKEN"),
		TelegramBaseURL:  tgBase,
		MaxRetries:       3,
		RetryBaseDelay:   150 * time.Millisecond,
		AttemptTimeout:   10 * time.Second,
	}
}

type retryableError struct {
	err error
}

func (e retryableError) Error() string { return e.err.Error() }
func (e retryableError) Unwrap() error { return e.err }

func isRetryable(err error) bool {
	if err == nil {
		return false
	}
	var re retryableError
	return errors.As(err, &re)
}

// SetNotificationConfig replaces the server's notification configuration and rebuilds channel notifiers.
func (s *Server) SetNotificationConfig(cfg NotificationConfig) {
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = 3
	}
	if cfg.RetryBaseDelay <= 0 {
		cfg.RetryBaseDelay = 150 * time.Millisecond
	}
	if cfg.AttemptTimeout <= 0 {
		cfg.AttemptTimeout = 10 * time.Second
	}
	if cfg.PublicURL == "" {
		cfg.PublicURL = "http://127.0.0.1:7100"
	}
	if cfg.TelegramBaseURL == "" {
		cfg.TelegramBaseURL = "https://api.telegram.org"
	}
	if cfg.SMTPTLSMode == "" {
		cfg.SMTPTLSMode = "starttls"
	}
	s.mu.Lock()
	s.notifCfg = cfg
	s.notifiers = buildNotifiers(cfg, s.httpClient)
	s.mu.Unlock()
}

func buildNotifiers(cfg NotificationConfig, cli *http.Client) map[string]Notifier {
	list := []Notifier{
		&emailNotifier{cfg: cfg},
		&telegramNotifier{cfg: cfg, httpClient: cli},
		&teamsNotifier{cfg: cfg, httpClient: cli},
		&slackNotifier{cfg: cfg, httpClient: cli},
		&webhookNotifier{cfg: cfg, httpClient: cli},
	}
	out := make(map[string]Notifier, len(list))
	for _, n := range list {
		out[n.Type()] = n
	}
	return out
}

func (s *Server) getNotifiers() (NotificationConfig, map[string]Notifier) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.notifCfg, s.notifiers
}

func resolveWebhookURL(target NotificationTarget, cfg NotificationConfig) (resolved string, safeLabel string, err error) {
	if ref := strings.TrimSpace(target.WebhookURLRef); ref != "" {
		if cfg.WebhookSecrets != nil {
			if v := strings.TrimSpace(cfg.WebhookSecrets[ref]); v != "" {
				return v, "ref:" + ref, nil
			}
		}
		norm := normalizeEnvName(ref)
		if !strings.HasPrefix(norm, "GONDOLIER_WEBHOOK_") {
			norm = "GONDOLIER_WEBHOOK_" + norm
		}
		if v := strings.TrimSpace(os.Getenv(norm)); v != "" {
			return v, "ref:" + ref, nil
		}
		return "", "ref:" + ref, fmt.Errorf("webhook secret ref %q not found in environment (expected %s)", ref, norm)
	}
	if u := strings.TrimSpace(target.WebhookURL); u != "" {
		return u, maskURL(u), nil
	}
	if a := strings.TrimSpace(target.Address); a != "" {
		return a, maskURL(a), nil
	}
	return "", "", fmt.Errorf("webhook URL or address is required")
}

func normalizeEnvName(name string) string {
	var b strings.Builder
	for _, r := range strings.ToUpper(name) {
		if (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

func maskURL(raw string) string {
	if !strings.HasPrefix(raw, "http://") && !strings.HasPrefix(raw, "https://") {
		return raw
	}
	// Keep scheme and host, hide secret path tokens when long.
	parts := strings.SplitN(raw, "://", 2)
	if len(parts) != 2 {
		return raw
	}
	slash := strings.IndexByte(parts[1], '/')
	if slash < 0 || len(parts[1])-slash <= 20 {
		return raw
	}
	return parts[0] + "://" + parts[1][:slash] + "/***"
}

func sanitizeError(err error, cfg NotificationConfig, extraSecrets ...string) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	secrets := []string{cfg.TelegramBotToken, cfg.SMTPPassword}
	secrets = append(secrets, extraSecrets...)
	for _, sec := range secrets {
		if sec != "" && len(sec) >= 4 {
			msg = strings.ReplaceAll(msg, sec, "[REDACTED]")
		}
	}
	return msg
}

func eventKeyFromType(evType string) string {
	trimmed := strings.TrimPrefix(evType, "doge:")
	if trimmed == "stage:manualJudgment" {
		return "manualJudgment"
	}
	return strings.ReplaceAll(trimmed, ":", ".")
}

func renderNotificationMessage(ev model.Event, eventKey, customTmpl, publicURL string) RenderedMessage {
	app, _ := ev.Content["application"].(string)
	pipeline, _ := ev.Content["name"].(string)
	status, _ := ev.Content["status"].(string)
	execID, _ := ev.Content["executionId"].(string)
	stageID, _ := ev.Content["stageId"].(string)
	stageName, _ := ev.Content["stageName"].(string)
	stageType, _ := ev.Content["stageType"].(string)
	instructions, _ := ev.Content["instructions"].(string)
	errMsg, _ := ev.Content["error"].(string)

	pub := strings.TrimRight(publicURL, "/")
	execURL := ""
	approveURL := ""
	if pub != "" && app != "" && execID != "" {
		execURL = fmt.Sprintf("%s/#applications/%s/executions/%s", pub, app, execID)
		if stageID != "" {
			approveURL = fmt.Sprintf("%s/#applications/%s/executions/%s/stages/%s", pub, app, execID, stageID)
		} else {
			approveURL = execURL
		}
	}

	subject := fmt.Sprintf("[Gondolier] %s / %s — %s", app, pipeline, eventKey)
	if stageName != "" {
		subject = fmt.Sprintf("[Gondolier] %s / %s (%s) — %s", app, pipeline, stageName, eventKey)
	}

	msg := RenderedMessage{
		Event:        eventKey,
		Subject:      subject,
		App:          app,
		Application:  app,
		Pipeline:     pipeline,
		ExecutionID:  execID,
		StageID:      stageID,
		StageName:    stageName,
		StageType:    stageType,
		Status:       status,
		URL:          execURL,
		ApproveURL:   approveURL,
		Instructions: instructions,
		Error:        errMsg,
	}

	tmplText := strings.TrimSpace(customTmpl)
	if tmplText == "" {
		switch eventKey {
		case "manualJudgment":
			tmplText = "[Gondolier] Manual judgment required for {{.App}} / {{.Pipeline}} (stage: {{.StageName}})."
			if instructions != "" {
				tmplText += " Instructions: {{.Instructions}}."
			}
			if approveURL != "" {
				tmplText += " Approve: {{.ApproveURL}}"
			}
		default:
			if strings.HasPrefix(eventKey, "stage.") {
				tmplText = "[Gondolier] {{.App}} / {{.Pipeline}} · Stage {{.StageName}} -> {{.Status}} (execution={{.ExecutionID}})"
			} else {
				tmplText = "[Gondolier] {{.App}} / {{.Pipeline}} -> {{.Status}} (execution={{.ExecutionID}})"
			}
			if execURL != "" {
				tmplText += " {{.URL}}"
			}
		}
	}

	// Support ${ ... } pipeline expressions in message templates.
	if strings.Contains(tmplText, "${") {
		exprCtx := map[string]any{
			"app":        app,
			"pipeline":   pipeline,
			"status":     status,
			"event":      eventKey,
			"url":        execURL,
			"approveUrl": approveURL,
			"execution": map[string]any{
				"id":          execID,
				"application": app,
				"name":        pipeline,
				"status":      status,
			},
			"stage": map[string]any{
				"id":     stageID,
				"name":   stageName,
				"type":   stageType,
				"status": status,
			},
		}
		if evaluated, err := exprlang.EvalString(tmplText, exprCtx); err == nil {
			tmplText = evaluated
		}
	}

	// Render Go text/template placeholders.
	if t, err := template.New("notif").Option("missingkey=zero").Parse(tmplText); err == nil {
		var buf bytes.Buffer
		if err := t.Execute(&buf, msg); err == nil {
			msg.Text = buf.String()
		} else {
			msg.Text = tmplText
		}
	} else {
		msg.Text = tmplText
	}

	msg.HTML = buildHTMLMessage(msg)
	return msg
}

func buildHTMLMessage(m RenderedMessage) string {
	var b strings.Builder
	b.WriteString("<!DOCTYPE html><html><body style=\"font-family:sans-serif;color:#1e293b;\">")
	b.WriteString("<h3 style=\"margin:0 0 8px 0;\">")
	b.WriteString(html.EscapeString(m.Subject))
	b.WriteString("</h3><p>")
	b.WriteString(html.EscapeString(m.Text))
	b.WriteString("</p><table style=\"border-collapse:collapse;font-size:13px;\">")
	rows := [][2]string{
		{"Application", m.App},
		{"Pipeline", m.Pipeline},
		{"Execution", m.ExecutionID},
		{"Stage", m.StageName},
		{"Status", m.Status},
		{"Event", m.Event},
	}
	for _, r := range rows {
		if r[1] == "" {
			continue
		}
		b.WriteString("<tr><td style=\"padding:3px 10px 3px 0;font-weight:bold;\">")
		b.WriteString(html.EscapeString(r[0]))
		b.WriteString("</td><td>")
		b.WriteString(html.EscapeString(r[1]))
		b.WriteString("</td></tr>")
	}
	b.WriteString("</table>")
	if m.Event == "manualJudgment" && m.ApproveURL != "" {
		b.WriteString("<p><a href=\"")
		b.WriteString(html.EscapeString(m.ApproveURL))
		b.WriteString("\" style=\"display:inline-block;padding:8px 14px;background:#00875a;color:#fff;text-decoration:none;border-radius:3px;\">Review &amp; Approve</a></p>")
	} else if m.URL != "" {
		b.WriteString("<p><a href=\"")
		b.WriteString(html.EscapeString(m.URL))
		b.WriteString("\">View Execution in Piazza</a></p>")
	}
	b.WriteString("</body></html>")
	return b.String()
}

func (s *Server) dispatchExecutionNotifications(ctx context.Context, ev model.Event) {
	eventKey := eventKeyFromType(ev.Details.Type)
	app, _ := ev.Content["application"].(string)

	var allNotifs []model.Notification
	if rawNotifs, ok := ev.Content["notifications"].([]any); ok {
		for _, item := range rawNotifs {
			b, _ := json.Marshal(item)
			var n model.Notification
			if err := json.Unmarshal(b, &n); err == nil {
				allNotifs = append(allNotifs, n)
			}
		}
	}

	// Also merge application-level notifications from Archivio if available.
	if app != "" && s.archivio.BaseURL != "" {
		var appNotifs []model.Notification
		if err := s.archivio.DoJSON(ctx, http.MethodGet, "/notifications/application/"+app, nil, &appNotifs); err == nil {
			allNotifs = append(allNotifs, appNotifs...)
		}
	}

	cfg, _ := s.getNotifiers()
	for _, n := range allNotifs {
		if len(n.When) > 0 && !slices.Contains(n.When, eventKey) {
			continue
		}
		custom := ""
		if n.Message != nil {
			if cm, ok := n.Message[eventKey]; ok {
				custom = cm.Text
			}
		}
		msg := renderNotificationMessage(ev, eventKey, custom, cfg.PublicURL)
		target := NotificationTarget{
			Address:       n.Address,
			ChatID:        n.ChatID,
			WebhookURL:    n.WebhookURL,
			WebhookURLRef: n.WebhookURLRef,
		}
		s.dispatchSingleNotification(ctx, n.Type, target, msg)
	}
}

func (s *Server) dispatchSingleNotification(ctx context.Context, typ string, target NotificationTarget, msg RenderedMessage) NotificationRecord {
	cfg, notifiers := s.getNotifiers()
	typNorm := strings.ToLower(strings.TrimSpace(typ))

	addrLabel := target.Address
	if target.WebhookURLRef != "" {
		addrLabel = "ref:" + target.WebhookURLRef
	} else if target.ChatID != "" && addrLabel == "" {
		addrLabel = target.ChatID
	} else if target.WebhookURL != "" && addrLabel == "" {
		addrLabel = maskURL(target.WebhookURL)
	} else {
		addrLabel = maskURL(addrLabel)
	}

	rec := NotificationRecord{
		ID:        httpx.NewID(),
		Type:      typNorm,
		Address:   addrLabel,
		Event:     msg.Event,
		Message:   msg.Text,
		Status:    "SENT",
		Timestamp: model.NowMillis(),
	}

	notifier, ok := notifiers[typNorm]
	if !ok {
		rec.Status = "FAILED"
		rec.Error = fmt.Sprintf("unsupported notification type %q", typ)
		rec.Attempts = 1
		_ = s.notifications.PutNoHistory(rec.ID, rec)
		return rec
	}

	maxAttempts := cfg.MaxRetries
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		rec.Attempts = attempt
		attemptCtx, cancel := context.WithTimeout(ctx, cfg.AttemptTimeout)
		lastErr = notifier.Send(attemptCtx, target, msg)
		cancel()
		if lastErr == nil {
			rec.Status = "SENT"
			rec.Error = ""
			break
		}
		if !isRetryable(lastErr) || attempt == maxAttempts {
			break
		}
		delay := cfg.RetryBaseDelay * time.Duration(1<<(attempt-1))
		select {
		case <-ctx.Done():
			lastErr = ctx.Err()
			attempt = maxAttempts
		case <-time.After(delay):
		}
	}
	if lastErr != nil {
		rec.Status = "FAILED"
		rec.Error = sanitizeError(lastErr, cfg, target.WebhookURL)
	}

	_ = s.notifications.PutNoHistory(rec.ID, rec)
	return rec
}

// handleTestNotification sends a test notification via POST /notifications/test.
func (s *Server) handleTestNotification(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Type          string `json:"type"`
		Address       string `json:"address"`
		ChatID        string `json:"chatId"`
		WebhookURL    string `json:"webhookUrl"`
		WebhookURLRef string `json:"webhookUrlRef"`
		Application   string `json:"application"`
		Pipeline      string `json:"pipeline"`
		Event         string `json:"event"`
		Message       string `json:"message"`
	}
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(req.Type) == "" {
		httpx.WriteError(w, http.StatusBadRequest, "notification type is required")
		return
	}
	if req.Event == "" {
		req.Event = "pipeline.complete"
	}
	if req.Application == "" {
		req.Application = "gondolier-test"
	}
	if req.Pipeline == "" {
		req.Pipeline = "test-notification"
	}

	cfg, _ := s.getNotifiers()
	ev := model.Event{
		Details: model.EventDetails{
			Source:      "campanile-test",
			Type:        "doge:" + strings.ReplaceAll(req.Event, ".", ":"),
			Created:     model.NowMillis(),
			Application: req.Application,
		},
		Content: map[string]any{
			"application": req.Application,
			"name":        req.Pipeline,
			"executionId": "test-" + httpx.NewID()[:8],
			"status":      "SUCCEEDED",
		},
	}
	msg := renderNotificationMessage(ev, req.Event, req.Message, cfg.PublicURL)
	target := NotificationTarget{
		Address:       req.Address,
		ChatID:        req.ChatID,
		WebhookURL:    req.WebhookURL,
		WebhookURLRef: req.WebhookURLRef,
	}
	rec := s.dispatchSingleNotification(r.Context(), req.Type, target, msg)
	status := http.StatusOK
	if rec.Status == "FAILED" {
		status = http.StatusBadGateway
	}
	httpx.WriteJSON(w, status, rec)
}
