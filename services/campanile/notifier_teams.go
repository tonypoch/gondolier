package campanile

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
)

type teamsNotifier struct {
	cfg        NotificationConfig
	httpClient *http.Client
}

func (n *teamsNotifier) Type() string { return "teams" }

func (n *teamsNotifier) Send(ctx context.Context, target NotificationTarget, msg RenderedMessage) error {
	endpoint, _, err := resolveWebhookURL(target, n.cfg)
	if err != nil {
		return err
	}
	if !strings.HasPrefix(endpoint, "http://") && !strings.HasPrefix(endpoint, "https://") {
		return fmt.Errorf("teams webhook URL must start with http:// or https://")
	}

	payload := buildTeamsAdaptiveCard(msg)
	raw, _ := json.Marshal(payload)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("teams request build failed")
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := n.httpClient.Do(req)
	if err != nil {
		return retryableError{err: fmt.Errorf("teams webhook send failed: %s", sanitizeError(err, n.cfg, endpoint))}
	}
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()

	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
		return retryableError{err: fmt.Errorf("teams webhook returned HTTP %d", resp.StatusCode)}
	}
	if resp.StatusCode >= 400 {
		return fmt.Errorf("teams webhook returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	return nil
}

func buildTeamsAdaptiveCard(m RenderedMessage) map[string]any {
	color := "Default"
	switch strings.ToUpper(m.Status) {
	case "SUCCEEDED":
		color = "Good"
	case "TERMINAL", "STOPPED", "CANCELED", "FAILED":
		color = "Attention"
	case "RUNNING", "PAUSED":
		color = "Accent"
	}
	if m.Event == "manualJudgment" {
		color = "Warning"
	}

	facts := make([]map[string]string, 0, 6)
	addFact := func(title, val string) {
		if val != "" {
			facts = append(facts, map[string]string{"title": title, "value": val})
		}
	}
	addFact("Application", m.App)
	addFact("Pipeline", m.Pipeline)
	addFact("Execution", m.ExecutionID)
	addFact("Stage", m.StageName)
	addFact("Status", m.Status)
	addFact("Event", m.Event)

	body := []map[string]any{
		{
			"type":   "TextBlock",
			"size":   "Medium",
			"weight": "Bolder",
			"color":  color,
			"text":   m.Subject,
			"wrap":   true,
		},
		{
			"type": "TextBlock",
			"text": m.Text,
			"wrap": true,
		},
	}
	if len(facts) > 0 {
		body = append(body, map[string]any{
			"type":  "FactSet",
			"facts": facts,
		})
	}

	var actions []map[string]any
	if m.Event == "manualJudgment" && m.ApproveURL != "" {
		actions = append(actions, map[string]any{
			"type":  "Action.OpenUrl",
			"title": "Review & Approve",
			"url":   m.ApproveURL,
		})
	} else if m.URL != "" {
		actions = append(actions, map[string]any{
			"type":  "Action.OpenUrl",
			"title": "View Execution",
			"url":   m.URL,
		})
	}

	card := map[string]any{
		"$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
		"type":    "AdaptiveCard",
		"version": "1.4",
		"body":    body,
	}
	if len(actions) > 0 {
		card["actions"] = actions
	}

	return map[string]any{
		"type": "message",
		"attachments": []map[string]any{
			{
				"contentType": "application/vnd.microsoft.card.adaptive",
				"contentUrl":  nil,
				"content":     card,
			},
		},
	}
}
