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

type webhookNotifier struct {
	cfg        NotificationConfig
	httpClient *http.Client
}

func (n *webhookNotifier) Type() string { return "webhook" }

func (n *webhookNotifier) Send(ctx context.Context, target NotificationTarget, msg RenderedMessage) error {
	endpoint, _, err := resolveWebhookURL(target, n.cfg)
	if err != nil {
		return err
	}
	if !strings.HasPrefix(endpoint, "http://") && !strings.HasPrefix(endpoint, "https://") {
		return fmt.Errorf("webhook URL must start with http:// or https://")
	}

	payload, _ := json.Marshal(map[string]any{
		"text":        msg.Text,
		"event":       msg.Event,
		"source":      "gondolier-campanile",
		"message":     msg.Text,
		"application": msg.App,
		"pipeline":    msg.Pipeline,
		"executionId": msg.ExecutionID,
		"stageId":     msg.StageID,
		"stageName":   msg.StageName,
		"status":      msg.Status,
		"url":         msg.URL,
		"approveUrl":  msg.ApproveURL,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("webhook request build failed")
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := n.httpClient.Do(req)
	if err != nil {
		return retryableError{err: fmt.Errorf("webhook send failed: %s", sanitizeError(err, n.cfg, endpoint))}
	}
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()

	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
		return retryableError{err: fmt.Errorf("webhook returned HTTP %d", resp.StatusCode)}
	}
	if resp.StatusCode >= 400 {
		return fmt.Errorf("webhook returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	return nil
}
