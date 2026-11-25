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

type slackNotifier struct {
	cfg        NotificationConfig
	httpClient *http.Client
}

func (n *slackNotifier) Type() string { return "slack" }

func (n *slackNotifier) Send(ctx context.Context, target NotificationTarget, msg RenderedMessage) error {
	// Keep backward compatibility for symbolic channel names like "#deployments" without a webhook URL.
	if target.WebhookURLRef == "" && target.WebhookURL == "" &&
		!strings.HasPrefix(target.Address, "http://") && !strings.HasPrefix(target.Address, "https://") {
		return nil
	}

	endpoint, _, err := resolveWebhookURL(target, n.cfg)
	if err != nil {
		return err
	}
	if !strings.HasPrefix(endpoint, "http://") && !strings.HasPrefix(endpoint, "https://") {
		return nil
	}

	payload, _ := json.Marshal(map[string]any{
		"text":    msg.Text,
		"event":   msg.Event,
		"source":  "gondolier-campanile",
		"message": msg.Text,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("slack request build failed")
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := n.httpClient.Do(req)
	if err != nil {
		return retryableError{err: fmt.Errorf("slack send failed: %s", sanitizeError(err, n.cfg, endpoint))}
	}
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()

	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
		return retryableError{err: fmt.Errorf("slack returned HTTP %d", resp.StatusCode)}
	}
	if resp.StatusCode >= 400 {
		return fmt.Errorf("slack returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	return nil
}
