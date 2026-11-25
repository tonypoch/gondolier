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

type telegramNotifier struct {
	cfg        NotificationConfig
	httpClient *http.Client
}

func (n *telegramNotifier) Type() string { return "telegram" }

func (n *telegramNotifier) Send(ctx context.Context, target NotificationTarget, msg RenderedMessage) error {
	token := strings.TrimSpace(n.cfg.TelegramBotToken)
	if token == "" {
		return fmt.Errorf("telegram bot token not configured (GONDOLIER_TELEGRAM_BOT_TOKEN)")
	}
	rawChats := strings.TrimSpace(target.ChatID)
	if rawChats == "" {
		rawChats = strings.TrimSpace(target.Address)
	}
	chatIDs := parseRecipients(rawChats)
	if len(chatIDs) == 0 {
		return fmt.Errorf("telegram notification requires chatId or address")
	}

	baseURL := strings.TrimRight(n.cfg.TelegramBaseURL, "/")
	if baseURL == "" {
		baseURL = "https://api.telegram.org"
	}
	endpoint := baseURL + "/bot" + token + "/sendMessage"

	text := formatTelegramMarkdownV2(msg)

	for _, chatID := range chatIDs {
		body, _ := json.Marshal(map[string]any{
			"chat_id":                  chatID,
			"text":                     text,
			"parse_mode":               "MarkdownV2",
			"disable_web_page_preview": true,
		})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
		if err != nil {
			return fmt.Errorf("telegram request build failed")
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := n.httpClient.Do(req)
		if err != nil {
			return retryableError{err: fmt.Errorf("telegram send failed: %s", sanitizeError(err, n.cfg))}
		}
		respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()

		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			return retryableError{err: fmt.Errorf("telegram API returned HTTP %d", resp.StatusCode)}
		}
		if resp.StatusCode >= 400 {
			return fmt.Errorf("telegram API returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
		}
	}
	return nil
}

// EscapeTelegramMarkdownV2 escapes all reserved Telegram MarkdownV2 characters.
func EscapeTelegramMarkdownV2(s string) string {
	const reserved = `_*[]()~` + "`" + `>#+-=|{}.!\`
	var b strings.Builder
	b.Grow(len(s) + 16)
	for _, r := range s {
		if strings.ContainsRune(reserved, r) {
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}

func formatTelegramMarkdownV2(m RenderedMessage) string {
	var b strings.Builder
	b.WriteString("*")
	b.WriteString(EscapeTelegramMarkdownV2(m.Subject))
	b.WriteString("*\n")
	b.WriteString(EscapeTelegramMarkdownV2(m.Text))
	if m.Event == "manualJudgment" && m.ApproveURL != "" {
		b.WriteString("\n[Approve Release](")
		b.WriteString(escapeTelegramLinkURL(m.ApproveURL))
		b.WriteString(")")
	} else if m.URL != "" {
		b.WriteString("\n[View Execution](")
		b.WriteString(escapeTelegramLinkURL(m.URL))
		b.WriteString(")")
	}
	return b.String()
}

func escapeTelegramLinkURL(u string) string {
	u = strings.ReplaceAll(u, `\`, `\\`)
	return strings.ReplaceAll(u, `)`, `\)`)
}
