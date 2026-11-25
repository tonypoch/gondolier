package campanile

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gondolier/fondamenta/model"
)

type fakeSMTPMessage struct {
	From    string
	Rcpts   []string
	AuthRaw string
	Data    string
}

type fakeSMTPServer struct {
	ln   net.Listener
	mu   sync.Mutex
	msgs []fakeSMTPMessage
	wg   sync.WaitGroup
}

func startFakeSMTP(t *testing.T) (*fakeSMTPServer, string, int) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen fake smtp: %v", err)
	}
	fs := &fakeSMTPServer{ln: ln}
	fs.wg.Add(1)
	go fs.serve()
	t.Cleanup(func() {
		_ = ln.Close()
		fs.wg.Wait()
	})
	host, portStr, _ := net.SplitHostPort(ln.Addr().String())
	port, _ := strconv.Atoi(portStr)
	return fs, host, port
}

func (fs *fakeSMTPServer) serve() {
	defer fs.wg.Done()
	for {
		conn, err := fs.ln.Accept()
		if err != nil {
			return
		}
		go fs.handleConn(conn)
	}
}

func (fs *fakeSMTPServer) handleConn(conn net.Conn) {
	defer conn.Close()
	tp := textproto.NewConn(conn)
	_ = tp.PrintfLine("220 fake-smtp.local ESMTP ready")

	var cur fakeSMTPMessage
	for {
		line, err := tp.ReadLine()
		if err != nil {
			return
		}
		upper := strings.ToUpper(line)
		switch {
		case strings.HasPrefix(upper, "EHLO") || strings.HasPrefix(upper, "HELO"):
			_ = tp.PrintfLine("250-fake-smtp.local")
			_ = tp.PrintfLine("250 AUTH PLAIN")
		case strings.HasPrefix(upper, "AUTH PLAIN"):
			parts := strings.SplitN(line, " ", 3)
			if len(parts) == 3 {
				dec, _ := base64.StdEncoding.DecodeString(strings.TrimSpace(parts[2]))
				cur.AuthRaw = string(dec)
			}
			_ = tp.PrintfLine("235 Authentication successful")
		case strings.HasPrefix(upper, "MAIL FROM:"):
			cur.From = strings.TrimSpace(line[len("MAIL FROM:"):])
			_ = tp.PrintfLine("250 OK")
		case strings.HasPrefix(upper, "RCPT TO:"):
			cur.Rcpts = append(cur.Rcpts, strings.TrimSpace(line[len("RCPT TO:"):]))
			_ = tp.PrintfLine("250 OK")
		case upper == "DATA":
			_ = tp.PrintfLine("354 Start mail input")
			dotLines, err := tp.ReadDotLines()
			if err != nil {
				return
			}
			cur.Data = strings.Join(dotLines, "\r\n")
			fs.mu.Lock()
			fs.msgs = append(fs.msgs, cur)
			fs.mu.Unlock()
			cur = fakeSMTPMessage{}
			_ = tp.PrintfLine("250 Queued")
		case upper == "QUIT":
			_ = tp.PrintfLine("221 Bye")
			return
		default:
			_ = tp.PrintfLine("250 OK")
		}
	}
}

func (fs *fakeSMTPServer) messages() []fakeSMTPMessage {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	out := make([]fakeSMTPMessage, len(fs.msgs))
	copy(out, fs.msgs)
	return out
}

func TestEmailNotifierFakeSMTP(t *testing.T) {
	smtpSrv, host, port := startFakeSMTP(t)

	srv, err := New("", "", "")
	if err != nil {
		t.Fatalf("new campanile: %v", err)
	}
	srv.SetNotificationConfig(NotificationConfig{
		PublicURL:      "https://piazza.example.com",
		SMTPHost:       host,
		SMTPPort:       port,
		SMTPUsername:   "mailer",
		SMTPPassword:   "super-secret-pass",
		SMTPFrom:       "noreply@gondolier.local",
		SMTPTLSMode:    "none",
		MaxRetries:     2,
		RetryBaseDelay: 5 * time.Millisecond,
	})

	ev := model.Event{
		Details: model.EventDetails{Type: "doge:pipeline:complete", Source: "doge", Application: "payments"},
		Content: map[string]any{
			"application": "payments",
			"name":        "deploy-prod",
			"executionId": "exec-1234",
			"status":      "SUCCEEDED",
			"notifications": []any{
				map[string]any{
					"type":    "email",
					"address": "alice@example.com, bob@example.com",
					"when":    []string{"pipeline.complete"},
				},
			},
		},
	}

	srv.dispatchExecutionNotifications(context.Background(), ev)

	msgs := smtpSrv.messages()
	if len(msgs) != 1 {
		t.Fatalf("expected 1 SMTP message, got %d", len(msgs))
	}
	m := msgs[0]
	if !strings.Contains(m.AuthRaw, "mailer") || !strings.Contains(m.AuthRaw, "super-secret-pass") {
		t.Fatalf("expected PLAIN auth credentials, got %q", m.AuthRaw)
	}
	if len(m.Rcpts) != 2 {
		t.Fatalf("expected 2 recipients, got %v", m.Rcpts)
	}
	if !strings.Contains(m.Data, "multipart/alternative") {
		t.Fatalf("expected multipart/alternative MIME body, got:\n%s", m.Data)
	}
	if !strings.Contains(m.Data, "text/plain") || !strings.Contains(m.Data, "text/html") {
		t.Fatalf("expected both text/plain and text/html parts, got:\n%s", m.Data)
	}
	if !strings.Contains(m.Data, "https://piazza.example.com/#applications/payments/executions/exec-1234") {
		t.Fatalf("expected Piazza execution link in email body, got:\n%s", m.Data)
	}
}

func TestTelegramNotifierAndEscaping(t *testing.T) {
	t.Setenv("GONDOLIER_EGRESS_ALLOW_CIDRS", "127.0.0.0/8,::1/128")
	var (
		mu       sync.Mutex
		gotPath  string
		gotBody  map[string]any
		secretTk = "123456:SECRET_TELEGRAM_TOKEN"
	)
	tgSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		gotPath = r.URL.Path
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &gotBody)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer tgSrv.Close()

	srv, err := New("", "", "")
	if err != nil {
		t.Fatalf("new campanile: %v", err)
	}
	srv.SetNotificationConfig(NotificationConfig{
		PublicURL:        "https://cd.example.com",
		TelegramBotToken: secretTk,
		TelegramBaseURL:  tgSrv.URL,
		MaxRetries:       2,
		RetryBaseDelay:   5 * time.Millisecond,
	})

	ev := model.Event{
		Details: model.EventDetails{Type: "doge:stage:manualJudgment", Source: "doge", Application: "checkout"},
		Content: map[string]any{
			"application":  "checkout",
			"name":         "prod-release_v1.2",
			"executionId":  "exec-99",
			"stageId":      "stg-approve",
			"stageName":    "Approve Prod (v1.2)!",
			"stageType":    "manualJudgment",
			"status":       "RUNNING",
			"instructions": "Verify canary metrics.",
			"notifications": []any{
				map[string]any{
					"type":   "telegram",
					"chatId": "-1001234567890",
					"when":   []string{"manualJudgment"},
				},
			},
		},
	}

	srv.dispatchExecutionNotifications(context.Background(), ev)

	mu.Lock()
	defer mu.Unlock()
	if gotPath != "/bot"+secretTk+"/sendMessage" {
		t.Fatalf("unexpected telegram path: %q", gotPath)
	}
	if gotBody["chat_id"] != "-1001234567890" {
		t.Fatalf("unexpected chat_id: %v", gotBody["chat_id"])
	}
	if gotBody["parse_mode"] != "MarkdownV2" {
		t.Fatalf("expected MarkdownV2 parse_mode, got %v", gotBody["parse_mode"])
	}
	text, _ := gotBody["text"].(string)
	if !strings.Contains(text, `prod\-release\_v1\.2`) {
		t.Fatalf("expected MarkdownV2 escaped pipeline name, got: %s", text)
	}
	if !strings.Contains(text, "https://cd.example.com/#applications/checkout/executions/exec-99/stages/stg-approve") {
		t.Fatalf("expected approve link in manualJudgment telegram message, got: %s", text)
	}
}

func TestTeamsNotifierAdaptiveCardAndSecretRef(t *testing.T) {
	t.Setenv("GONDOLIER_EGRESS_ALLOW_CIDRS", "127.0.0.0/8,::1/128")
	var (
		mu      sync.Mutex
		payload map[string]any
	)
	teamsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &payload)
		w.WriteHeader(http.StatusOK)
	}))
	defer teamsSrv.Close()

	srv, err := New("", "", "")
	if err != nil {
		t.Fatalf("new campanile: %v", err)
	}
	srv.SetNotificationConfig(NotificationConfig{
		PublicURL: "https://cd.example.com",
		WebhookSecrets: map[string]string{
			"TEAMS_PROD_HOOK": teamsSrv.URL,
		},
		MaxRetries:     2,
		RetryBaseDelay: 5 * time.Millisecond,
	})

	ev := model.Event{
		Details: model.EventDetails{Type: "doge:pipeline:failed", Source: "doge", Application: "orders"},
		Content: map[string]any{
			"application": "orders",
			"name":        "deploy",
			"executionId": "exec-fail-1",
			"status":      "TERMINAL",
			"notifications": []any{
				map[string]any{
					"type":          "teams",
					"webhookUrlRef": "TEAMS_PROD_HOOK",
					"when":          []string{"pipeline.failed"},
					"message": map[string]any{
						"pipeline.failed": map[string]any{
							"text": "Deployment failed for {{.App}}/{{.Pipeline}} (${ status })",
						},
					},
				},
			},
		},
	}

	srv.dispatchExecutionNotifications(context.Background(), ev)

	mu.Lock()
	defer mu.Unlock()
	if payload["type"] != "message" {
		t.Fatalf("expected teams message type, got %v", payload["type"])
	}
	atts, _ := payload["attachments"].([]any)
	if len(atts) != 1 {
		t.Fatalf("expected 1 adaptive card attachment, got %d", len(atts))
	}
	att := atts[0].(map[string]any)
	if att["contentType"] != "application/vnd.microsoft.card.adaptive" {
		t.Fatalf("unexpected contentType: %v", att["contentType"])
	}
	card := att["content"].(map[string]any)
	bodyJSON, _ := json.Marshal(card)
	if !strings.Contains(string(bodyJSON), "Deployment failed for orders/deploy (TERMINAL)") {
		t.Fatalf("expected rendered template+expression in card, got: %s", string(bodyJSON))
	}

	// Ensure stored NotificationRecord never stores the raw secret webhook URL.
	recs := srv.notifications.List()
	if len(recs) != 1 {
		t.Fatalf("expected 1 notification record, got %d", len(recs))
	}
	if recs[0].Address != "ref:TEAMS_PROD_HOOK" {
		t.Fatalf("expected safe ref label, got %q", recs[0].Address)
	}
	if recs[0].Status != "SENT" {
		t.Fatalf("expected SENT status, got %q (err=%q)", recs[0].Status, recs[0].Error)
	}
}

func TestNotificationRetryAndWhenFiltering(t *testing.T) {
	t.Setenv("GONDOLIER_EGRESS_ALLOW_CIDRS", "127.0.0.0/8,::1/128")
	var attempts atomic.Int32
	flakySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		if n < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer flakySrv.Close()

	srv, err := New("", "", "")
	if err != nil {
		t.Fatalf("new campanile: %v", err)
	}
	srv.SetNotificationConfig(NotificationConfig{
		PublicURL:      "https://cd.example.com",
		MaxRetries:     3,
		RetryBaseDelay: 5 * time.Millisecond,
	})

	// Event that should be filtered out by `when`.
	filteredEv := model.Event{
		Details: model.EventDetails{Type: "doge:pipeline:starting", Source: "doge", Application: "web"},
		Content: map[string]any{
			"application": "web",
			"name":        "ci",
			"executionId": "e1",
			"status":      "RUNNING",
			"notifications": []any{
				map[string]any{
					"type":       "webhook",
					"webhookUrl": flakySrv.URL,
					"when":       []string{"pipeline.complete"},
				},
			},
		},
	}
	srv.dispatchExecutionNotifications(context.Background(), filteredEv)
	if attempts.Load() != 0 {
		t.Fatalf("expected 0 attempts for filtered event, got %d", attempts.Load())
	}

	// Matching event should retry 503 twice and succeed on 3rd attempt.
	matchingEv := model.Event{
		Details: model.EventDetails{Type: "doge:pipeline:complete", Source: "doge", Application: "web"},
		Content: map[string]any{
			"application": "web",
			"name":        "ci",
			"executionId": "e1",
			"status":      "SUCCEEDED",
			"notifications": []any{
				map[string]any{
					"type":       "webhook",
					"webhookUrl": flakySrv.URL,
					"when":       []string{"pipeline.complete"},
				},
			},
		},
	}
	srv.dispatchExecutionNotifications(context.Background(), matchingEv)
	if attempts.Load() != 3 {
		t.Fatalf("expected 3 attempts with backoff retry, got %d", attempts.Load())
	}
	recs := srv.notifications.List()
	if len(recs) != 1 || recs[0].Status != "SENT" || recs[0].Attempts != 3 {
		t.Fatalf("unexpected notification record: %+v", recs)
	}
}

func TestNotificationTestEndpoint(t *testing.T) {
	t.Setenv("GONDOLIER_EGRESS_ALLOW_CIDRS", "127.0.0.0/8,::1/128")
	var hit atomic.Int32
	whSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hit.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer whSrv.Close()

	srv, err := New("", "", "")
	if err != nil {
		t.Fatalf("new campanile: %v", err)
	}
	srv.SetNotificationConfig(NotificationConfig{
		PublicURL:      "https://cd.example.com",
		MaxRetries:     1,
		RetryBaseDelay: 5 * time.Millisecond,
	})

	body := fmt.Sprintf(`{"type":"webhook","webhookUrl":%q,"application":"demo","pipeline":"release"}`, whSrv.URL)
	req := httptest.NewRequest(http.MethodPost, "/notifications/test", bytes.NewBufferString(body))
	w := httptest.NewRecorder()
	srv.Handler().ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 from POST /notifications/test, got %d: %s", w.Code, w.Body.String())
	}
	if hit.Load() != 1 {
		t.Fatalf("expected webhook hit once, got %d", hit.Load())
	}

	// Verify token redaction in error path when Telegram fails.
	srv.SetNotificationConfig(NotificationConfig{
		TelegramBotToken: "999999:TOP_SECRET_TOKEN",
		TelegramBaseURL:  "http://127.0.0.1:1", // unreachable port
		MaxRetries:       1,
		RetryBaseDelay:   time.Millisecond,
		AttemptTimeout:   200 * time.Millisecond,
	})
	req2 := httptest.NewRequest(http.MethodPost, "/notifications/test", bytes.NewBufferString(`{"type":"telegram","chatId":"12345"}`))
	w2 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(w2, req2)
	if w2.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 on failed telegram test, got %d", w2.Code)
	}
	if strings.Contains(w2.Body.String(), "TOP_SECRET_TOKEN") {
		t.Fatalf("telegram token leaked in error response: %s", w2.Body.String())
	}
}
