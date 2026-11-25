package campanile

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/smtp"
	"strconv"
	"strings"
	"time"
)

type emailNotifier struct {
	cfg NotificationConfig
}

func (n *emailNotifier) Type() string { return "email" }

func (n *emailNotifier) Send(ctx context.Context, target NotificationTarget, msg RenderedMessage) error {
	recipients := parseRecipients(target.Address)
	if len(recipients) == 0 {
		return fmt.Errorf("email notification requires at least one recipient address")
	}
	if strings.TrimSpace(n.cfg.SMTPHost) == "" {
		return fmt.Errorf("SMTP host not configured (GONDOLIER_SMTP_HOST)")
	}
	from := strings.TrimSpace(n.cfg.SMTPFrom)
	if from == "" {
		from = "gondolier@localhost"
	}

	port := n.cfg.SMTPPort
	if port <= 0 {
		port = 587
	}
	addr := net.JoinHostPort(n.cfg.SMTPHost, strconv.Itoa(port))
	tlsCfg := &tls.Config{
		ServerName:         n.cfg.SMTPHost,
		InsecureSkipVerify: n.cfg.SMTPInsecureTLS, //nolint:gosec // only enabled explicitly in tests
		MinVersion:         tls.VersionTLS12,
	}

	dialer := &net.Dialer{Timeout: 8 * time.Second}
	var (
		conn net.Conn
		err  error
	)
	mode := strings.ToLower(strings.TrimSpace(n.cfg.SMTPTLSMode))
	if mode == "" {
		mode = "starttls"
	}

	if mode == "tls" || mode == "implicit" {
		tlsDialer := &tls.Dialer{NetDialer: dialer, Config: tlsCfg}
		conn, err = tlsDialer.DialContext(ctx, "tcp", addr)
	} else {
		conn, err = dialer.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return retryableError{err: fmt.Errorf("smtp dial failed: %w", err)}
	}
	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	}

	client, err := smtp.NewClient(conn, n.cfg.SMTPHost)
	if err != nil {
		_ = conn.Close()
		return retryableError{err: fmt.Errorf("smtp client init failed: %w", err)}
	}
	defer func() {
		_ = client.Quit()
		_ = conn.Close()
	}()

	if mode == "starttls" {
		if ok, _ := client.Extension("STARTTLS"); ok {
			if err := client.StartTLS(tlsCfg); err != nil {
				return retryableError{err: fmt.Errorf("smtp starttls failed: %w", err)}
			}
		}
	}

	if n.cfg.SMTPUsername != "" {
		auth := &plainSMTPAuth{
			username: n.cfg.SMTPUsername,
			password: n.cfg.SMTPPassword,
			host:     n.cfg.SMTPHost,
			allowRaw: mode == "none",
		}
		if err := client.Auth(auth); err != nil {
			return fmt.Errorf("smtp auth failed: %w", err)
		}
	}

	if err := client.Mail(from); err != nil {
		return classifySMTPError("MAIL FROM", err)
	}
	for _, rcpt := range recipients {
		if err := client.Rcpt(rcpt); err != nil {
			return classifySMTPError("RCPT TO", err)
		}
	}
	wc, err := client.Data()
	if err != nil {
		return classifySMTPError("DATA", err)
	}

	rawMIME := buildMultipartEmail(from, recipients, msg.Subject, msg.Text, msg.HTML)
	if _, err := wc.Write(rawMIME); err != nil {
		_ = wc.Close()
		return retryableError{err: fmt.Errorf("smtp write failed: %w", err)}
	}
	if err := wc.Close(); err != nil {
		return classifySMTPError("DATA close", err)
	}
	return nil
}

func classifySMTPError(step string, err error) error {
	s := err.Error()
	// 4xx SMTP responses are transient.
	if strings.HasPrefix(s, "4") {
		return retryableError{err: fmt.Errorf("smtp %s transient error: %w", step, err)}
	}
	return fmt.Errorf("smtp %s failed: %w", step, err)
}

func parseRecipients(raw string) []string {
	parts := strings.FieldsFunc(raw, func(r rune) bool {
		return r == ',' || r == ';'
	})
	seen := make(map[string]bool, len(parts))
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		addr := strings.TrimSpace(p)
		if addr == "" || seen[addr] {
			continue
		}
		seen[addr] = true
		out = append(out, addr)
	}
	return out
}

func buildMultipartEmail(from string, to []string, subject, textBody, htmlBody string) []byte {
	boundary := fmt.Sprintf("gondolier-alt-%d", time.Now().UnixNano())
	// Strip CR/LF from headers to prevent header injection.
	cleanHdr := func(s string) string {
		s = strings.ReplaceAll(s, "\r", "")
		return strings.ReplaceAll(s, "\n", " ")
	}
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "From: %s\r\n", cleanHdr(from))
	fmt.Fprintf(&buf, "To: %s\r\n", cleanHdr(strings.Join(to, ", ")))
	fmt.Fprintf(&buf, "Subject: %s\r\n", cleanHdr(subject))
	fmt.Fprintf(&buf, "Date: %s\r\n", time.Now().UTC().Format(time.RFC1123Z))
	fmt.Fprintf(&buf, "MIME-Version: 1.0\r\n")
	fmt.Fprintf(&buf, "Content-Type: multipart/alternative; boundary=%q\r\n", boundary)
	fmt.Fprintf(&buf, "\r\n")

	fmt.Fprintf(&buf, "--%s\r\n", boundary)
	fmt.Fprintf(&buf, "Content-Type: text/plain; charset=UTF-8\r\n\r\n")
	buf.WriteString(textBody)
	fmt.Fprintf(&buf, "\r\n\r\n--%s\r\n", boundary)
	fmt.Fprintf(&buf, "Content-Type: text/html; charset=UTF-8\r\n\r\n")
	buf.WriteString(htmlBody)
	fmt.Fprintf(&buf, "\r\n\r\n--%s--\r\n", boundary)
	return buf.Bytes()
}

// plainSMTPAuth implements smtp.Auth PLAIN, permitting unencrypted auth when TLS mode is explicitly "none" or loopback.
type plainSMTPAuth struct {
	username string
	password string
	host     string
	allowRaw bool
}

func (a *plainSMTPAuth) Start(server *smtp.ServerInfo) (string, []byte, error) {
	if !server.TLS && !a.allowRaw && !isLoopbackHost(server.Name) {
		return "", nil, fmt.Errorf("unencrypted SMTP connection refused for PLAIN auth")
	}
	resp := []byte("\x00" + a.username + "\x00" + a.password)
	return "PLAIN", resp, nil
}

func (a *plainSMTPAuth) Next(_ []byte, more bool) ([]byte, error) {
	if more {
		return nil, fmt.Errorf("unexpected SMTP PLAIN challenge")
	}
	return nil, nil
}

func isLoopbackHost(host string) bool {
	if host == "localhost" || host == "127.0.0.1" || host == "::1" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
