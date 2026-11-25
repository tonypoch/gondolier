package tlsx

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

// Config holds TLS / mTLS settings loaded from environment variables.
type Config struct {
	CertFile   string `json:"tlsCertFile,omitempty"`
	KeyFile    string `json:"tlsKeyFile,omitempty"`
	CAFile     string `json:"tlsCaFile,omitempty"`
	ClientAuth string `json:"tlsClientAuth,omitempty"` // none | request | require
}

// ConfigFromEnv reads TLS/mTLS configuration from GONDOLIER_TLS_* environment variables.
func ConfigFromEnv() Config {
	auth := strings.ToLower(strings.TrimSpace(os.Getenv("GONDOLIER_TLS_CLIENT_AUTH")))
	if auth == "" {
		auth = "none"
	}
	return Config{
		CertFile:   strings.TrimSpace(os.Getenv("GONDOLIER_TLS_CERT_FILE")),
		KeyFile:    strings.TrimSpace(os.Getenv("GONDOLIER_TLS_KEY_FILE")),
		CAFile:     strings.TrimSpace(os.Getenv("GONDOLIER_TLS_CA_FILE")),
		ClientAuth: auth,
	}
}

// Enabled reports whether server TLS is configured (both cert and key files set).
func (c Config) Enabled() bool {
	return c.CertFile != "" && c.KeyFile != ""
}

// ClientEnabled reports whether any client TLS setting (CA or client cert/key) is configured.
func (c Config) ClientEnabled() bool {
	return c.CAFile != "" || (c.CertFile != "" && c.KeyFile != "")
}

// CertReloader loads an X.509 key pair from disk and automatically reloads it
// whenever either file's modification time changes.
type CertReloader struct {
	certFile string
	keyFile  string

	mu        sync.RWMutex
	cert      *tls.Certificate
	certMtime time.Time
	keyMtime  time.Time
	lastCheck time.Time
	minCheck  time.Duration
}

// NewCertReloader loads the initial key pair from certFile and keyFile.
func NewCertReloader(certFile, keyFile string) (*CertReloader, error) {
	r := &CertReloader{
		certFile: certFile,
		keyFile:  keyFile,
		minCheck: 200 * time.Millisecond,
	}
	if err := r.reload(); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *CertReloader) reload() error {
	cInfo, err := os.Stat(r.certFile)
	if err != nil {
		return fmt.Errorf("stat tls cert %s: %w", r.certFile, err)
	}
	kInfo, err := os.Stat(r.keyFile)
	if err != nil {
		return fmt.Errorf("stat tls key %s: %w", r.keyFile, err)
	}
	pair, err := tls.LoadX509KeyPair(r.certFile, r.keyFile)
	if err != nil {
		return fmt.Errorf("load tls key pair: %w", err)
	}
	r.mu.Lock()
	r.cert = &pair
	r.certMtime = cInfo.ModTime()
	r.keyMtime = kInfo.ModTime()
	r.lastCheck = time.Now()
	r.mu.Unlock()
	return nil
}

func (r *CertReloader) current() (*tls.Certificate, error) {
	r.mu.RLock()
	cert := r.cert
	lastCheck := r.lastCheck
	cMtime := r.certMtime
	kMtime := r.keyMtime
	r.mu.RUnlock()

	if time.Since(lastCheck) < r.minCheck && cert != nil {
		return cert, nil
	}

	cInfo, cErr := os.Stat(r.certFile)
	kInfo, kErr := os.Stat(r.keyFile)
	if cErr == nil && kErr == nil {
		if !cInfo.ModTime().Equal(cMtime) || !kInfo.ModTime().Equal(kMtime) {
			if err := r.reload(); err == nil {
				r.mu.RLock()
				cert = r.cert
				r.mu.RUnlock()
				return cert, nil
			}
		} else {
			r.mu.Lock()
			r.lastCheck = time.Now()
			r.mu.Unlock()
		}
	}
	return cert, nil
}

// GetCertificate satisfies tls.Config.GetCertificate for servers.
func (r *CertReloader) GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	return r.current()
}

// GetClientCertificate satisfies tls.Config.GetClientCertificate for mTLS clients.
func (r *CertReloader) GetClientCertificate(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
	return r.current()
}

// ForceCheck forces an immediate reload check on the next handshake (useful in tests).
func (r *CertReloader) ForceCheck() {
	r.mu.Lock()
	r.lastCheck = time.Time{}
	r.mu.Unlock()
}

func parseClientAuth(mode string) (tls.ClientAuthType, error) {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", "none":
		return tls.NoClientCert, nil
	case "request":
		return tls.VerifyClientCertIfGiven, nil
	case "require":
		return tls.RequireAndVerifyClientCert, nil
	default:
		return tls.NoClientCert, fmt.Errorf("invalid GONDOLIER_TLS_CLIENT_AUTH %q (expected none, request, or require)", mode)
	}
}

func loadCertPool(caFile string, includeSystem bool) (*x509.CertPool, error) {
	var pool *x509.CertPool
	if includeSystem {
		pool, _ = x509.SystemCertPool()
	}
	if pool == nil {
		pool = x509.NewCertPool()
	}
	raw, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("read tls ca %s: %w", caFile, err)
	}
	if !pool.AppendCertsFromPEM(raw) {
		return nil, fmt.Errorf("parse tls ca %s: no valid PEM certificates found", caFile)
	}
	return pool, nil
}

// ServerTLSConfig builds a hardened *tls.Config (min TLS 1.2) with certificate hot-reload.
func ServerTLSConfig(cfg Config) (*tls.Config, *CertReloader, error) {
	if !cfg.Enabled() {
		return nil, nil, nil
	}
	reloader, err := NewCertReloader(cfg.CertFile, cfg.KeyFile)
	if err != nil {
		return nil, nil, err
	}
	clientAuth, err := parseClientAuth(cfg.ClientAuth)
	if err != nil {
		return nil, nil, err
	}
	tlsCfg := &tls.Config{
		MinVersion:     tls.VersionTLS12,
		GetCertificate: reloader.GetCertificate,
		ClientAuth:     clientAuth,
	}
	if cfg.CAFile != "" {
		pool, err := loadCertPool(cfg.CAFile, false)
		if err != nil {
			return nil, nil, err
		}
		tlsCfg.ClientCAs = pool
	} else if clientAuth == tls.RequireAndVerifyClientCert {
		return nil, nil, fmt.Errorf("GONDOLIER_TLS_CA_FILE is required when GONDOLIER_TLS_CLIENT_AUTH=require")
	}
	return tlsCfg, reloader, nil
}

// ClientTLSConfig builds a hardened *tls.Config (min TLS 1.2) for service-to-service
// HTTPS/mTLS clients, loading CAFile into RootCAs and presenting CertFile/KeyFile if set.
func ClientTLSConfig(cfg Config) (*tls.Config, *CertReloader, error) {
	if !cfg.ClientEnabled() {
		return nil, nil, nil
	}
	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
	}
	if cfg.CAFile != "" {
		pool, err := loadCertPool(cfg.CAFile, true)
		if err != nil {
			return nil, nil, err
		}
		tlsCfg.RootCAs = pool
	}
	var reloader *CertReloader
	if cfg.CertFile != "" && cfg.KeyFile != "" {
		var err error
		reloader, err = NewCertReloader(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, nil, err
		}
		tlsCfg.GetClientCertificate = reloader.GetClientCertificate
	}
	return tlsCfg, reloader, nil
}

// DefaultTransport returns an *http.Transport configured with TLS/mTLS from environment
// variables when GONDOLIER_TLS_CA_FILE or GONDOLIER_TLS_CERT_FILE/KEY_FILE are set.
// When unset, it returns a clone of http.DefaultTransport.
func DefaultTransport() *http.Transport {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	cfg := ConfigFromEnv()
	if !cfg.ClientEnabled() {
		return tr
	}
	if tlsCfg, _, err := ClientTLSConfig(cfg); err == nil && tlsCfg != nil {
		tr.TLSClientConfig = tlsCfg
	}
	return tr
}

// DefaultHTTPClient returns an *http.Client using DefaultTransport and the given timeout.
func DefaultHTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout:   timeout,
		Transport: DefaultTransport(),
	}
}
