package netguard

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"syscall"
	"time"
)

const (
	// DefaultMaxRedirects limits HTTP redirect chains on guarded egress clients.
	DefaultMaxRedirects = 5
	// DefaultMaxResponseBytes caps response bodies read from guarded egress endpoints.
	DefaultMaxResponseBytes = 10 << 20 // 10 MiB
	// DefaultTimeout is the default HTTP timeout for guarded egress requests.
	DefaultTimeout = 20 * time.Second
)

// ErrBlocked indicates an egress target was rejected by SSRF/egress policy.
var ErrBlocked = errors.New("netguard: egress target blocked")

// Config controls SSRF and egress validation for outbound HTTP clients.
type Config struct {
	AllowCIDRs         []string
	AllowHosts         []string
	MaxRedirects       int
	MaxResponseBytes   int64
	Timeout            time.Duration
	InsecureSkipVerify bool
	TLSConfig          *tls.Config
}

// ConfigFromEnv builds a Config from GONDOLIER_EGRESS_ALLOW_CIDRS and
// GONDOLIER_EGRESS_ALLOW_HOSTS, automatically allowing hostnames/IPs present
// in any extraAllowedURLs (such as configured internal service URLs).
func ConfigFromEnv(extraAllowedURLs ...string) Config {
	cfg := Config{
		AllowCIDRs:       splitCSV(os.Getenv("GONDOLIER_EGRESS_ALLOW_CIDRS")),
		AllowHosts:       splitCSV(os.Getenv("GONDOLIER_EGRESS_ALLOW_HOSTS")),
		MaxRedirects:     DefaultMaxRedirects,
		MaxResponseBytes: DefaultMaxResponseBytes,
		Timeout:          DefaultTimeout,
	}
	for _, raw := range extraAllowedURLs {
		if h := extractHost(raw); h != "" {
			cfg.AllowHosts = append(cfg.AllowHosts, h)
		}
	}
	return cfg
}

// NewClientFromEnv returns an SSRF-guarded *http.Client configured from
// environment allowlists plus any internal service URLs passed in extraAllowedURLs.
// This simple constructor can be used by any service (e.g. doge, arsenale, vedetta, campanile).
func NewClientFromEnv(extraAllowedURLs ...string) *http.Client {
	return NewClient(ConfigFromEnv(extraAllowedURLs...))
}

// NewClient returns an *http.Client that enforces SSRF/egress protection at dial time,
// restricts schemes to http/https, re-validates redirects, and caps redirects and response size.
func NewClient(cfg Config) *http.Client {
	if cfg.MaxRedirects <= 0 {
		cfg.MaxRedirects = DefaultMaxRedirects
	}
	if cfg.MaxResponseBytes <= 0 {
		cfg.MaxResponseBytes = DefaultMaxResponseBytes
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultTimeout
	}

	allowPrefixes := parsePrefixes(cfg.AllowCIDRs)
	allowHosts := normalizeHosts(cfg.AllowHosts)

	tlsCfg := cfg.TLSConfig
	if tlsCfg == nil {
		tlsCfg = &tls.Config{
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: cfg.InsecureSkipVerify, //nolint:gosec // explicit opt-in for insecure local registries
		}
	}

	baseTransport := &http.Transport{
		DialContext:           NewDialContext(allowPrefixes, allowHosts, cfg.Timeout),
		TLSClientConfig:       tlsCfg,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          32,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}

	rt := &guardedRoundTripper{
		base:             baseTransport,
		maxResponseBytes: cfg.MaxResponseBytes,
	}

	maxRedir := cfg.MaxRedirects
	return &http.Client{
		Timeout:   cfg.Timeout,
		Transport: rt,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= maxRedir {
				return fmt.Errorf("%w: too many redirects (max %d)", ErrBlocked, maxRedir)
			}
			if err := ValidateScheme(req.URL); err != nil {
				return err
			}
			return nil
		},
	}
}

// NewDialContext returns a DialContext function whose net.Dialer Control hook rejects
// private, loopback, link-local (including cloud metadata 169.254.169.254), CGNAT,
// multicast, and unspecified addresses at socket connect time (covering DNS rebinding).
func NewDialContext(allowPrefixes []netip.Prefix, allowHosts []string, timeout time.Duration) func(ctx context.Context, network, addr string) (net.Conn, error) {
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	plainDialer := &net.Dialer{
		Timeout:   timeout,
		KeepAlive: 30 * time.Second,
	}
	guardedDialer := &net.Dialer{
		Timeout:   timeout,
		KeepAlive: 30 * time.Second,
		Control: func(network, address string, c syscall.RawConn) error {
			return checkDialAddress(address, allowPrefixes)
		},
	}

	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid dial address %q: %v", ErrBlocked, addr, err)
		}
		if isHostAllowed(host, allowHosts) {
			return plainDialer.DialContext(ctx, network, addr)
		}
		return guardedDialer.DialContext(ctx, network, addr)
	}
}

// ValidateScheme checks that u uses http or https.
func ValidateScheme(u *url.URL) error {
	if u == nil {
		return fmt.Errorf("%w: nil URL", ErrBlocked)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("%w: scheme %q is not allowed (only http/https)", ErrBlocked, u.Scheme)
	}
	if u.Hostname() == "" {
		return fmt.Errorf("%w: empty hostname", ErrBlocked)
	}
	return nil
}

// ValidateURL parses rawURL and verifies its scheme is http or https.
func ValidateURL(rawURL string) error {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return fmt.Errorf("%w: invalid URL: %v", ErrBlocked, err)
	}
	return ValidateScheme(u)
}

type guardedRoundTripper struct {
	base             http.RoundTripper
	maxResponseBytes int64
}

func (g *guardedRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := ValidateScheme(req.URL); err != nil {
		return nil, err
	}
	resp, err := g.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if resp.Body != nil && g.maxResponseBytes > 0 {
		resp.Body = &limitedReadCloser{
			rc:    resp.Body,
			limit: g.maxResponseBytes,
		}
	}
	return resp, nil
}

// CloseIdleConnections forwards idle connection cleanup to the underlying transport.
func (g *guardedRoundTripper) CloseIdleConnections() {
	if g == nil || g.base == nil {
		return
	}
	if ci, ok := g.base.(interface{ CloseIdleConnections() }); ok {
		ci.CloseIdleConnections()
	}
}

type limitedReadCloser struct {
	rc    io.ReadCloser
	read  int64
	limit int64
}

func (l *limitedReadCloser) Read(p []byte) (int, error) {
	if l.read >= l.limit {
		return 0, fmt.Errorf("%w: response exceeds limit of %d bytes", ErrBlocked, l.limit)
	}
	rem := l.limit - l.read
	if int64(len(p)) > rem {
		p = p[:rem]
	}
	n, err := l.rc.Read(p)
	l.read += int64(n)
	return n, err
}

func (l *limitedReadCloser) Close() error {
	return l.rc.Close()
}

var blockedPrefixes = mustParsePrefixes(
	"100.64.0.0/10",      // CGNAT (RFC 6598)
	"169.254.0.0/16",     // IPv4 link-local + cloud metadata 169.254.169.254
	"192.0.0.0/24",       // IETF protocol assignments
	"192.0.2.0/24",       // TEST-NET-1
	"198.18.0.0/15",      // Benchmarking
	"198.51.100.0/24",    // TEST-NET-2
	"203.0.113.0/24",     // TEST-NET-3
	"240.0.0.0/4",        // Reserved
	"255.255.255.255/32", // Broadcast
	"100::/64",           // IPv6 discard-only
	"2001:db8::/32",      // IPv6 documentation
	"64:ff9b::/96",       // NAT64 well-known prefix
	"64:ff9b:1::/48",     // NAT64 local-use prefix
)

func checkDialAddress(address string, allowPrefixes []netip.Prefix) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("%w: invalid address %q", ErrBlocked, address)
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return fmt.Errorf("%w: invalid IP %q", ErrBlocked, host)
	}
	ip = ip.Unmap()
	if IsIPBlocked(ip, allowPrefixes) {
		return fmt.Errorf("%w: address %s is in a blocked range", ErrBlocked, ip.String())
	}
	return nil
}

// IsIPBlocked reports whether ip falls into a restricted range and is not in allowPrefixes.
func IsIPBlocked(ip netip.Addr, allowPrefixes []netip.Prefix) bool {
	ip = ip.Unmap()
	if !ip.IsValid() {
		return true
	}
	for _, p := range allowPrefixes {
		if p.Contains(ip) {
			return false
		}
	}
	if ip.IsLoopback() ||
		ip.IsPrivate() ||
		ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() ||
		ip.IsMulticast() ||
		ip.IsUnspecified() ||
		ip.IsInterfaceLocalMulticast() {
		return true
	}
	for _, p := range blockedPrefixes {
		if p.Contains(ip) {
			return true
		}
	}
	return false
}

func mustParsePrefixes(cidrs ...string) []netip.Prefix {
	out := make([]netip.Prefix, 0, len(cidrs))
	for _, c := range cidrs {
		p, err := netip.ParsePrefix(c)
		if err != nil {
			panic(err)
		}
		out = append(out, p)
	}
	return out
}

func parsePrefixes(cidrs []string) []netip.Prefix {
	var out []netip.Prefix
	for _, raw := range cidrs {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		if p, err := netip.ParsePrefix(raw); err == nil {
			out = append(out, p)
			continue
		}
		if ip, err := netip.ParseAddr(raw); err == nil {
			ip = ip.Unmap()
			out = append(out, netip.PrefixFrom(ip, ip.BitLen()))
		}
	}
	return out
}

func normalizeHosts(hosts []string) []string {
	var out []string
	for _, h := range hosts {
		h = strings.ToLower(strings.TrimSuffix(strings.TrimSpace(h), "."))
		if h != "" {
			out = append(out, h)
		}
	}
	return out
}

func isHostAllowed(host string, allowHosts []string) bool {
	h := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	for _, a := range allowHosts {
		if a == h {
			return true
		}
		if strings.HasPrefix(a, "*.") {
			suffix := a[1:] // ".example.com"
			if strings.HasSuffix(h, suffix) && len(h) > len(suffix) {
				return true
			}
		}
	}
	return false
}

func extractHost(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if !strings.Contains(raw, "://") {
		raw = "http://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return u.Hostname()
}

func splitCSV(s string) []string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}
