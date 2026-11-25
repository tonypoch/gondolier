package netguard

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"
)

func TestIsIPBlockedRanges(t *testing.T) {
	blocked := []string{
		"127.0.0.1",
		"127.255.255.254",
		"169.254.169.254", // cloud metadata
		"169.254.0.1",
		"10.0.0.1",
		"172.16.0.1",
		"192.168.1.1",
		"100.64.0.1",      // CGNAT
		"0.0.0.0",         // unspecified
		"224.0.0.1",       // multicast
		"255.255.255.255", // broadcast
		"::1",
		"::",
		"fc00::1",
		"fd12:3456:789a::1",
		"fe80::1",
		"ff02::1",
		"::ffff:127.0.0.1",
		"::ffff:169.254.169.254",
	}
	for _, raw := range blocked {
		ip := netip.MustParseAddr(raw)
		if !IsIPBlocked(ip, nil) {
			t.Errorf("expected IP %s to be blocked", raw)
		}
	}

	allowed := []string{
		"1.1.1.1",
		"8.8.8.8",
		"93.184.216.34",
		"2606:2800:220:1:248:1893:25c8:1946",
	}
	for _, raw := range allowed {
		ip := netip.MustParseAddr(raw)
		if IsIPBlocked(ip, nil) {
			t.Errorf("expected public IP %s to be allowed", raw)
		}
	}
}

func TestClientBlocksLoopbackAndDNSResolvingToLoopback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("secret"))
	}))
	defer srv.Close()

	cli := NewClient(Config{Timeout: 2 * time.Second})

	// Direct loopback IP must be blocked.
	if _, err := cli.Get(srv.URL); err == nil {
		t.Fatalf("expected request to loopback %s to be blocked", srv.URL)
	}

	// DNS name "localhost" resolving to 127.0.0.1 / ::1 must be blocked at dial time.
	localhostURL := strings.Replace(srv.URL, "127.0.0.1", "localhost", 1)
	if _, err := cli.Get(localhostURL); err == nil {
		t.Fatalf("expected request to localhost (%s) to be blocked", localhostURL)
	}
}

func TestClientBlocksNonHTTPSchemes(t *testing.T) {
	cli := NewClient(Config{Timeout: 2 * time.Second})
	for _, u := range []string{"file:///etc/passwd", "ftp://example.com/a", "gopher://1.1.1.1:70/"} {
		_, err := cli.Get(u)
		if err == nil || !errors.Is(err, ErrBlocked) {
			t.Errorf("expected ErrBlocked for %s, got %v", u, err)
		}
	}
}

func TestClientBlocksRedirectToLoopback(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("internal-metadata"))
	}))
	defer target.Close()

	// Allow only the redirector host (via a distinct loopback address or host allowlist)
	// and redirect to 127.0.0.1 which is NOT allowed.
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer redirector.Close()

	// Allow "localhost" so the initial hop succeeds, but redirect points to "127.0.0.1" (not in allowHosts, not in allowCIDRs).
	cli := NewClient(Config{
		AllowHosts: []string{"localhost"},
		Timeout:    2 * time.Second,
	})
	startURL := strings.Replace(redirector.URL, "127.0.0.1", "localhost", 1)
	resp, err := cli.Get(startURL)
	if err == nil {
		resp.Body.Close()
		t.Fatalf("expected redirect from localhost to 127.0.0.1 to be blocked")
	}
	if !errors.Is(err, ErrBlocked) {
		t.Fatalf("expected ErrBlocked on redirect to loopback, got: %v", err)
	}
}

func TestClientCapsRedirectsAndResponseSize(t *testing.T) {
	// Test redirect cap
	var loopSrv *httptest.Server
	loopSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, loopSrv.URL+"/next", http.StatusFound)
	}))
	defer loopSrv.Close()

	cli := NewClient(Config{
		AllowCIDRs:   []string{"127.0.0.0/8"},
		MaxRedirects: 2,
		Timeout:      2 * time.Second,
	})
	if _, err := cli.Get(loopSrv.URL); err == nil || !errors.Is(err, ErrBlocked) {
		t.Fatalf("expected ErrBlocked on excessive redirects, got %v", err)
	}

	// Test response size cap
	bigSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(strings.Repeat("A", 2048)))
	}))
	defer bigSrv.Close()

	smallCli := NewClient(Config{
		AllowCIDRs:       []string{"127.0.0.0/8"},
		MaxResponseBytes: 512,
		Timeout:          2 * time.Second,
	})
	resp, err := smallCli.Get(bigSrv.URL)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer resp.Body.Close()
	_, readErr := io.ReadAll(resp.Body)
	if readErr == nil || !errors.Is(readErr, ErrBlocked) {
		t.Fatalf("expected ErrBlocked when response exceeds MaxResponseBytes, got %v", readErr)
	}
}

func TestConfigFromEnvAllowlists(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	t.Setenv("GONDOLIER_EGRESS_ALLOW_CIDRS", "127.0.0.0/8")
	t.Setenv("GONDOLIER_EGRESS_ALLOW_HOSTS", "internal.example")

	cli := NewClientFromEnv()
	resp, err := cli.Get(srv.URL)
	if err != nil {
		t.Fatalf("expected allowlisted CIDR to succeed, got %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
}
