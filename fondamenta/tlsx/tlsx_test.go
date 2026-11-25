package tlsx

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type testPKI struct {
	caCert *x509.Certificate
	caKey  *ecdsa.PrivateKey
	caPEM  []byte
}

func newTestPKI(t *testing.T, cn string) *testPKI {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	return &testPKI{caCert: cert, caKey: key, caPEM: caPEM}
}

func (p *testPKI) issueCert(t *testing.T, cn string, serial int64, isClient bool) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ext := []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	if isClient {
		ext = append(ext, x509.ExtKeyUsageClientAuth)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  ext,
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, p.caCert, &key.PublicKey, p.caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

func TestMTLSHandshakeAndHotReload(t *testing.T) {
	dir := t.TempDir()
	pki := newTestPKI(t, "gondolier-test-ca")
	roguePKI := newTestPKI(t, "rogue-ca")

	caPath := filepath.Join(dir, "ca.crt")
	srvCertPath := filepath.Join(dir, "server.crt")
	srvKeyPath := filepath.Join(dir, "server.key")
	cliCertPath := filepath.Join(dir, "client.crt")
	cliKeyPath := filepath.Join(dir, "client.key")
	rogueCertPath := filepath.Join(dir, "rogue.crt")
	rogueKeyPath := filepath.Join(dir, "rogue.key")

	srvCert1, srvKey1 := pki.issueCert(t, "dogana-v1", 10, false)
	cliCert, cliKey := pki.issueCert(t, "piazza-client", 20, true)
	rogueCert, rogueKey := roguePKI.issueCert(t, "rogue-client", 30, true)

	_ = os.WriteFile(caPath, pki.caPEM, 0o600)
	_ = os.WriteFile(srvCertPath, srvCert1, 0o600)
	_ = os.WriteFile(srvKeyPath, srvKey1, 0o600)
	_ = os.WriteFile(cliCertPath, cliCert, 0o600)
	_ = os.WriteFile(cliKeyPath, cliKey, 0o600)
	_ = os.WriteFile(rogueCertPath, rogueCert, 0o600)
	_ = os.WriteFile(rogueKeyPath, rogueKey, 0o600)

	srvTLS, reloader, err := ServerTLSConfig(Config{
		CertFile:   srvCertPath,
		KeyFile:    srvKeyPath,
		CAFile:     caPath,
		ClientAuth: "require",
	})
	if err != nil {
		t.Fatalf("ServerTLSConfig: %v", err)
	}
	if srvTLS.MinVersion != tls.VersionTLS12 {
		t.Fatalf("expected MinVersion TLS 1.2")
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			cn := ""
			if r.TLS != nil && len(r.TLS.PeerCertificates) > 0 {
				cn = r.TLS.PeerCertificates[0].Subject.CommonName
			}
			_, _ = w.Write([]byte("hello:" + cn))
		}),
		TLSConfig: srvTLS,
	}
	tlsLn := tls.NewListener(ln, srvTLS)
	go func() { _ = srv.Serve(tlsLn) }()
	t.Cleanup(func() { _ = srv.Close() })
	serverURL := "https://" + ln.Addr().String()

	// 1. Client without client cert must fail mTLS handshake.
	noCertTLS, _, err := ClientTLSConfig(Config{CAFile: caPath})
	if err != nil {
		t.Fatal(err)
	}
	noCertCli := &http.Client{Transport: &http.Transport{TLSClientConfig: noCertTLS}}
	if _, err := noCertCli.Get(serverURL); err == nil {
		t.Fatalf("expected mTLS handshake to fail without client cert")
	}

	// 2. Client with rogue CA cert must fail mTLS handshake.
	rogueTLS, _, err := ClientTLSConfig(Config{CAFile: caPath, CertFile: rogueCertPath, KeyFile: rogueKeyPath})
	if err != nil {
		t.Fatal(err)
	}
	rogueCli := &http.Client{Transport: &http.Transport{TLSClientConfig: rogueTLS}}
	if _, err := rogueCli.Get(serverURL); err == nil {
		t.Fatalf("expected mTLS handshake to fail with untrusted client cert")
	}

	// 3. Valid mTLS client succeeds and sees server cert CN "dogana-v1".
	goodTLS, _, err := ClientTLSConfig(Config{CAFile: caPath, CertFile: cliCertPath, KeyFile: cliKeyPath})
	if err != nil {
		t.Fatal(err)
	}
	goodCli := &http.Client{Transport: &http.Transport{TLSClientConfig: goodTLS}}
	resp, err := goodCli.Get(serverURL)
	if err != nil {
		t.Fatalf("expected valid mTLS handshake to succeed: %v", err)
	}
	if resp.TLS == nil || len(resp.TLS.PeerCertificates) == 0 || resp.TLS.PeerCertificates[0].Subject.CommonName != "dogana-v1" {
		t.Fatalf("expected server CN dogana-v1, got %+v", resp.TLS)
	}
	resp.Body.Close()

	// 4. Hot-reload server certificate on disk without restarting server.
	srvCert2, srvKey2 := pki.issueCert(t, "dogana-v2", 11, false)
	future := time.Now().Add(2 * time.Second)
	_ = os.WriteFile(srvCertPath, srvCert2, 0o600)
	_ = os.WriteFile(srvKeyPath, srvKey2, 0o600)
	_ = os.Chtimes(srvCertPath, future, future)
	_ = os.Chtimes(srvKeyPath, future, future)
	reloader.ForceCheck()

	// Force a new TCP/TLS connection (DisableKeepAlives) to observe the rotated cert.
	goodCli2 := &http.Client{Transport: &http.Transport{TLSClientConfig: goodTLS, DisableKeepAlives: true}}
	resp2, err := goodCli2.Get(serverURL)
	if err != nil {
		t.Fatalf("handshake after cert hot-reload failed: %v", err)
	}
	defer resp2.Body.Close()
	if got := resp2.TLS.PeerCertificates[0].Subject.CommonName; got != "dogana-v2" {
		t.Fatalf("expected hot-reloaded server CN dogana-v2, got %q", got)
	}
}
