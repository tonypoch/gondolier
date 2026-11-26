package httpx

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	HeaderInternalTimestamp = "X-Gondolier-Internal-Timestamp"
	HeaderInternalSig       = "X-Gondolier-Internal-Sig"
	internalAuthSkewSec     = 60
)

func internalAuthSecret() string {
	return strings.TrimSpace(os.Getenv("GONDOLIER_INTERNAL_AUTH_SECRET"))
}

// InternalAuthEnabled reports whether service-to-service HMAC authentication is enabled.
func InternalAuthEnabled() bool {
	return internalAuthSecret() != ""
}

// SignInternalRequest attaches HMAC-SHA256 internal authentication headers when GONDOLIER_INTERNAL_AUTH_SECRET is set.
func SignInternalRequest(req *http.Request) {
	secret := internalAuthSecret()
	if secret == "" || req == nil {
		return
	}
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	user := req.Header.Get(HeaderUser)
	sig := computeInternalSig(secret, req.Method, req.URL.Path, ts, user)
	req.Header.Set(HeaderInternalTimestamp, ts)
	req.Header.Set(HeaderInternalSig, "sha256="+sig)
}

// VerifyInternalRequest verifies internal HMAC headers when GONDOLIER_INTERNAL_AUTH_SECRET is set.
// Edge services (dogana, piazza) and health/metrics probes are exempt.
func VerifyInternalRequest(serviceName string, r *http.Request) error {
	secret := internalAuthSecret()
	if secret == "" {
		return nil
	}
	if serviceName == "dogana" || serviceName == "piazza" {
		return nil
	}
	if r.URL.Path == "/health" || r.URL.Path == "/metrics" {
		return nil
	}

	tsRaw := strings.TrimSpace(r.Header.Get(HeaderInternalTimestamp))
	sigRaw := strings.TrimSpace(r.Header.Get(HeaderInternalSig))
	if tsRaw == "" || sigRaw == "" {
		return fmt.Errorf("missing internal service authentication headers")
	}
	ts, err := strconv.ParseInt(tsRaw, 10, 64)
	if err != nil {
		return fmt.Errorf("invalid internal auth timestamp")
	}
	now := time.Now().Unix()
	if now-ts > internalAuthSkewSec || ts-now > internalAuthSkewSec {
		return fmt.Errorf("internal auth timestamp outside allowed window")
	}
	providedHex := strings.TrimPrefix(sigRaw, "sha256=")
	provided, err := hex.DecodeString(providedHex)
	if err != nil {
		return fmt.Errorf("invalid internal auth signature encoding")
	}
	expectedHex := computeInternalSig(secret, r.Method, r.URL.Path, tsRaw, r.Header.Get(HeaderUser))
	expected, _ := hex.DecodeString(expectedHex)
	if !hmac.Equal(provided, expected) {
		return fmt.Errorf("invalid internal service signature")
	}
	return nil
}

func computeInternalSig(secret, method, path, ts, user string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(strings.ToUpper(method)))
	mac.Write([]byte("\n"))
	mac.Write([]byte(path))
	mac.Write([]byte("\n"))
	mac.Write([]byte(ts))
	mac.Write([]byte("\n"))
	mac.Write([]byte(user))
	return hex.EncodeToString(mac.Sum(nil))
}
