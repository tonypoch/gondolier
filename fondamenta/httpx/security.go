package httpx

import (
	"math"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// HeaderCSRFToken is the double-submit CSRF token header for cookie-authenticated requests.
	HeaderCSRFToken = "X-CSRF-Token"
	// DefaultMaxBodyBytes caps incoming request bodies at 10 MiB by default.
	DefaultMaxBodyBytes = 10 << 20
)

// PiazzaCSP is the strict Content-Security-Policy for Piazza's Web UI (no inline scripts or eval).
const PiazzaCSP = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; font-src 'self'; object-src 'none'; base-uri 'self'; form-action 'self'; frame-ancestors 'none'"

// APICSP is the strict Content-Security-Policy applied to JSON API microservices.
const APICSP = "default-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"

// IsHTTPS reports whether the request arrived over TLS or via an HTTPS reverse proxy.
func IsHTTPS(r *http.Request) bool {
	if r.TLS != nil {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")), "https")
}

// MaxBodyBytes returns the configured request body limit from GONDOLIER_MAX_BODY_BYTES.
func MaxBodyBytes() int64 {
	if raw := strings.TrimSpace(os.Getenv("GONDOLIER_MAX_BODY_BYTES")); raw != "" {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n > 0 {
			return n
		}
	}
	return DefaultMaxBodyBytes
}

// NewServer constructs an *http.Server with hardened timeouts and header limits.
// WriteTimeout is intentionally 0 so long-lived SSE /stream connections are not cut off.
func NewServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}
}

func applySecurityHeaders(w http.ResponseWriter, r *http.Request, serviceName string) {
	h := w.Header()
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("X-Frame-Options", "DENY")
	h.Set("Referrer-Policy", "strict-origin-when-cross-origin")
	h.Set("Permissions-Policy", "geolocation=(), microphone=(), camera=()")
	h.Set("Cross-Origin-Opener-Policy", "same-origin")
	h.Set("Cross-Origin-Resource-Policy", "same-origin")
	if serviceName == "piazza" {
		h.Set("Content-Security-Policy", PiazzaCSP)
	} else {
		h.Set("Content-Security-Policy", APICSP)
	}
	if IsHTTPS(r) {
		h.Set("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
	}
}

// AllowedCORSOrigins parses GONDOLIER_CORS_ALLOWED_ORIGINS into a normalized list.
func AllowedCORSOrigins() []string {
	raw := strings.TrimSpace(os.Getenv("GONDOLIER_CORS_ALLOWED_ORIGINS"))
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimRight(strings.TrimSpace(p), "/")
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

// applyCORS enforces GONDOLIER_CORS_ALLOWED_ORIGINS and never emits '*' with credentials.
// It returns true if the request was fully handled (e.g., OPTIONS preflight).
func applyCORS(w http.ResponseWriter, r *http.Request) bool {
	origin := strings.TrimRight(strings.TrimSpace(r.Header.Get("Origin")), "/")
	allowed := AllowedCORSOrigins()

	matched := false
	wildcard := false
	if origin != "" {
		for _, a := range allowed {
			if a == "*" {
				wildcard = true
			} else if strings.EqualFold(a, origin) {
				matched = true
				break
			}
		}
		if matched {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Access-Control-Allow-Credentials", "true")
			w.Header().Add("Vary", "Origin")
		} else if wildcard {
			// Never send Access-Control-Allow-Credentials with wildcard '*'.
			w.Header().Set("Access-Control-Allow-Origin", "*")
		}
	}

	if matched || wildcard {
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-GONDOLIER-USER, X-Request-Id, X-CSRF-Token")
	}

	if r.Method == http.MethodOptions {
		if origin != "" && !matched && !wildcard {
			WriteError(w, http.StatusForbidden, "origin not allowed")
			return true
		}
		w.WriteHeader(http.StatusNoContent)
		return true
	}
	return false
}

// ClientIP extracts the client IP address from the request.
func ClientIP(r *http.Request) string {
	if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
		first := strings.TrimSpace(strings.Split(xff, ",")[0])
		if first != "" {
			return first
		}
	}
	if xri := strings.TrimSpace(r.Header.Get("X-Real-IP")); xri != "" {
		return xri
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil && host != "" {
		return host
	}
	return r.RemoteAddr
}

// RateLimiter implements a per-key token-bucket rate limiter.
type RateLimiter struct {
	mu       sync.Mutex
	rate     float64 // tokens per second
	burst    float64
	buckets  map[string]*tokenBucket
	lastPrun time.Time
}

type tokenBucket struct {
	tokens   float64
	lastSeen time.Time
}

// NewRateLimiter creates a token-bucket limiter allowing ratePerSec tokens/sec with given burst.
func NewRateLimiter(ratePerSec float64, burst int) *RateLimiter {
	if ratePerSec <= 0 {
		ratePerSec = 1
	}
	if burst <= 0 {
		burst = 1
	}
	return &RateLimiter{
		rate:     ratePerSec,
		burst:    float64(burst),
		buckets:  make(map[string]*tokenBucket),
		lastPrun: time.Now(),
	}
}

// Allow consumes one token for key, returning whether the request is allowed and a Retry-After seconds hint.
func (rl *RateLimiter) Allow(key string) (bool, int) {
	now := time.Now()
	rl.mu.Lock()
	defer rl.mu.Unlock()

	if now.Sub(rl.lastPrun) > 5*time.Minute {
		for k, b := range rl.buckets {
			if now.Sub(b.lastSeen) > 10*time.Minute {
				delete(rl.buckets, k)
			}
		}
		rl.lastPrun = now
	}

	b, ok := rl.buckets[key]
	if !ok {
		b = &tokenBucket{tokens: rl.burst, lastSeen: now}
		rl.buckets[key] = b
	} else {
		elapsed := now.Sub(b.lastSeen).Seconds()
		b.tokens = math.Min(rl.burst, b.tokens+elapsed*rl.rate)
		b.lastSeen = now
	}

	if b.tokens >= 1.0 {
		b.tokens -= 1.0
		return true, 0
	}
	wait := int(math.Ceil((1.0 - b.tokens) / rl.rate))
	if wait < 1 {
		wait = 1
	}
	return false, wait
}
