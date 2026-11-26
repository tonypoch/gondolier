package crypto

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

const envelopePrefix = "enc:v1:"

// Sealer performs AES-256-GCM authenticated encryption with key rotation support.
type Sealer struct {
	primaryID string
	primary   []byte
	keyring   map[string][]byte
}

// NewSealerFromEnv builds a Sealer from GONDOLIER_ENCRYPTION_KEY and optional GONDOLIER_ENCRYPTION_OLD_KEYS (comma-separated).
// If GONDOLIER_ENCRYPTION_KEY is empty, returns nil (encryption disabled).
func NewSealerFromEnv() *Sealer {
	raw := strings.TrimSpace(os.Getenv("GONDOLIER_ENCRYPTION_KEY"))
	if raw == "" {
		return nil
	}
	var old []string
	if oldRaw := strings.TrimSpace(os.Getenv("GONDOLIER_ENCRYPTION_OLD_KEYS")); oldRaw != "" {
		for _, part := range strings.Split(oldRaw, ",") {
			if s := strings.TrimSpace(part); s != "" {
				old = append(old, s)
			}
		}
	}
	return NewSealer(raw, old...)
}

// NewSealer creates a Sealer with a primary key and optional previous keys for decryption during rotation.
func NewSealer(primaryKey string, oldKeys ...string) *Sealer {
	pk := deriveKey32(primaryKey)
	pid := keyID(pk)
	ring := map[string][]byte{pid: pk}
	for _, ok := range oldKeys {
		if strings.TrimSpace(ok) == "" {
			continue
		}
		dk := deriveKey32(ok)
		ring[keyID(dk)] = dk
	}
	return &Sealer{
		primaryID: pid,
		primary:   pk,
		keyring:   ring,
	}
}

// Seal encrypts plaintext into an authenticated envelope string `enc:v1:<keyID>:<b64(nonce||ciphertext)>`.
// Empty strings or already-sealed values are returned as-is.
func (s *Sealer) Seal(plaintext string) (string, error) {
	if s == nil || plaintext == "" || IsSealed(plaintext) {
		return plaintext, nil
	}
	block, err := aes.NewCipher(s.primary)
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", err
	}
	ct := gcm.Seal(nonce, nonce, []byte(plaintext), []byte(envelopePrefix+s.primaryID))
	return envelopePrefix + s.primaryID + ":" + base64.StdEncoding.EncodeToString(ct), nil
}

// Open decrypts a sealed envelope string. Unsealed plaintext values are returned unchanged.
func (s *Sealer) Open(value string) (string, error) {
	if !IsSealed(value) {
		return value, nil
	}
	if s == nil {
		return "", errors.New("encrypted value encountered but GONDOLIER_ENCRYPTION_KEY is not configured")
	}
	rest := strings.TrimPrefix(value, envelopePrefix)
	kid, b64, ok := strings.Cut(rest, ":")
	if !ok || kid == "" || b64 == "" {
		return "", errors.New("malformed encrypted envelope")
	}
	key, found := s.keyring[kid]
	if !found {
		return "", fmt.Errorf("unknown encryption key id %q (provide it in GONDOLIER_ENCRYPTION_OLD_KEYS)", kid)
	}
	raw, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		return "", fmt.Errorf("decode encrypted payload: %w", err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	if len(raw) < gcm.NonceSize() {
		return "", errors.New("encrypted payload truncated")
	}
	nonce, ct := raw[:gcm.NonceSize()], raw[gcm.NonceSize():]
	pt, err := gcm.Open(nil, nonce, ct, []byte(envelopePrefix+kid))
	if err != nil {
		return "", fmt.Errorf("decrypt payload: %w", err)
	}
	return string(pt), nil
}

// IsSealed reports whether value is an encrypted envelope produced by Seal.
func IsSealed(value string) bool {
	return strings.HasPrefix(value, envelopePrefix)
}

// SealFromEnv encrypts plaintext when GONDOLIER_ENCRYPTION_KEY is configured, otherwise returns plaintext.
func SealFromEnv(plaintext string) (string, error) {
	s := NewSealerFromEnv()
	if s == nil {
		return plaintext, nil
	}
	return s.Seal(plaintext)
}

// OpenFromEnv decrypts value when it is a sealed envelope, otherwise returns value unchanged.
func OpenFromEnv(value string) (string, error) {
	if !IsSealed(value) {
		return value, nil
	}
	return NewSealerFromEnv().Open(value)
}

func deriveKey32(raw string) []byte {
	trimmed := strings.TrimSpace(raw)
	if b, err := base64.StdEncoding.DecodeString(trimmed); err == nil && len(b) == 32 {
		return b
	}
	if b, err := hex.DecodeString(trimmed); err == nil && len(b) == 32 {
		return b
	}
	sum := sha256.Sum256([]byte(trimmed))
	return sum[:]
}

func keyID(key []byte) string {
	sum := sha256.Sum256(key)
	return hex.EncodeToString(sum[:4])
}
