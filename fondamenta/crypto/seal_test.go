package crypto

import (
	"strings"
	"testing"
)

func TestSealerRoundTripAndKeyRotation(t *testing.T) {
	s1 := NewSealer("initial-master-key-v1")
	sealed, err := s1.Seal("kube-bearer-token-123")
	if err != nil {
		t.Fatalf("seal failed: %v", err)
	}
	if !IsSealed(sealed) || strings.Contains(sealed, "kube-bearer-token-123") {
		t.Fatalf("expected opaque sealed envelope, got %q", sealed)
	}

	got, err := s1.Open(sealed)
	if err != nil || got != "kube-bearer-token-123" {
		t.Fatalf("open failed: got=%q err=%v", got, err)
	}

	// Rotate to a new primary key while keeping old key in keyring.
	s2 := NewSealer("rotated-master-key-v2", "initial-master-key-v1")
	got2, err := s2.Open(sealed)
	if err != nil || got2 != "kube-bearer-token-123" {
		t.Fatalf("open with rotated keyring failed: got=%q err=%v", got2, err)
	}

	// Without old key, decryption must fail.
	s3 := NewSealer("unrelated-key-v3")
	if _, err := s3.Open(sealed); err == nil {
		t.Fatalf("expected error decrypting with unknown key")
	}

	// Plaintext passthrough when unsealed.
	if pt, err := s3.Open("plain-value"); err != nil || pt != "plain-value" {
		t.Fatalf("expected plaintext passthrough, got %q err=%v", pt, err)
	}
}
