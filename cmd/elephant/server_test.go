package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"path/filepath"
	"testing"

	"github.com/skorokithakis/elephant/internal/operator"
)

func TestServerCommandValidatesConfiguration(t *testing.T) {
	if err := run([]string{"server"}); err == nil {
		t.Fatal("server without public key succeeded")
	}
	if err := run([]string{"server", "-public-key", "not-a-key"}); err == nil {
		t.Fatal("server with invalid public key succeeded")
	}
	publicKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate public key: %v", err)
	}
	err = run([]string{
		"server",
		"-catalogue", filepath.Join(t.TempDir(), "missing.db"),
		"-seed", filepath.Join(t.TempDir(), "seed"),
		"-torrents", filepath.Join(t.TempDir(), "torrents"),
		"-public-key", operator.EncodePublicKey(publicKey),
	})
	if err == nil {
		t.Fatal("server with missing paths succeeded")
	}
}
