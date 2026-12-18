package main

import (
	"bytes"
	"crypto/ed25519"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/skorokithakis/elephant/internal/operator"
)

func TestKeygenCommandWritesPrivateKeyAndPrintsPublicKey(t *testing.T) {
	privatePath := filepath.Join(t.TempDir(), "operator.key")
	var output bytes.Buffer
	if err := runKeygen([]string{"-private", privatePath}, &output); err != nil {
		t.Fatalf("keygen: %v", err)
	}
	stored, err := os.ReadFile(privatePath)
	if err != nil {
		t.Fatalf("read private key: %v", err)
	}
	privateKey, err := operator.ParsePrivateKey(stored)
	if err != nil {
		t.Fatalf("parse private key: %v", err)
	}
	expectedPublic := operator.EncodePublicKey(privateKey.Public().(ed25519.PublicKey))
	if strings.TrimSpace(output.String()) != expectedPublic {
		t.Fatalf("public key output = %q, want %q", output.String(), expectedPublic)
	}
	info, err := os.Stat(privatePath)
	if err != nil {
		t.Fatalf("stat private key: %v", err)
	}
	if info.Mode().Perm()&0o077 != 0 {
		t.Fatalf("private key mode = %o, want no group or other permissions", info.Mode().Perm())
	}

	var secondOutput bytes.Buffer
	if err := runKeygen([]string{"-private", privatePath}, &secondOutput); err == nil {
		t.Fatal("keygen overwrote existing private key")
	}
	if secondOutput.Len() != 0 {
		t.Fatalf("failed keygen printed public key: %q", secondOutput.String())
	}
}

func TestKeygenCommandRequiresPrivatePath(t *testing.T) {
	var output bytes.Buffer
	if err := runKeygen(nil, &output); err == nil {
		t.Fatal("keygen without private path succeeded")
	}
	if err := runKeygen([]string{"extra"}, &output); err == nil {
		t.Fatal("keygen with positional argument succeeded")
	}
}
