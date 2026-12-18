package operator_test

import (
	"bytes"
	"crypto/ed25519"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/skorokithakis/elephant/internal/operator"
)

func TestKeyEncodingRoundTrip(t *testing.T) {
	publicKey, privateKey, err := operator.GenerateKeyPair()
	if err != nil {
		t.Fatalf("generate key pair: %v", err)
	}
	parsedPublic, err := operator.ParsePublicKey(operator.EncodePublicKey(publicKey))
	if err != nil {
		t.Fatalf("parse public key: %v", err)
	}
	if !bytes.Equal(parsedPublic, publicKey) {
		t.Fatal("parsed public key differs from generated key")
	}
	parsedPrivate, err := operator.ParsePrivateKey(operator.EncodePrivateKey(privateKey))
	if err != nil {
		t.Fatalf("parse private key: %v", err)
	}
	if !bytes.Equal(parsedPrivate, privateKey) {
		t.Fatal("parsed private key differs from generated key")
	}
	derivedPublic := privateKey.Public().(ed25519.PublicKey)
	if !bytes.Equal(derivedPublic, publicKey) {
		t.Fatal("private key public half differs from generated public key")
	}
}

func TestParseKeyRejectsMalformedInput(t *testing.T) {
	if _, err := operator.ParsePublicKey(strings.Repeat("a", 63)); err == nil {
		t.Fatal("short public key accepted")
	}
	if _, err := operator.ParsePublicKey(strings.Repeat("z", 64)); err == nil {
		t.Fatal("non-hex public key accepted")
	}
	if _, err := operator.ParsePrivateKey([]byte(strings.Repeat("a", 64))); err == nil {
		t.Fatal("short private key accepted")
	}
	_, privateKey, err := operator.GenerateKeyPair()
	if err != nil {
		t.Fatalf("generate key pair: %v", err)
	}
	mismatched := append([]byte(nil), privateKey...)
	mismatched[ed25519.SeedSize] ^= 0xff
	if _, err := operator.ParsePrivateKey(operator.EncodePrivateKey(mismatched)); err == nil {
		t.Fatal("private key with mismatched public half accepted")
	}
}

func TestWritePrivateKeyFileIsPrivateAndDoesNotOverwrite(t *testing.T) {
	_, privateKey, err := operator.GenerateKeyPair()
	if err != nil {
		t.Fatalf("generate key pair: %v", err)
	}
	path := filepath.Join(t.TempDir(), "operator.key")
	if err := operator.WritePrivateKeyFile(path, privateKey); err != nil {
		t.Fatalf("write private key: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat private key: %v", err)
	}
	if info.Mode().Perm()&0o077 != 0 {
		t.Fatalf("private key mode = %o, want no group or other permissions", info.Mode().Perm())
	}
	stored, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read private key: %v", err)
	}
	parsed, err := operator.ParsePrivateKey(stored)
	if err != nil {
		t.Fatalf("parse stored private key: %v", err)
	}
	if !bytes.Equal(parsed, privateKey) {
		t.Fatal("stored private key differs from generated key")
	}

	_, otherPrivateKey, err := operator.GenerateKeyPair()
	if err != nil {
		t.Fatalf("generate second key pair: %v", err)
	}
	if err := operator.WritePrivateKeyFile(path, otherPrivateKey); err == nil {
		t.Fatal("existing private key file was overwritten")
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read private key after refused overwrite: %v", err)
	}
	if !bytes.Equal(after, stored) {
		t.Fatal("existing private key changed after refused overwrite")
	}
}

func TestWritePrivateKeyFileRejectsMissingDirectory(t *testing.T) {
	_, privateKey, err := operator.GenerateKeyPair()
	if err != nil {
		t.Fatalf("generate key pair: %v", err)
	}
	if err := operator.WritePrivateKeyFile(filepath.Join(t.TempDir(), "missing", "operator.key"), privateKey); err == nil {
		t.Fatal("missing directory accepted")
	}
}
