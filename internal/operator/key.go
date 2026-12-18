// Package operator handles operator Ed25519 key encoding and storage.
package operator

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// GenerateKeyPair creates a new Ed25519 operator key pair.
func GenerateKeyPair() (ed25519.PublicKey, ed25519.PrivateKey, error) {
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("generate Ed25519 key: %w", err)
	}
	return publicKey, privateKey, nil
}

// EncodePublicKey returns the lowercase hexadecimal encoding of a public key.
func EncodePublicKey(publicKey ed25519.PublicKey) string {
	return hex.EncodeToString(publicKey)
}

// ParsePublicKey decodes a hexadecimal Ed25519 public key.
func ParsePublicKey(encoded string) (ed25519.PublicKey, error) {
	raw, err := hex.DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("invalid operator public key: %w", err)
	}
	if len(raw) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("invalid operator public key length %d, want %d bytes", len(raw), ed25519.PublicKeySize)
	}
	return ed25519.PublicKey(raw), nil
}

// EncodePrivateKey returns the lowercase hexadecimal encoding of a private key.
func EncodePrivateKey(privateKey ed25519.PrivateKey) []byte {
	return []byte(hex.EncodeToString(privateKey) + "\n")
}

// ParsePrivateKey decodes a hexadecimal Ed25519 private key.
func ParsePrivateKey(data []byte) (ed25519.PrivateKey, error) {
	raw, err := hex.DecodeString(strings.TrimSpace(string(data)))
	if err != nil {
		return nil, fmt.Errorf("invalid operator private key: %w", err)
	}
	if len(raw) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("invalid operator private key length %d, want %d bytes", len(raw), ed25519.PrivateKeySize)
	}
	privateKey := ed25519.PrivateKey(raw)
	derived := ed25519.NewKeyFromSeed(privateKey.Seed())
	if !bytes.Equal(derived[ed25519.SeedSize:], privateKey[ed25519.SeedSize:]) {
		return nil, errors.New("operator private key does not match its public half")
	}
	return privateKey, nil
}

// WritePrivateKeyFile writes a private key to a new file readable only by its owner.
func WritePrivateKeyFile(path string, privateKey ed25519.PrivateKey) error {
	if path == "" {
		return errors.New("private key path is empty")
	}
	if len(privateKey) != ed25519.PrivateKeySize {
		return errors.New("private key is not an Ed25519 private key")
	}
	// O_EXCL prevents overwriting an existing key and refuses symlinks at the path.
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("create private key file: %w", err)
	}
	removeOnError := func() {
		file.Close()
		os.Remove(path)
	}
	if _, err := file.Write(EncodePrivateKey(privateKey)); err != nil {
		removeOnError()
		return fmt.Errorf("write private key file: %w", err)
	}
	if err := file.Sync(); err != nil {
		removeOnError()
		return fmt.Errorf("sync private key file: %w", err)
	}
	if err := file.Close(); err != nil {
		os.Remove(path)
		return fmt.Errorf("close private key file: %w", err)
	}
	if err := syncDirectory(filepath.Dir(path)); err != nil {
		os.Remove(path)
		return fmt.Errorf("sync private key directory: %w", err)
	}
	return nil
}

func syncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}
