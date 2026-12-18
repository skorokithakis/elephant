package client_test

import (
	"crypto/ed25519"
	"crypto/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/skorokithakis/elephant/internal/client"
	"github.com/skorokithakis/elephant/internal/operator"
)

func writeConfigFile(t *testing.T, directory, content string) string {
	t.Helper()
	configPath := filepath.Join(directory, "client.json")
	if err := os.WriteFile(configPath, []byte(content), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return configPath
}

func TestLoadConfigCanonicalizesServerEntries(t *testing.T) {
	root := t.TempDir()
	publicKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	configPath := writeConfigFile(t, root, `{
		"servers": [
			{
				"url": "HTTPS://Example.COM:443/archive/",
				"public_key": "`+operator.EncodePublicKey(publicKey)+`",
				"storage_dir": "server-a",
				"allocated_bytes": 1000,
				"upload_bytes_per_second": 100,
				"download_bytes_per_second": 200,
				"listen_address": "[::1]:6881"
			},
			{
				"url": "https://second.example",
				"storage_dir": "server-b",
				"allocated_bytes": 2000,
				"upload_bytes_per_second": 300,
				"download_bytes_per_second": 400,
				"listen_address": ":0"
			}
		]
	}`)
	config, err := client.LoadConfig(configPath)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if len(config.Servers) != 2 {
		t.Fatalf("servers = %d, want 2", len(config.Servers))
	}
	first := config.Servers[0]
	if first.URL != "https://example.com/archive" {
		t.Fatalf("first URL = %q", first.URL)
	}
	if string(first.PublicKey) != string(publicKey) {
		t.Fatal("first public key differs")
	}
	expectedFirstStorage, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatalf("resolve temp root: %v", err)
	}
	expectedFirstStorage = filepath.Join(expectedFirstStorage, "server-a")
	if first.StorageDir != expectedFirstStorage {
		t.Fatalf("first storage = %q, want %q", first.StorageDir, expectedFirstStorage)
	}
	if first.AllocatedBytes != 1000 || first.UploadBytesPerSecond != 100 ||
		first.DownloadBytesPerSecond != 200 || first.ListenAddress != "[::1]:6881" {
		t.Fatalf("first server = %+v", first)
	}
	if config.Servers[1].PublicKey != nil {
		t.Fatal("unpinned server has a public key")
	}
	if config.Servers[1].ListenAddress != ":0" {
		t.Fatalf("second listen address = %q", config.Servers[1].ListenAddress)
	}
}

func TestLoadConfigRejectsInvalidEntries(t *testing.T) {
	baseServer := `{
		"url": "https://example.com",
		"storage_dir": "store",
		"allocated_bytes": 1000,
		"upload_bytes_per_second": 100,
		"download_bytes_per_second": 200,
		"listen_address": "127.0.0.1:6881"
	}`
	cases := []struct {
		name    string
		content string
	}{
		{name: "missing servers", content: `{}`},
		{name: "empty servers", content: `{"servers": []}`},
		{name: "unknown field", content: `{"servers": [], "extra": true}`},
		{name: "trailing json", content: `{"servers": []} {}`},
		{name: "missing field", content: `{"servers": [{"url": "https://example.com"}]}`},
		{name: "null field", content: `{"servers": [{` +
			`"url": null, "storage_dir": "store", "allocated_bytes": 1000,` +
			`"upload_bytes_per_second": 100, "download_bytes_per_second": 200,` +
			`"listen_address": "127.0.0.1:6881"}]}`},
		{name: "plain http", content: `{"servers": [{` +
			`"url": "http://example.com", "storage_dir": "store", "allocated_bytes": 1000,` +
			`"upload_bytes_per_second": 100, "download_bytes_per_second": 200,` +
			`"listen_address": "127.0.0.1:6881"}]}`},
		{name: "url query", content: `{"servers": [{` +
			`"url": "https://example.com/?x=1", "storage_dir": "store", "allocated_bytes": 1000,` +
			`"upload_bytes_per_second": 100, "download_bytes_per_second": 200,` +
			`"listen_address": "127.0.0.1:6881"}]}`},
		{name: "bad public key", content: `{"servers": [{` +
			`"url": "https://example.com", "public_key": "bad", "storage_dir": "store",` +
			`"allocated_bytes": 1000, "upload_bytes_per_second": 100,` +
			`"download_bytes_per_second": 200, "listen_address": "127.0.0.1:6881"}]}`},
		{name: "null public key", content: `{"servers": [{` +
			`"url": "https://example.com", "public_key": null, "storage_dir": "store",` +
			`"allocated_bytes": 1000, "upload_bytes_per_second": 100,` +
			`"download_bytes_per_second": 200, "listen_address": "127.0.0.1:6881"}]}`},
		{name: "zero quota", content: `{"servers": [{` +
			`"url": "https://example.com", "storage_dir": "store", "allocated_bytes": 0,` +
			`"upload_bytes_per_second": 100, "download_bytes_per_second": 200,` +
			`"listen_address": "127.0.0.1:6881"}]}`},
		{name: "zero upload limit", content: `{"servers": [{` +
			`"url": "https://example.com", "storage_dir": "store", "allocated_bytes": 1000,` +
			`"upload_bytes_per_second": 0, "download_bytes_per_second": 200,` +
			`"listen_address": "127.0.0.1:6881"}]}`},
		{name: "zero download limit", content: `{"servers": [{` +
			`"url": "https://example.com", "storage_dir": "store", "allocated_bytes": 1000,` +
			`"upload_bytes_per_second": 100, "download_bytes_per_second": 0,` +
			`"listen_address": "127.0.0.1:6881"}]}`},
		{name: "bad listener", content: `{"servers": [{` +
			`"url": "https://example.com", "storage_dir": "store", "allocated_bytes": 1000,` +
			`"upload_bytes_per_second": 100, "download_bytes_per_second": 200,` +
			`"listen_address": "missing-port"}]}`},
		{name: "duplicate URL alias", content: `{"servers": [` + baseServer + `, {` +
			`"url": "HTTPS://EXAMPLE.COM:443/", "storage_dir": "other", "allocated_bytes": 1000,` +
			`"upload_bytes_per_second": 100, "download_bytes_per_second": 200,` +
			`"listen_address": "127.0.0.1:6882"}]}`},
		{name: "duplicate listener", content: `{"servers": [` + baseServer + `, {` +
			`"url": "https://other.example", "storage_dir": "other", "allocated_bytes": 1000,` +
			`"upload_bytes_per_second": 100, "download_bytes_per_second": 200,` +
			`"listen_address": "127.0.0.1:6881"}]}`},
		{name: "same storage", content: `{"servers": [` + baseServer + `, {` +
			`"url": "https://other.example", "storage_dir": "store", "allocated_bytes": 1000,` +
			`"upload_bytes_per_second": 100, "download_bytes_per_second": 200,` +
			`"listen_address": "127.0.0.1:6882"}]}`},
		{name: "nested storage", content: `{"servers": [` + baseServer + `, {` +
			`"url": "https://other.example", "storage_dir": "store/inner", "allocated_bytes": 1000,` +
			`"upload_bytes_per_second": 100, "download_bytes_per_second": 200,` +
			`"listen_address": "127.0.0.1:6882"}]}`},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			root := t.TempDir()
			configPath := writeConfigFile(t, root, testCase.content)
			if _, err := client.LoadConfig(configPath); err == nil {
				t.Fatal("invalid configuration was accepted")
			}
		})
	}
}

func TestLoadConfigRejectsSymlinkedStorageAlias(t *testing.T) {
	root := t.TempDir()
	realStore := filepath.Join(root, "real-store")
	if err := os.Mkdir(realStore, 0o755); err != nil {
		t.Fatalf("create storage: %v", err)
	}
	alias := filepath.Join(root, "alias-store")
	if err := os.Symlink(realStore, alias); err != nil {
		t.Fatalf("create alias: %v", err)
	}
	configPath := writeConfigFile(t, root, `{"servers": [
		{
			"url": "https://one.example",
			"storage_dir": "real-store",
			"allocated_bytes": 1000,
			"upload_bytes_per_second": 100,
			"download_bytes_per_second": 200,
			"listen_address": "127.0.0.1:6881"
		},
		{
			"url": "https://two.example",
			"storage_dir": "alias-store",
			"allocated_bytes": 1000,
			"upload_bytes_per_second": 100,
			"download_bytes_per_second": 200,
			"listen_address": "127.0.0.1:6882"
		}
	]}`)
	_, err := client.LoadConfig(configPath)
	if err == nil || !strings.Contains(err.Error(), "overlaps") {
		t.Fatalf("symlinked storage alias error = %v", err)
	}
}
