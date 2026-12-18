package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/skorokithakis/elephant/internal/client"
)

func disableClientNetwork() client.NodeOptions {
	return client.NodeOptions{
		DisableDHT:            true,
		DisableTrackers:       true,
		DisablePortForwarding: true,
	}
}

func TestClientCommandInitializesConfiguredStorage(t *testing.T) {
	root := t.TempDir()
	configPath := filepath.Join(root, "client.json")
	config := `{"servers": [
		{
			"url": "https://one.example",
			"storage_dir": "store-one",
			"allocated_bytes": 1000,
			"upload_bytes_per_second": 100,
			"download_bytes_per_second": 200,
			"listen_address": "127.0.0.1:0"
		},
		{
			"url": "https://two.example",
			"storage_dir": "store-two",
			"allocated_bytes": 2000,
			"upload_bytes_per_second": 300,
			"download_bytes_per_second": 400,
			"listen_address": "127.0.0.1:0"
		}
	]}`
	if err := os.WriteFile(configPath, []byte(config), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := runClientWithOptions(ctx, []string{"-config", configPath}, disableClientNetwork()); err != nil {
		t.Fatalf("run client: %v", err)
	}
	for _, directory := range []string{"store-one", "store-two"} {
		if _, err := os.Stat(filepath.Join(root, directory, client.MarkerFileName)); err != nil {
			t.Fatalf("marker in %s missing: %v", directory, err)
		}
	}
}

func TestClientCommandValidatesConfiguration(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := runClientWithOptions(ctx, nil, disableClientNetwork()); err == nil {
		t.Fatal("client without configuration succeeded")
	}
	if err := runClientWithOptions(ctx, []string{"-config", filepath.Join(t.TempDir(), "missing.json")}, disableClientNetwork()); err == nil {
		t.Fatal("client with missing configuration succeeded")
	}
}
