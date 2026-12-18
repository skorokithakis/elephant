package client_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/skorokithakis/elephant/internal/client"
)

func testServer(storageDir, serverURL string) client.ServerConfig {
	return client.ServerConfig{
		URL:                    serverURL,
		StorageDir:             storageDir,
		AllocatedBytes:         1000,
		UploadBytesPerSecond:   100,
		DownloadBytesPerSecond: 200,
		ListenAddress:          "127.0.0.1:6881",
	}
}

func TestOpenStorageCreatesAndReusesServerBoundIdentity(t *testing.T) {
	root := t.TempDir()
	storageDir := filepath.Join(root, "new", "storage")
	first, err := client.OpenStorage(testServer(storageDir, "https://Example.COM/"))
	if err != nil {
		t.Fatalf("open new storage: %v", err)
	}
	token := first.Token()
	if len(token) != 64 {
		t.Fatalf("token length = %d, want 64", len(token))
	}
	if first.Path() != filepath.Join(root, "new", "storage") {
		t.Fatalf("storage path = %q", first.Path())
	}
	markerPath := filepath.Join(storageDir, client.MarkerFileName)
	info, err := os.Stat(markerPath)
	if err != nil {
		t.Fatalf("stat marker: %v", err)
	}
	if info.Mode().Perm()&0o077 != 0 {
		t.Fatalf("marker mode = %o, want owner-only", info.Mode().Perm())
	}
	markerData, err := os.ReadFile(markerPath)
	if err != nil {
		t.Fatalf("read marker: %v", err)
	}
	if !strings.Contains(string(markerData), `"server":"https://example.com"`) {
		t.Fatalf("marker does not bind canonical server: %s", markerData)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close first storage: %v", err)
	}

	second, err := client.OpenStorage(testServer(storageDir, "https://example.com"))
	if err != nil {
		t.Fatalf("reopen storage: %v", err)
	}
	if second.Token() != token {
		t.Fatal("reopened storage generated a different token")
	}
	if err := second.Close(); err != nil {
		t.Fatalf("close second storage: %v", err)
	}
}

func TestOpenStorageAcceptsExistingEmptyDirectory(t *testing.T) {
	storageDir := filepath.Join(t.TempDir(), "empty")
	if err := os.Mkdir(storageDir, 0o755); err != nil {
		t.Fatalf("create empty directory: %v", err)
	}
	storage, err := client.OpenStorage(testServer(storageDir, "https://example.com"))
	if err != nil {
		t.Fatalf("open empty directory: %v", err)
	}
	if err := storage.Close(); err != nil {
		t.Fatalf("close storage: %v", err)
	}
}

func TestOpenStorageRejectsUnmarkedNonemptyDirectory(t *testing.T) {
	storageDir := filepath.Join(t.TempDir(), "occupied")
	if err := os.Mkdir(storageDir, 0o755); err != nil {
		t.Fatalf("create directory: %v", err)
	}
	existingPath := filepath.Join(storageDir, "existing.txt")
	if err := os.WriteFile(existingPath, []byte("keep me"), 0o644); err != nil {
		t.Fatalf("write existing file: %v", err)
	}
	if _, err := client.OpenStorage(testServer(storageDir, "https://example.com")); err == nil {
		t.Fatal("unmarked nonempty directory accepted")
	}
	if content, err := os.ReadFile(existingPath); err != nil || string(content) != "keep me" {
		t.Fatalf("existing file changed: %q, %v", content, err)
	}
	if _, err := os.Stat(filepath.Join(storageDir, client.MarkerFileName)); !os.IsNotExist(err) {
		t.Fatalf("marker created in rejected directory: %v", err)
	}
}

func TestOpenStorageRejectsMarkerBoundToAnotherServer(t *testing.T) {
	storageDir := filepath.Join(t.TempDir(), "storage")
	first, err := client.OpenStorage(testServer(storageDir, "https://one.example"))
	if err != nil {
		t.Fatalf("open first server: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close first server: %v", err)
	}
	_, err = client.OpenStorage(testServer(storageDir, "https://two.example"))
	if err == nil || !strings.Contains(err.Error(), "belongs to server") {
		t.Fatalf("wrong-server marker error = %v", err)
	}
}

func TestOpenStorageRejectsUnsafeMarkers(t *testing.T) {
	cases := []struct {
		name   string
		damage func(*testing.T, string)
	}{
		{
			name: "symlink",
			damage: func(t *testing.T, markerPath string) {
				target := filepath.Join(t.TempDir(), "outside")
				if err := os.WriteFile(target, []byte("outside"), 0o600); err != nil {
					t.Fatalf("write target: %v", err)
				}
				if err := os.Remove(markerPath); err != nil {
					t.Fatalf("remove marker: %v", err)
				}
				if err := os.Symlink(target, markerPath); err != nil {
					t.Fatalf("symlink marker: %v", err)
				}
			},
		},
		{
			name: "group permissions",
			damage: func(t *testing.T, markerPath string) {
				if err := os.Chmod(markerPath, 0o640); err != nil {
					t.Fatalf("chmod marker: %v", err)
				}
			},
		},
		{
			name: "malformed json",
			damage: func(t *testing.T, markerPath string) {
				if err := os.WriteFile(markerPath, []byte("not json"), 0o600); err != nil {
					t.Fatalf("corrupt marker: %v", err)
				}
			},
		},
		{
			name: "unknown field",
			damage: func(t *testing.T, markerPath string) {
				var value map[string]any
				data, err := os.ReadFile(markerPath)
				if err != nil {
					t.Fatalf("read marker: %v", err)
				}
				if err := json.Unmarshal(data, &value); err != nil {
					t.Fatalf("parse marker: %v", err)
				}
				value["extra"] = true
				encoded, err := json.Marshal(value)
				if err != nil {
					t.Fatalf("encode marker: %v", err)
				}
				if err := os.WriteFile(markerPath, encoded, 0o600); err != nil {
					t.Fatalf("write marker: %v", err)
				}
			},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			storageDir := filepath.Join(t.TempDir(), "storage")
			first, err := client.OpenStorage(testServer(storageDir, "https://example.com"))
			if err != nil {
				t.Fatalf("open first storage: %v", err)
			}
			if err := first.Close(); err != nil {
				t.Fatalf("close first storage: %v", err)
			}
			testCase.damage(t, filepath.Join(storageDir, client.MarkerFileName))
			if _, err := client.OpenStorage(testServer(storageDir, "https://example.com")); err == nil {
				t.Fatal("unsafe marker accepted")
			}
		})
	}
}

func TestOpenStorageRejectsConcurrentUseThroughAlias(t *testing.T) {
	root := t.TempDir()
	storageDir := filepath.Join(root, "storage")
	first, err := client.OpenStorage(testServer(storageDir, "https://example.com"))
	if err != nil {
		t.Fatalf("open first storage: %v", err)
	}
	defer first.Close()
	alias := filepath.Join(root, "alias")
	if err := os.Symlink(storageDir, alias); err != nil {
		t.Fatalf("create alias: %v", err)
	}
	if _, err := client.OpenStorage(testServer(alias, "https://example.com")); err == nil ||
		!strings.Contains(err.Error(), "already in use") {
		t.Fatalf("concurrent open error = %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close first storage: %v", err)
	}
	second, err := client.OpenStorage(testServer(alias, "https://example.com"))
	if err != nil {
		t.Fatalf("open after close: %v", err)
	}
	if err := second.Close(); err != nil {
		t.Fatalf("close second storage: %v", err)
	}
}
