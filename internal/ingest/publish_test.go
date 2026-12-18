package ingest

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestInstallStagedOutputsPreservesExistingTorrent(t *testing.T) {
	root := t.TempDir()
	seedRoot := filepath.Join(root, "seed")
	torrentRoot := filepath.Join(root, "torrents")
	for _, directory := range []string{seedRoot, torrentRoot} {
		if err := os.MkdirAll(directory, 0o755); err != nil {
			t.Fatalf("create directory %s: %v", directory, err)
		}
	}
	tempDir := filepath.Join(seedRoot, ".ingest-temp")
	if err := os.Mkdir(tempDir, 0o755); err != nil {
		t.Fatalf("create temp dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(tempDir, "manifest"), []byte("own"), 0o644); err != nil {
		t.Fatalf("write staged manifest: %v", err)
	}
	tempTorrent := filepath.Join(torrentRoot, ".torrent-temp")
	if err := os.WriteFile(tempTorrent, []byte("own torrent"), 0o644); err != nil {
		t.Fatalf("write staged torrent: %v", err)
	}
	finalDir := filepath.Join(seedRoot, "coll-000001")
	finalTorrent := filepath.Join(torrentRoot, "coll-000001.torrent")
	if err := os.WriteFile(finalTorrent, []byte("existing torrent"), 0o644); err != nil {
		t.Fatalf("write existing torrent: %v", err)
	}

	if err := installStagedOutputs(tempDir, finalDir, seedRoot, tempTorrent, finalTorrent, torrentRoot); err == nil {
		t.Fatal("install over existing torrent succeeded")
	}
	content, err := os.ReadFile(finalTorrent)
	if err != nil || string(content) != "existing torrent" {
		t.Fatalf("existing torrent changed: %q, %v", content, err)
	}
	if _, err := os.Stat(finalDir); !os.IsNotExist(err) {
		t.Fatalf("own seed directory was left behind: %v", err)
	}
}

func TestEnsureDirectoryConcurrentFirstRun(t *testing.T) {
	target := filepath.Join(t.TempDir(), "nested", "output", "directory")
	var waitGroup sync.WaitGroup
	errors := make(chan error, 8)
	for range 8 {
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			errors <- ensureDirectory(target, "test")
		}()
	}
	waitGroup.Wait()
	close(errors)
	for err := range errors {
		if err != nil {
			t.Fatalf("concurrent ensureDirectory: %v", err)
		}
	}
	info, err := os.Stat(target)
	if err != nil || !info.IsDir() {
		t.Fatalf("target directory missing: %+v, %v", info, err)
	}
}

func TestInstallStagedOutputsDoesNotReplaceExistingSeedDirectory(t *testing.T) {
	root := t.TempDir()
	seedRoot := filepath.Join(root, "seed")
	torrentRoot := filepath.Join(root, "torrents")
	for _, directory := range []string{seedRoot, torrentRoot} {
		if err := os.MkdirAll(directory, 0o755); err != nil {
			t.Fatalf("create directory %s: %v", directory, err)
		}
	}
	finalDir := filepath.Join(seedRoot, "coll-000001")
	if err := os.Mkdir(finalDir, 0o755); err != nil {
		t.Fatalf("create existing seed directory: %v", err)
	}
	sentinel := filepath.Join(finalDir, "sentinel")
	if err := os.WriteFile(sentinel, []byte("existing"), 0o644); err != nil {
		t.Fatalf("write sentinel: %v", err)
	}
	tempDir := filepath.Join(seedRoot, ".ingest-temp")
	if err := os.Mkdir(tempDir, 0o755); err != nil {
		t.Fatalf("create temp dir: %v", err)
	}
	tempTorrent := filepath.Join(torrentRoot, ".torrent-temp")
	if err := os.WriteFile(tempTorrent, []byte("own torrent"), 0o644); err != nil {
		t.Fatalf("write staged torrent: %v", err)
	}
	finalTorrent := filepath.Join(torrentRoot, "coll-000001.torrent")

	if err := installStagedOutputs(tempDir, finalDir, seedRoot, tempTorrent, finalTorrent, torrentRoot); err == nil {
		t.Fatal("install over existing seed directory succeeded")
	}
	content, err := os.ReadFile(sentinel)
	if err != nil || string(content) != "existing" {
		t.Fatalf("existing seed directory changed: %q, %v", content, err)
	}
	if _, err := os.Stat(finalTorrent); !os.IsNotExist(err) {
		t.Fatalf("torrent was created despite conflict: %v", err)
	}
}
