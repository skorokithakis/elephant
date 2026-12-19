package client

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestTorrentEnginePreservesCopyRecheckBeforeRegistration(t *testing.T) {
	content := bytes.Repeat([]byte("pre-registration-"), 2500)
	dataset := buildRecoveryDataset(t, "coll-000001", content, 16<<10)
	serverConfig := ServerConfig{
		URL:                    "https://operator.example",
		StorageDir:             filepath.Join(t.TempDir(), "provider-storage"),
		AllocatedBytes:         1 << 20,
		UploadBytesPerSecond:   100 << 20,
		DownloadBytesPerSecond: 100 << 20,
		ListenAddress:          "127.0.0.1:0",
	}
	storage := newRecoveryStorage(t, serverConfig, dataset)
	engine, err := newTorrentEngine(serverConfig, storage, torrentEngineOptions{
		DisableDHT:            true,
		DisableTrackers:       true,
		DisablePortForwarding: true,
		VerifyInterval:        time.Hour,
	})
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	t.Cleanup(func() {
		if err := engine.Close(); err != nil {
			t.Errorf("close engine: %v", err)
		}
	})
	contentPath, _ := createRecoveryFinalFiles(t, storage.Path(), dataset, false)
	manifestPath := filepath.Join(storage.Path(), dataset.infoHash, "manifest")
	corruptManifest := append([]byte(nil), dataset.manifest...)
	corruptManifest[len(corruptManifest)-2] ^= 0xff
	if err := os.Chmod(manifestPath, 0o644); err != nil {
		t.Fatalf("chmod manifest for corruption: %v", err)
	}
	if err := os.WriteFile(manifestPath, corruptManifest, 0o644); err != nil {
		t.Fatalf("corrupt manifest: %v", err)
	}
	externalPath := filepath.Join(t.TempDir(), "shared-content")
	if err := os.Link(contentPath, externalPath); err != nil {
		t.Fatalf("link shared content: %v", err)
	}
	copyFailedOffset := int64(8 * 1024)
	engine.dataStorage.copyReadAt = func(file *os.File, buffer []byte, offset int64) (int, error) {
		if file.Name() == dataset.contentHash &&
			offset <= copyFailedOffset && copyFailedOffset < offset+int64(len(buffer)) {
			return 0, unix.EIO
		}
		return file.ReadAt(buffer, offset)
	}
	torrentInstance, err := engine.addTorrent(dataset.infoHash, dataset.torrentData)
	if err != nil {
		t.Fatalf("add torrent: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		engine.mutex.Lock()
		pending := engine.pendingRechecks[dataset.infoHash]
		_, registered := engine.torrents[dataset.infoHash]
		_, piecePending := pending[0]
		engine.mutex.Unlock()
		if !registered && piecePending {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("copy-time recheck was not buffered before registration: registered=%v pending=%v",
				registered, pending)
		}
		time.Sleep(10 * time.Millisecond)
	}
	waitForInitialHash(t, torrentInstance)
	privateTorrent := engine.dataStorage.torrentFor(dataset.infoHash)
	if privateTorrent == nil {
		t.Fatal("private torrent was not registered")
	}
	beforeMarks := privateTorrent.snapshotPieceMarks()
	engine.registerTorrent(dataset.infoHash, torrentInstance)
	deadline = time.Now().Add(10 * time.Second)
	for {
		engine.mutex.Lock()
		_, pendingStill := engine.pendingRechecks[dataset.infoHash]
		engine.mutex.Unlock()
		afterMarks := privateTorrent.snapshotPieceMarks()
		if !pendingStill && len(afterMarks) > 0 && afterMarks[0] > beforeMarks[0] {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("buffered recheck was not dispatched after registration: pending=%v before=%v after=%v",
				pendingStill, beforeMarks, afterMarks)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if torrentInstance.PieceState(0).Complete {
		t.Fatal("rechecked piece remained complete after copy-time hole")
	}
	externalData, err := os.ReadFile(externalPath)
	if err != nil || !bytes.Equal(externalData, content) {
		t.Fatalf("external shared content changed: %v", err)
	}
}
