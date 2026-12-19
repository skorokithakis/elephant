package client

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
)

type writeRetryTestSetup struct {
	engine       *torrentEngine
	storage      *Storage
	dataset      recoveryDataset
	obstaclePath string
}

func newWriteRetryTestSetup(t *testing.T, retryInitial, retryMax time.Duration) writeRetryTestSetup {
	t.Helper()
	content := bytes.Repeat([]byte("write-retry-content "), 8000)
	dataset := buildRecoveryDataset(t, "coll-000001", content, 64<<10)
	seedDir := t.TempDir()
	writeSeedDataset(t, seedDir, dataset)
	serverConfig := ServerConfig{
		URL:                    "https://operator.example",
		StorageDir:             filepath.Join(t.TempDir(), "provider-storage"),
		AllocatedBytes:         16 << 20,
		UploadBytesPerSecond:   100 << 20,
		DownloadBytesPerSecond: 100 << 20,
		ListenAddress:          "127.0.0.1:0",
	}
	storage := newRecoveryStorage(t, serverConfig, dataset)
	obstaclePath := filepath.Join(storage.Path(), dataset.infoHash, "manifest.part")
	engine, err := newTorrentEngine(serverConfig, storage, torrentEngineOptions{
		DisableDHT:             true,
		DisableTrackers:        true,
		DisablePortForwarding:  true,
		VerifyInterval:         time.Hour,
		WriteRetryInitialDelay: retryInitial,
		WriteRetryMaxDelay:     retryMax,
	})
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	t.Cleanup(func() {
		if err := engine.Close(); err != nil {
			t.Errorf("close engine: %v", err)
		}
	})
	if err := engine.SyncWanted(context.Background(), []string{dataset.infoHash}); err != nil {
		t.Fatalf("sync wanted: %v", err)
	}
	seedClient := newDisabledTestTorrentClient(t, seedDir)
	seedTorrent, _, err := seedClient.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(dataset.metaInfo))
	if err != nil {
		t.Fatalf("add seed torrent: %v", err)
	}
	seedTorrent.DisallowDataDownload()
	waitForTorrentComplete(t, seedTorrent, "seed torrent")
	engineTorrent := engine.torrents[dataset.infoHash]
	if engineTorrent == nil {
		t.Fatal("dataset not added to engine")
	}
	waitForInitialHash(t, engineTorrent)
	if err := os.MkdirAll(obstaclePath, 0o755); err != nil {
		t.Fatalf("create one-shot write obstacle: %v", err)
	}
	engineTorrent.AddClientPeer(seedClient)
	seedTorrent.AddClientPeer(engine.client)
	waitForPendingWriteRetry(t, engine, dataset.infoHash, engineTorrent, seedClient, seedTorrent)
	return writeRetryTestSetup{
		engine:       engine,
		storage:      storage,
		dataset:      dataset,
		obstaclePath: obstaclePath,
	}
}

func waitForPendingWriteRetry(t *testing.T, engine *torrentEngine, infoHash string, torrentInstance *torrent.Torrent, peerClient *torrent.Client, peerTorrent *torrent.Torrent) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	lastPeerAdd := time.Now()
	for {
		engine.mutex.Lock()
		state := engine.writeRetries[infoHash]
		pending := state != nil && state.disabled && state.timer != nil
		engine.mutex.Unlock()
		if pending {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("write retry was not scheduled")
		}
		if time.Since(lastPeerAdd) >= 100*time.Millisecond {
			torrentInstance.AddClientPeer(peerClient)
			peerTorrent.AddClientPeer(engine.client)
			lastPeerAdd = time.Now()
		}
		time.Sleep(time.Millisecond)
	}
}

func TestTorrentEngineRecoversFromWriteFailureWithoutRestart(t *testing.T) {
	setup := newWriteRetryTestSetup(t, 100*time.Millisecond, 400*time.Millisecond)
	if err := os.Remove(setup.obstaclePath); err != nil {
		t.Fatalf("remove one-shot write obstacle: %v", err)
	}
	engineTorrent := setup.engine.torrents[setup.dataset.infoHash]
	waitForDatasetInstalled(t, engineTorrent, setup.dataset, setup.storage.Path(), "engine dataset after write retry")
	setup.engine.mutex.Lock()
	sameTorrent := setup.engine.torrents[setup.dataset.infoHash] == engineTorrent
	setup.engine.mutex.Unlock()
	if !sameTorrent {
		t.Fatal("dataset was replaced instead of recovering in place")
	}
	contentPath := filepath.Join(
		setup.storage.Path(),
		setup.dataset.infoHash,
		setup.dataset.contentHash[:2],
		setup.dataset.contentHash,
	)
	downloaded, err := os.ReadFile(contentPath)
	if err != nil || !bytes.Equal(downloaded, setup.dataset.content) {
		t.Fatalf("recovered dataset content differs: %v", err)
	}
}

func TestWriteRetryCancelsOnEviction(t *testing.T) {
	setup := newWriteRetryTestSetup(t, 5*time.Second, 10*time.Second)
	setup.engine.mutex.Lock()
	state := setup.engine.writeRetries[setup.dataset.infoHash]
	setup.engine.mutex.Unlock()
	if state == nil || state.timer == nil {
		t.Fatal("write retry timer was not scheduled")
	}
	if err := setup.engine.EvictDatasets(context.Background(), []string{setup.dataset.infoHash}); err != nil {
		t.Fatalf("evict dataset: %v", err)
	}
	setup.engine.mutex.Lock()
	_, retryFound := setup.engine.writeRetries[setup.dataset.infoHash]
	_, torrentFound := setup.engine.torrents[setup.dataset.infoHash]
	setup.engine.mutex.Unlock()
	if retryFound || torrentFound {
		t.Fatalf("evicted dataset kept retry=%v torrent=%v", retryFound, torrentFound)
	}
	if state.timer.Stop() {
		t.Fatal("write retry timer was still active after eviction")
	}
}

func TestWriteRetryCancelsOnShutdown(t *testing.T) {
	setup := newWriteRetryTestSetup(t, 5*time.Second, 10*time.Second)
	setup.engine.mutex.Lock()
	state := setup.engine.writeRetries[setup.dataset.infoHash]
	setup.engine.mutex.Unlock()
	if state == nil || state.timer == nil {
		t.Fatal("write retry timer was not scheduled")
	}
	started := time.Now()
	if err := setup.engine.Close(); err != nil {
		t.Fatalf("close engine: %v", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("engine close waited %v for a write retry", elapsed)
	}
	if state.timer.Stop() {
		t.Fatal("write retry timer was still active after shutdown")
	}
}

type retainedUnwantedRepairSetup struct {
	engine       *torrentEngine
	storage      *Storage
	dataset      recoveryDataset
	contentPath  string
	manifestPath string
	obstaclePath string
}

func newRetainedUnwantedRepairSetup(t *testing.T, retryInitial, retryMax time.Duration) retainedUnwantedRepairSetup {
	t.Helper()
	content := bytes.Repeat([]byte("retained-unwanted-repair "), 6000)
	dataset := buildRecoveryDataset(t, "coll-000001", content, 64<<10)
	seedDir := t.TempDir()
	writeSeedDataset(t, seedDir, dataset)
	serverConfig := ServerConfig{
		URL:                    "https://operator.example",
		StorageDir:             filepath.Join(t.TempDir(), "provider-storage"),
		AllocatedBytes:         16 << 20,
		UploadBytesPerSecond:   100 << 20,
		DownloadBytesPerSecond: 100 << 20,
		ListenAddress:          "127.0.0.1:0",
	}
	storage := newRecoveryStorage(t, serverConfig, dataset)
	contentPath, manifestPath := createRecoveryFinalFiles(t, storage.Path(), dataset, false)
	engine, err := newTorrentEngine(serverConfig, storage, torrentEngineOptions{
		DisableDHT:             true,
		DisableTrackers:        true,
		DisablePortForwarding:  true,
		VerifyInterval:         time.Hour,
		WriteRetryInitialDelay: retryInitial,
		WriteRetryMaxDelay:     retryMax,
	})
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	t.Cleanup(func() {
		if err := engine.Close(); err != nil {
			t.Errorf("close engine: %v", err)
		}
	})
	if err := engine.SyncWanted(context.Background(), []string{dataset.infoHash}); err != nil {
		t.Fatalf("mark dataset wanted: %v", err)
	}
	if err := engine.SyncWanted(context.Background(), []string{}); err != nil {
		t.Fatalf("mark dataset unwanted: %v", err)
	}
	engineTorrent := engine.torrents[dataset.infoHash]
	if engineTorrent == nil {
		t.Fatal("retained unwanted dataset was dropped from engine")
	}
	waitForInitialHash(t, engineTorrent)
	deadline := time.Now().Add(10 * time.Second)
	for engineTorrent.BytesCompleted() != dataset.info.TotalLength() {
		if time.Now().After(deadline) {
			t.Fatalf("initial dataset completion = %d, want %d", engineTorrent.BytesCompleted(), dataset.info.TotalLength())
		}
		time.Sleep(5 * time.Millisecond)
	}
	corruptManifest := append([]byte(nil), dataset.manifest...)
	corruptManifest[len(corruptManifest)-2] ^= 0xff
	if err := os.Chmod(manifestPath, 0o644); err != nil {
		t.Fatalf("make manifest writable: %v", err)
	}
	if err := os.WriteFile(manifestPath, corruptManifest, 0o644); err != nil {
		t.Fatalf("corrupt manifest: %v", err)
	}
	if err := engine.verifyAll(context.Background()); err != nil {
		t.Fatalf("verify all: %v", err)
	}
	if engineTorrent.BytesCompleted() >= dataset.info.TotalLength() {
		t.Fatal("verification did not mark retained unwanted dataset incomplete")
	}
	reports, err := engine.Report()
	if err != nil || len(reports) != 1 || reports[0].Wanted ||
		reports[0].DownloadedBytes >= dataset.info.TotalLength() {
		t.Fatalf("report after repair staging = %+v, %v", reports, err)
	}
	if _, err := os.Lstat(manifestPath); !os.IsNotExist(err) {
		t.Fatalf("corrupt manifest was not staged for repair: %v", err)
	}
	obstaclePath := manifestPath + ".part"
	if err := os.RemoveAll(obstaclePath); err != nil {
		t.Fatalf("remove staged repair manifest: %v", err)
	}
	if err := os.MkdirAll(obstaclePath, 0o755); err != nil {
		t.Fatalf("create repair write obstacle: %v", err)
	}
	seedClient := newDisabledTestTorrentClient(t, seedDir)
	seedTorrent, _, err := seedClient.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(dataset.metaInfo))
	if err != nil {
		t.Fatalf("add repair seed torrent: %v", err)
	}
	seedTorrent.DisallowDataDownload()
	waitForTorrentComplete(t, seedTorrent, "repair seed torrent")
	engineTorrent.AddClientPeer(seedClient)
	seedTorrent.AddClientPeer(engine.client)
	waitForPendingWriteRetry(t, engine, dataset.infoHash, engineTorrent, seedClient, seedTorrent)
	return retainedUnwantedRepairSetup{
		engine:       engine,
		storage:      storage,
		dataset:      dataset,
		contentPath:  contentPath,
		manifestPath: manifestPath,
		obstaclePath: obstaclePath,
	}
}

func TestWriteRetryResumesRetainedUnwantedRepairWithoutReassignment(t *testing.T) {
	setup := newRetainedUnwantedRepairSetup(t, 100*time.Millisecond, 400*time.Millisecond)
	if err := os.Remove(setup.obstaclePath); err != nil {
		t.Fatalf("remove repair write obstacle: %v", err)
	}
	engineTorrent := setup.engine.torrents[setup.dataset.infoHash]
	waitForDatasetInstalled(t, engineTorrent, setup.dataset, setup.storage.Path(), "retained unwanted repair after write retry")
	setup.engine.mutex.Lock()
	sameTorrent := setup.engine.torrents[setup.dataset.infoHash] == engineTorrent
	_, wanted := setup.engine.wanted[setup.dataset.infoHash]
	setup.engine.mutex.Unlock()
	if !sameTorrent {
		t.Fatal("retained unwanted dataset was replaced instead of repaired in place")
	}
	if wanted {
		t.Fatal("retained unwanted dataset was reassigned wanted during repair")
	}
	reports, err := setup.engine.Report()
	if err != nil || len(reports) != 1 || reports[0].InfoHash != setup.dataset.infoHash ||
		reports[0].Wanted || reports[0].DownloadedBytes != setup.dataset.info.TotalLength() {
		t.Fatalf("report after retained unwanted repair = %+v, %v", reports, err)
	}
	downloaded, err := os.ReadFile(setup.contentPath)
	if err != nil || !bytes.Equal(downloaded, setup.dataset.content) {
		t.Fatalf("repaired retained unwanted content differs: %v", err)
	}
	manifest, err := os.ReadFile(setup.manifestPath)
	if err != nil || !bytes.Equal(manifest, setup.dataset.manifest) {
		t.Fatalf("repaired retained unwanted manifest differs: %v", err)
	}
}

func TestWriteRetryCancelsOnRemovalOfRetainedUnwantedRepair(t *testing.T) {
	setup := newRetainedUnwantedRepairSetup(t, 5*time.Second, 10*time.Second)
	setup.engine.mutex.Lock()
	state := setup.engine.writeRetries[setup.dataset.infoHash]
	_, wanted := setup.engine.wanted[setup.dataset.infoHash]
	setup.engine.mutex.Unlock()
	if state == nil || !state.disabled || state.timer == nil {
		t.Fatal("write retry timer was not scheduled for retained unwanted repair")
	}
	if wanted {
		t.Fatal("retained unwanted dataset was unexpectedly wanted")
	}
	if err := setup.engine.EvictDatasets(context.Background(), []string{setup.dataset.infoHash}); err != nil {
		t.Fatalf("remove retained unwanted dataset: %v", err)
	}
	setup.engine.mutex.Lock()
	_, retryFound := setup.engine.writeRetries[setup.dataset.infoHash]
	_, torrentFound := setup.engine.torrents[setup.dataset.infoHash]
	setup.engine.mutex.Unlock()
	if retryFound || torrentFound {
		t.Fatalf("removed retained unwanted dataset kept retry=%v torrent=%v", retryFound, torrentFound)
	}
	if state.timer.Stop() {
		t.Fatal("write retry timer was still active after retained unwanted removal")
	}
}
