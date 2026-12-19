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

func TestPrivateStorageRecoversCorruptReadOnlyPartialAfterInterruptedRename(t *testing.T) {
	content := bytes.Repeat([]byte("readonly-partial-"), 3000)
	dataset := buildRecoveryDataset(t, "coll-000001", content, 16<<10)
	seedDir := t.TempDir()
	writeSeedDataset(t, seedDir, dataset)
	serverConfig := ServerConfig{
		URL:                    "https://operator.example",
		StorageDir:             filepath.Join(t.TempDir(), "provider-storage"),
		AllocatedBytes:         1 << 20,
		UploadBytesPerSecond:   100 << 20,
		DownloadBytesPerSecond: 100 << 20,
		ListenAddress:          "127.0.0.1:0",
	}
	storage := newRecoveryStorage(t, serverConfig, dataset)
	contentPath := filepath.Join(storage.Path(), dataset.infoHash, dataset.contentHash[:2], dataset.contentHash)
	partPath := contentPath + ".part"
	if err := os.MkdirAll(filepath.Dir(contentPath), 0o755); err != nil {
		t.Fatalf("create dataset dirs: %v", err)
	}
	corrupt := append([]byte(nil), content...)
	corrupt[0] ^= 0xff
	if err := os.WriteFile(contentPath, corrupt, 0o644); err != nil {
		t.Fatalf("write corrupt final: %v", err)
	}
	if err := os.Chmod(contentPath, 0o444); err != nil {
		t.Fatalf("make corrupt file read-only: %v", err)
	}
	if err := os.Rename(contentPath, partPath); err != nil {
		t.Fatalf("interrupt repair rename before chmod: %v", err)
	}
	if _, err := os.Lstat(contentPath); !os.IsNotExist(err) {
		t.Fatalf("final file remains after interrupted rename: %v", err)
	}
	partInfo, err := os.Lstat(partPath)
	if err != nil || partInfo.Mode().Perm() != 0o444 {
		t.Fatalf("staged corrupt partial = %v, %v; want read-only 0444", partInfo, err)
	}

	engine, err := newTorrentEngine(serverConfig, storage, torrentEngineOptions{
		DisableDHT:            true,
		DisableTrackers:       true,
		DisablePortForwarding: true,
		VerifyInterval:        time.Hour,
	})
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	defer func() {
		if err := engine.Close(); err != nil {
			t.Errorf("close engine: %v", err)
		}
	}()
	if err := engine.SyncWanted(context.Background(), []string{dataset.infoHash}); err != nil {
		t.Fatalf("sync wanted: %v", err)
	}
	engineTorrent := engine.torrents[dataset.infoHash]
	if engineTorrent == nil {
		t.Fatal("dataset not added to engine")
	}
	waitForInitialHash(t, engineTorrent)
	partInfo, err = os.Lstat(partPath)
	if err != nil {
		t.Fatalf("stat recovered partial: %v", err)
	}
	if partInfo.Mode().Perm()&0o200 == 0 {
		t.Fatalf("recovered partial mode = %o, want owner write", partInfo.Mode().Perm())
	}
	if engineTorrent.PieceState(0).Complete {
		t.Fatal("corrupt partial was reported complete")
	}

	seedClient := newDisabledTestTorrentClient(t, seedDir)
	seedTorrent, _, err := seedClient.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(dataset.metaInfo))
	if err != nil {
		t.Fatalf("add seed torrent: %v", err)
	}
	seedTorrent.DisallowDataDownload()
	waitForTorrentComplete(t, seedTorrent, "seed torrent")
	engineTorrent.AddClientPeer(seedClient)
	waitForDatasetInstalled(t, engineTorrent, dataset, storage.Path(), "repaired read-only partial")
	finalData, err := os.ReadFile(contentPath)
	if err != nil || !bytes.Equal(finalData, content) {
		t.Fatalf("repaired content differs: %v", err)
	}
	finalInfo, err := os.Lstat(contentPath)
	if err != nil || finalInfo.Mode().Perm() != 0o444 {
		t.Fatalf("repaired final = %v, %v; want read-only 0444", finalInfo, err)
	}
}

func TestPrivateStorageRecoveryDoesNotRestoreSharedPartialWrite(t *testing.T) {
	content := bytes.Repeat([]byte("shared-partial-"), 100)
	dataset := buildRecoveryDataset(t, "coll-000001", content, 64<<10)
	root := t.TempDir()
	partPath := filepath.Join(root, dataset.infoHash, dataset.contentHash[:2], dataset.contentHash+".part")
	if err := os.MkdirAll(filepath.Dir(partPath), 0o755); err != nil {
		t.Fatalf("create staging dir: %v", err)
	}
	externalPath := filepath.Join(t.TempDir(), "external-shared")
	if err := os.WriteFile(externalPath, content, 0o444); err != nil {
		t.Fatalf("write read-only external sentinel: %v", err)
	}
	if err := os.Link(externalPath, partPath); err != nil {
		t.Fatalf("link external sentinel to staging path: %v", err)
	}
	privateStore := newPrivateStorage(root)
	defer privateStore.Close()
	impl, err := privateStore.OpenTorrent(context.Background(), &dataset.info, dataset.metaInfo.HashInfoBytes())
	if err != nil {
		t.Fatalf("open torrent storage: %v", err)
	}
	for _, path := range []string{partPath, externalPath} {
		info, statErr := os.Lstat(path)
		if statErr != nil {
			t.Fatalf("stat %s: %v", path, statErr)
		}
		if info.Mode().Perm() != 0o444 {
			t.Fatalf("%s mode = %o after restart, want read-only 0444", path, info.Mode().Perm())
		}
	}
	if _, err := impl.Piece(dataset.info.Piece(0)).WriteAt([]byte{0xff}, 0); err == nil {
		t.Fatal("shared read-only private staging file accepted writes")
	}
	afterExternal, err := os.ReadFile(externalPath)
	if err != nil || !bytes.Equal(afterExternal, content) {
		t.Fatalf("external hard link changed: %v", err)
	}
}

func TestPrivateStorageRecoveryDoesNotFollowSymlinkedPartial(t *testing.T) {
	content := bytes.Repeat([]byte("symlink-partial-"), 100)
	dataset := buildRecoveryDataset(t, "coll-000001", content, 64<<10)
	root := t.TempDir()
	partPath := filepath.Join(root, dataset.infoHash, dataset.contentHash[:2], dataset.contentHash+".part")
	if err := os.MkdirAll(filepath.Dir(partPath), 0o755); err != nil {
		t.Fatalf("create staging dir: %v", err)
	}
	externalPath := filepath.Join(t.TempDir(), "external-target")
	if err := os.WriteFile(externalPath, content, 0o444); err != nil {
		t.Fatalf("write read-only external target: %v", err)
	}
	if err := os.Symlink(externalPath, partPath); err != nil {
		t.Fatalf("symlink external target to staging path: %v", err)
	}
	privateStore := newPrivateStorage(root)
	defer privateStore.Close()
	if _, err := privateStore.OpenTorrent(context.Background(), &dataset.info, dataset.metaInfo.HashInfoBytes()); err != nil {
		t.Fatalf("open torrent storage: %v", err)
	}
	info, err := os.Lstat(externalPath)
	if err != nil {
		t.Fatalf("stat external target: %v", err)
	}
	if info.Mode().Perm() != 0o444 {
		t.Fatalf("external symlink target mode = %o after restart, want read-only 0444", info.Mode().Perm())
	}
}
