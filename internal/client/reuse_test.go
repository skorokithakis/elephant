package client

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"

	"github.com/skorokithakis/elephant/internal/catalogue"
	"github.com/skorokithakis/elephant/internal/ingest"
)

func TestTorrentEngineReusesLocalBytesAndHardLinksWithoutSharedWrites(t *testing.T) {
	root := t.TempDir()
	sourceDir := filepath.Join(root, "source")
	if err := os.Mkdir(sourceDir, 0o755); err != nil {
		t.Fatalf("create source: %v", err)
	}
	content := strings.Repeat("local-reuse-content-", 250_000)
	if err := os.WriteFile(filepath.Join(sourceDir, "a.bin"), []byte(content), 0o644); err != nil {
		t.Fatalf("write first source file: %v", err)
	}
	cataloguePath := filepath.Join(root, "catalogue.db")
	seedDir := filepath.Join(root, "seed")
	torrentDir := filepath.Join(root, "torrents")
	store, err := catalogue.Open(cataloguePath)
	if err != nil {
		t.Fatalf("open catalogue: %v", err)
	}
	defer store.Close()
	ingestOptions := ingest.Options{
		SourceDir:  sourceDir,
		SeedDir:    seedDir,
		TorrentDir: torrentDir,
		Collection: "coll",
		TrackerURL: "https://tracker.example/announce",
		SizeCap:    64 << 20,
		FileCap:    10,
	}
	firstResult, err := ingest.Run(context.Background(), store, ingestOptions)
	if err != nil {
		t.Fatalf("first ingest: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sourceDir, "b.bin"), []byte(content), 0o644); err != nil {
		t.Fatalf("write duplicate source file: %v", err)
	}
	secondResult, err := ingest.Run(context.Background(), store, ingestOptions)
	if err != nil {
		t.Fatalf("second ingest: %v", err)
	}
	if len(firstResult.Datasets) != 1 || len(secondResult.Datasets) != 1 {
		t.Fatalf("ingest results = %d, %d datasets", len(firstResult.Datasets), len(secondResult.Datasets))
	}
	datasetA := firstResult.Datasets[0]
	datasetB := secondResult.Datasets[0]
	if datasetA.InfoHash == datasetB.InfoHash {
		t.Fatal("duplicate content datasets unexpectedly share an info hash")
	}
	torrentDataA, err := os.ReadFile(filepath.Join(torrentDir, datasetA.Name+".torrent"))
	if err != nil {
		t.Fatalf("read torrent A: %v", err)
	}
	torrentDataB, err := os.ReadFile(filepath.Join(torrentDir, datasetB.Name+".torrent"))
	if err != nil {
		t.Fatalf("read torrent B: %v", err)
	}
	metaInfoA, err := metainfo.Load(bytes.NewReader(torrentDataA))
	if err != nil {
		t.Fatalf("load torrent A: %v", err)
	}
	metaInfoB, err := metainfo.Load(bytes.NewReader(torrentDataB))
	if err != nil {
		t.Fatalf("load torrent B: %v", err)
	}
	infoB, err := metaInfoB.UnmarshalInfo()
	if err != nil {
		t.Fatalf("decode torrent B: %v", err)
	}

	storageDir := filepath.Join(t.TempDir(), "provider-storage")
	serverConfig := ServerConfig{
		URL:                    "https://operator.example",
		StorageDir:             storageDir,
		AllocatedBytes:         64 << 20,
		UploadBytesPerSecond:   100 << 20,
		DownloadBytesPerSecond: 100 << 20,
		ListenAddress:          "127.0.0.1:0",
	}
	storage, err := OpenStorage(serverConfig)
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer storage.Close()
	if err := ensureStorageSubdirectory(filepath.Join(storage.Path(), TorrentsDirName)); err != nil {
		t.Fatalf("create torrent directory: %v", err)
	}
	if err := os.WriteFile(torrentPath(storage.Path(), datasetA.InfoHash), torrentDataA, 0o644); err != nil {
		t.Fatalf("write torrent A metadata: %v", err)
	}
	if err := os.WriteFile(torrentPath(storage.Path(), datasetB.InfoHash), torrentDataB, 0o644); err != nil {
		t.Fatalf("write torrent B metadata: %v", err)
	}
	engine, err := newTorrentEngine(serverConfig, storage, torrentEngineOptions{
		DisableDHT:            true,
		DisableTrackers:       true,
		DisablePortForwarding: true,
	})
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	defer func() {
		if err := engine.Close(); err != nil {
			t.Errorf("close engine: %v", err)
		}
	}()

	if err := engine.SyncWanted(context.Background(), []string{datasetA.InfoHash}); err != nil {
		t.Fatalf("sync wanted A: %v", err)
	}
	seedClientA := newDisabledTestTorrentClient(t, seedDir)
	seedTorrentA, _, err := seedClientA.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(metaInfoA))
	if err != nil {
		t.Fatalf("add seed torrent A: %v", err)
	}
	seedTorrentA.DisallowDataDownload()
	waitForTorrentComplete(t, seedTorrentA, "seed torrent A")
	engineTorrentA := engine.torrents[datasetA.InfoHash]
	waitForInitialHash(t, engineTorrentA)
	engineTorrentA.AddClientPeer(seedClientA)
	waitForTorrentComplete(t, engineTorrentA, "engine dataset A")
	if errs := seedClientA.Close(); len(errs) != 0 {
		t.Fatalf("close seed client A: %v", errs)
	}

	if err := engine.SyncWanted(context.Background(), []string{datasetA.InfoHash, datasetB.InfoHash}); err != nil {
		t.Fatalf("sync wanted A and B: %v", err)
	}
	engineTorrentB := engine.torrents[datasetB.InfoHash]
	if engineTorrentB == nil {
		t.Fatal("dataset B was not added to engine")
	}
	contentSum := sha256.Sum256([]byte(content))
	contentHash := hex.EncodeToString(contentSum[:])
	deadline := time.Now().Add(10 * time.Second)
	for engineTorrentB.BytesCompleted() < infoB.PieceLength {
		if time.Now().After(deadline) {
			t.Fatalf("dataset B did not verify reused first piece: completed=%d", engineTorrentB.BytesCompleted())
		}
		time.Sleep(10 * time.Millisecond)
	}

	seedClientB := newDisabledTestTorrentClient(t, seedDir)
	seedTorrentB, _, err := seedClientB.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(metaInfoB))
	if err != nil {
		t.Fatalf("add seed torrent B: %v", err)
	}
	seedTorrentB.DisallowDataDownload()
	waitForTorrentComplete(t, seedTorrentB, "seed torrent B")
	engineTorrentB.AddClientPeer(seedClientB)
	waitForTorrentComplete(t, engineTorrentB, "engine dataset B")

	pathA := filepath.Join(storage.Path(), datasetA.InfoHash, contentHash[:2], contentHash)
	pathB := filepath.Join(storage.Path(), datasetB.InfoHash, contentHash[:2], contentHash)
	fileA, err := os.Lstat(pathA)
	if err != nil {
		t.Fatalf("stat dataset A content file: %v", err)
	}
	fileB, err := os.Lstat(pathB)
	if err != nil {
		t.Fatalf("stat dataset B content file: %v", err)
	}
	if !os.SameFile(fileA, fileB) {
		t.Fatal("identical completed files were not hard linked")
	}
	if fileA.Mode().Perm()&0o222 != 0 || fileB.Mode().Perm()&0o222 != 0 {
		t.Fatalf("shared files are writable: A=%o B=%o", fileA.Mode().Perm(), fileB.Mode().Perm())
	}
	for _, directory := range []string{
		filepath.Join(storage.Path(), datasetA.InfoHash),
		filepath.Join(storage.Path(), datasetB.InfoHash),
	} {
		err := filepath.WalkDir(directory, func(path string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if !entry.IsDir() && strings.HasSuffix(path, ".part") {
				t.Fatalf("staging part file left after completion: %s", path)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("walk dataset directory: %v", err)
		}
	}

	originalA, err := os.ReadFile(pathA)
	if err != nil || string(originalA) != content {
		t.Fatalf("dataset A content differs: %v", err)
	}
	originalB, err := os.ReadFile(pathB)
	if err != nil || string(originalB) != content {
		t.Fatalf("dataset B content differs: %v", err)
	}
	privateStore := newPrivateStorage(storage.Path())
	impl, err := privateStore.OpenTorrent(context.Background(), &infoB, metaInfoB.HashInfoBytes())
	if err != nil {
		t.Fatalf("open private storage for dataset B: %v", err)
	}
	piece := impl.Piece(infoB.Piece(0))
	if err := piece.MarkNotComplete(); err != nil {
		t.Fatalf("prepare private repair staging: %v", err)
	}
	if _, err := os.Stat(pathB); !os.IsNotExist(err) {
		t.Fatalf("shared final link was not released before repair: %v", err)
	}
	modified := append([]byte(nil), originalB[:1]...)
	modified[0] ^= 0xff
	if _, err := piece.WriteAt(modified, 0); err != nil {
		t.Fatalf("write private repair byte: %v", err)
	}
	afterA, err := os.ReadFile(pathA)
	if err != nil || !bytes.Equal(afterA, originalA) {
		t.Fatalf("writing dataset B staging modified linked dataset A: %v", err)
	}
	partData, err := os.ReadFile(pathB + ".part")
	if err != nil || len(partData) != len(originalB) || partData[0] != modified[0] {
		t.Fatalf("writing private staging did not update private copy only: %v", err)
	}
}
