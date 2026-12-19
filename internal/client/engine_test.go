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

func ingestEngineTestDataset(t *testing.T) (seedDir, torrentDir string, dataset catalogue.Dataset, content string) {
	t.Helper()
	root := t.TempDir()
	sourceDir := filepath.Join(root, "source")
	if err := os.Mkdir(sourceDir, 0o755); err != nil {
		t.Fatalf("create source: %v", err)
	}
	content = strings.Repeat("provider transfer content ", 100)
	if err := os.WriteFile(filepath.Join(sourceDir, "book.txt"), []byte(content), 0o644); err != nil {
		t.Fatalf("write source file: %v", err)
	}
	cataloguePath := filepath.Join(root, "catalogue.db")
	seedDir = filepath.Join(root, "seed")
	torrentDir = filepath.Join(root, "torrents")
	store, err := catalogue.Open(cataloguePath)
	if err != nil {
		t.Fatalf("open catalogue: %v", err)
	}
	defer store.Close()
	result, err := ingest.Run(context.Background(), store, ingest.Options{
		SourceDir:  sourceDir,
		SeedDir:    seedDir,
		TorrentDir: torrentDir,
		Collection: "coll",
		TrackerURL: "https://tracker.example/announce",
		SizeCap:    1 << 20,
		FileCap:    10,
	})
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	if len(result.Datasets) != 1 {
		t.Fatalf("datasets = %d, want 1", len(result.Datasets))
	}
	return seedDir, torrentDir, result.Datasets[0], content
}

func waitForTorrentComplete(t *testing.T, torrentInstance *torrent.Torrent, description string) {
	t.Helper()
	select {
	case <-torrentInstance.Complete().On():
	case <-time.After(15 * time.Second):
		t.Fatalf("%s did not complete", description)
	}
}

func waitForInitialHash(t *testing.T, torrentInstance *torrent.Torrent) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		checking := false
		for index := 0; index < int(torrentInstance.NumPieces()); index++ {
			state := torrentInstance.PieceState(index)
			if state.Checking || state.Hashing || state.QueuedForHash || state.Marking {
				checking = true
				break
			}
		}
		if !checking {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("initial piece hashing did not finish")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func newDisabledTestTorrentClient(t *testing.T, dataDir string) *torrent.Client {
	t.Helper()
	config := torrent.NewDefaultClientConfig()
	config.ListenHost = func(string) string { return "127.0.0.1" }
	config.ListenPort = 0
	config.DisableIPv6 = true
	config.DisablePEX = true
	config.NoDHT = true
	config.DisableTrackers = true
	config.NoDefaultPortForwarding = true
	config.Seed = true
	config.DataDir = dataDir
	client, err := torrent.NewClient(config)
	if err != nil {
		t.Fatalf("new torrent client: %v", err)
	}
	t.Cleanup(func() {
		if errs := client.Close(); len(errs) != 0 {
			t.Errorf("close torrent client: %v", errs)
		}
	})
	return client
}

func TestTorrentEngineResumesIncompleteDatasetAfterRestart(t *testing.T) {
	seedDir, torrentDir, dataset, content := ingestEngineTestDataset(t)
	torrentData, err := os.ReadFile(filepath.Join(torrentDir, dataset.Name+".torrent"))
	if err != nil {
		t.Fatalf("read ingested torrent: %v", err)
	}
	metaInfo, err := metainfo.Load(bytes.NewReader(torrentData))
	if err != nil {
		t.Fatalf("load torrent: %v", err)
	}
	info, err := metaInfo.UnmarshalInfo()
	if err != nil {
		t.Fatalf("decode torrent info: %v", err)
	}
	storageDir := filepath.Join(t.TempDir(), "provider-storage")
	serverConfig := ServerConfig{
		URL:                    "https://operator.example",
		StorageDir:             storageDir,
		AllocatedBytes:         1 << 20,
		UploadBytesPerSecond:   1 << 20,
		DownloadBytesPerSecond: 1 << 20,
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
	if err := os.WriteFile(torrentPath(storage.Path(), dataset.InfoHash), torrentData, 0o644); err != nil {
		t.Fatalf("write client torrent metadata: %v", err)
	}
	options := torrentEngineOptions{DisableDHT: true, DisableTrackers: true, DisablePortForwarding: true}
	firstEngine, err := newTorrentEngine(serverConfig, storage, options)
	if err != nil {
		t.Fatalf("new first engine: %v", err)
	}
	firstSeed := newDisabledTestTorrentClient(t, seedDir)
	firstSeedTorrent, _, err := firstSeed.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(metaInfo))
	if err != nil {
		t.Fatalf("add first seed torrent: %v", err)
	}
	firstSeedTorrent.DisallowDataDownload()
	waitForTorrentComplete(t, firstSeedTorrent, "first seed torrent")
	if err := firstEngine.SyncWanted(context.Background(), []string{dataset.InfoHash}); err != nil {
		t.Fatalf("sync wanted: %v", err)
	}
	firstEngineTorrent := firstEngine.torrents[dataset.InfoHash]
	waitForInitialHash(t, firstEngineTorrent)
	firstEngineTorrent.AddClientPeer(firstSeed)
	waitForTorrentComplete(t, firstEngineTorrent, "first engine loopback download")
	if err := firstEngine.Close(); err != nil {
		t.Fatalf("close first engine: %v", err)
	}
	if errs := firstSeed.Close(); len(errs) != 0 {
		t.Fatalf("close first seed client: %v", errs)
	}

	contentSum := sha256.Sum256([]byte(content))
	contentHash := hex.EncodeToString(contentSum[:])
	contentPath := filepath.Join(storage.Path(), dataset.InfoHash, contentHash[:2], contentHash)
	partPath := contentPath + ".part"
	if err := os.Remove(contentPath); err != nil {
		t.Fatalf("remove completed content file: %v", err)
	}
	if err := os.WriteFile(partPath, []byte(content[:len(content)/2]), 0o644); err != nil {
		t.Fatalf("write partial download file: %v", err)
	}

	resumedEngine, err := newTorrentEngine(serverConfig, storage, options)
	if err != nil {
		t.Fatalf("new resumed engine: %v", err)
	}
	defer func() {
		if err := resumedEngine.Close(); err != nil {
			t.Errorf("close resumed engine: %v", err)
		}
	}()
	resumedTorrent := resumedEngine.torrents[dataset.InfoHash]
	if resumedTorrent == nil {
		t.Fatal("resumed engine did not load incomplete dataset")
	}
	secondSeed := newDisabledTestTorrentClient(t, seedDir)
	secondSeedTorrent, _, err := secondSeed.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(metaInfo))
	if err != nil {
		t.Fatalf("add second seed torrent: %v", err)
	}
	secondSeedTorrent.DisallowDataDownload()
	waitForTorrentComplete(t, secondSeedTorrent, "second seed torrent")
	waitForInitialHash(t, resumedTorrent)
	resumedTorrent.AddClientPeer(secondSeed)
	waitForTorrentComplete(t, resumedTorrent, "resumed engine dataset")
	finalContent, err := os.ReadFile(contentPath)
	if err != nil || string(finalContent) != content {
		t.Fatalf("resumed dataset content differs: %v", err)
	}
	if _, err := os.Stat(partPath); !os.IsNotExist(err) {
		t.Fatalf("part file still exists after resume: %v", err)
	}
	reports, err := resumedEngine.Report()
	if err != nil || len(reports) != 1 || reports[0].DownloadedBytes != info.TotalLength() {
		t.Fatalf("resumed report = %+v, %v", reports, err)
	}
}

func TestTorrentEngineDownloadsReportsAndSeedsAfterRestart(t *testing.T) {
	seedDir, torrentDir, dataset, content := ingestEngineTestDataset(t)
	torrentData, err := os.ReadFile(filepath.Join(torrentDir, dataset.Name+".torrent"))
	if err != nil {
		t.Fatalf("read ingested torrent: %v", err)
	}
	metaInfo, err := metainfo.Load(bytes.NewReader(torrentData))
	if err != nil {
		t.Fatalf("load torrent: %v", err)
	}
	info, err := metaInfo.UnmarshalInfo()
	if err != nil {
		t.Fatalf("decode torrent info: %v", err)
	}
	expectedLength := info.TotalLength()

	storageDir := filepath.Join(t.TempDir(), "provider-storage")
	serverConfig := ServerConfig{
		URL:                    "https://operator.example",
		StorageDir:             storageDir,
		AllocatedBytes:         1 << 20,
		UploadBytesPerSecond:   1 << 20,
		DownloadBytesPerSecond: 2 << 20,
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
	if err := os.WriteFile(torrentPath(storage.Path(), dataset.InfoHash), torrentData, 0o644); err != nil {
		t.Fatalf("write client torrent metadata: %v", err)
	}

	options := torrentEngineOptions{DisableDHT: true, DisableTrackers: true, DisablePortForwarding: true}
	engine, err := newTorrentEngine(serverConfig, storage, options)
	if err != nil {
		t.Fatalf("new torrent engine: %v", err)
	}
	if engine.LocalPort() == 0 {
		t.Fatal("engine did not choose a listening port")
	}

	seedClient := newDisabledTestTorrentClient(t, seedDir)
	seedTorrent, _, err := seedClient.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(metaInfo))
	if err != nil {
		t.Fatalf("add seed torrent: %v", err)
	}
	seedTorrent.DisallowDataDownload()
	waitForTorrentComplete(t, seedTorrent, "seed torrent")
	if err := engine.SyncWanted(context.Background(), []string{dataset.InfoHash}); err != nil {
		t.Fatalf("sync wanted: %v", err)
	}
	engineTorrent := engine.torrents[dataset.InfoHash]
	if engineTorrent == nil {
		t.Fatal("wanted dataset was not added to engine")
	}
	waitForInitialHash(t, engineTorrent)
	engineTorrent.AddClientPeer(seedClient)
	waitForTorrentComplete(t, engineTorrent, "engine loopback download")

	contentSum := sha256.Sum256([]byte(content))
	contentHash := hex.EncodeToString(contentSum[:])
	datasetDir := filepath.Join(storage.Path(), dataset.InfoHash)
	seedDatasetDir := filepath.Join(seedDir, dataset.Name)
	for _, relative := range []string{"manifest", contentHash[:2] + "/" + contentHash} {
		downloaded, err := os.ReadFile(filepath.Join(datasetDir, filepath.FromSlash(relative)))
		if err != nil {
			t.Fatalf("read downloaded %s: %v", relative, err)
		}
		expected, err := os.ReadFile(filepath.Join(seedDatasetDir, filepath.FromSlash(relative)))
		if err != nil {
			t.Fatalf("read seed %s: %v", relative, err)
		}
		if !bytes.Equal(downloaded, expected) {
			t.Fatalf("downloaded %s differs from seed", relative)
		}
	}
	err = filepath.WalkDir(datasetDir, func(path string, entry os.DirEntry, walkErr error) error {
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
	reports, err := engine.Report()
	if err != nil {
		t.Fatalf("report engine progress: %v", err)
	}
	if len(reports) != 1 || reports[0].InfoHash != dataset.InfoHash ||
		reports[0].DownloadedBytes != expectedLength || !reports[0].Wanted {
		t.Fatalf("engine report = %+v, want complete wanted dataset length %d", reports, expectedLength)
	}
	if err := engine.Close(); err != nil {
		t.Fatalf("close engine: %v", err)
	}
	if errs := seedClient.Close(); len(errs) != 0 {
		t.Fatalf("close seed client: %v", errs)
	}

	restarted, err := newTorrentEngine(serverConfig, storage, options)
	if err != nil {
		t.Fatalf("restart torrent engine: %v", err)
	}
	defer func() {
		if err := restarted.Close(); err != nil {
			t.Errorf("close restarted engine: %v", err)
		}
	}()
	restartedTorrent := restarted.torrents[dataset.InfoHash]
	if restartedTorrent == nil {
		t.Fatal("restarted engine did not load local dataset")
	}
	deadline := time.Now().Add(10 * time.Second)
	for restartedTorrent.BytesCompleted() != expectedLength || !restartedTorrent.Seeding() {
		if time.Now().After(deadline) {
			t.Fatalf("restarted torrent completed=%d seeding=%v, want %d true",
				restartedTorrent.BytesCompleted(), restartedTorrent.Seeding(), expectedLength)
		}
		time.Sleep(10 * time.Millisecond)
	}
	reports, err = restarted.Report()
	if err != nil {
		t.Fatalf("report restarted progress: %v", err)
	}
	if len(reports) != 1 || reports[0].DownloadedBytes != expectedLength || reports[0].Wanted {
		t.Fatalf("restarted report = %+v", reports)
	}
	if err := restarted.SyncWanted(context.Background(), []string{dataset.InfoHash}); err != nil {
		t.Fatalf("mark restarted dataset wanted: %v", err)
	}
	reports, err = restarted.Report()
	if err != nil || len(reports) != 1 || !reports[0].Wanted {
		t.Fatalf("report after wanted sync = %+v, %v", reports, err)
	}

	leecherDir := t.TempDir()
	leecherClient := newDisabledTestTorrentClient(t, leecherDir)
	leecherTorrent, _, err := leecherClient.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(metaInfo))
	if err != nil {
		t.Fatalf("add leecher torrent: %v", err)
	}
	leecherTorrent.AddClientPeer(restarted.client)
	leecherTorrent.DownloadAll()
	waitForTorrentComplete(t, leecherTorrent, "offline leecher dataset")
	leecherFile, err := os.ReadFile(filepath.Join(
		leecherDir,
		dataset.Name,
		contentHash[:2],
		contentHash,
	))
	if err != nil || string(leecherFile) != content {
		t.Fatalf("leecher file differs after offline seed: %v", err)
	}
}
