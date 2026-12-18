package seeder

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"

	"github.com/skorokithakis/elephant/internal/catalogue"
	"github.com/skorokithakis/elephant/internal/ingest"
	"github.com/skorokithakis/elephant/internal/published"
)

type testPaths struct {
	cataloguePath string
	sourceDir     string
	seedDir       string
	torrentDir    string
}

func newTestPaths(t *testing.T) testPaths {
	t.Helper()
	root := t.TempDir()
	paths := testPaths{
		cataloguePath: filepath.Join(root, "catalogue.db"),
		sourceDir:     filepath.Join(root, "source"),
		seedDir:       filepath.Join(root, "seed"),
		torrentDir:    filepath.Join(root, "torrents"),
	}
	if err := os.Mkdir(paths.sourceDir, 0o755); err != nil {
		t.Fatalf("create source directory: %v", err)
	}
	return paths
}

func writeSourceFile(t *testing.T, root, relative, content string) {
	t.Helper()
	path := filepath.Join(root, filepath.FromSlash(relative))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("create parent for %s: %v", relative, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write source file %s: %v", relative, err)
	}
}

func ingestFiles(t *testing.T, paths testPaths, fileCap int, files map[string]string) ingest.Result {
	t.Helper()
	for name, content := range files {
		writeSourceFile(t, paths.sourceDir, name, content)
	}
	store, err := catalogue.Open(paths.cataloguePath)
	if err != nil {
		t.Fatalf("open catalogue: %v", err)
	}
	defer store.Close()
	result, err := ingest.Run(context.Background(), store, ingest.Options{
		SourceDir:  paths.sourceDir,
		SeedDir:    paths.seedDir,
		TorrentDir: paths.torrentDir,
		Collection: "coll",
		TrackerURL: "https://tracker.example/announce",
		SizeCap:    1 << 20,
		FileCap:    fileCap,
	})
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	return result
}

func refreshSnapshot(t *testing.T, paths testPaths) *published.Snapshot {
	t.Helper()
	store, err := catalogue.Open(paths.cataloguePath)
	if err != nil {
		t.Fatalf("open catalogue for snapshot: %v", err)
	}
	defer store.Close()
	publishedStore := published.NewStore(store)
	if err := publishedStore.Refresh(context.Background()); err != nil {
		t.Fatalf("refresh published store: %v", err)
	}
	return publishedStore.Snapshot()
}

func newTestSeeder(t *testing.T, paths testPaths) *Seeder {
	t.Helper()
	instance, err := New(Options{
		SeedDir:         paths.seedDir,
		TorrentDir:      paths.torrentDir,
		ListenAddress:   "127.0.0.1:0",
		DisableDHT:      true,
		DisableTrackers: true,
	})
	if err != nil {
		t.Fatalf("new seeder: %v", err)
	}
	t.Cleanup(func() {
		if err := instance.Close(); err != nil {
			t.Errorf("close seeder: %v", err)
		}
	})
	return instance
}

func fileDigest(content []byte) string {
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:])
}

type seedSnapshotEntry struct {
	digest  string
	mode    os.FileMode
	modTime time.Time
}

func snapshotSeedTree(t *testing.T, root string) map[string]seedSnapshotEntry {
	t.Helper()
	entries := make(map[string]seedSnapshotEntry)
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		entries[relative] = seedSnapshotEntry{
			digest:  fileDigest(content),
			mode:    info.Mode(),
			modTime: info.ModTime(),
		}
		return nil
	})
	if err != nil {
		t.Fatalf("snapshot seed tree: %v", err)
	}
	return entries
}

func TestReadOnlyStorageReadsWithoutWriting(t *testing.T) {
	paths := newTestPaths(t)
	result := ingestFiles(t, paths, 10, map[string]string{
		"a.txt": "alpha content",
		"b.txt": "bravo content",
	})
	dataset := result.Datasets[0]
	torrentPath := filepath.Join(paths.torrentDir, dataset.Name+".torrent")
	metaInfo, err := metainfo.LoadFromFile(torrentPath)
	if err != nil {
		t.Fatalf("load torrent: %v", err)
	}
	info, err := metaInfo.UnmarshalInfo()
	if err != nil {
		t.Fatalf("decode torrent info: %v", err)
	}
	before := snapshotSeedTree(t, paths.seedDir)
	storage := newReadOnlyStorage(paths.seedDir)
	impl, err := storage.OpenTorrent(context.Background(), &info, metaInfo.HashInfoBytes())
	if err != nil {
		t.Fatalf("open read-only torrent: %v", err)
	}
	piece := impl.Piece(info.Piece(0))
	if completion := piece.Completion(); completion.Ok || completion.Complete {
		t.Fatalf("completion = %+v, want unknown so the client verifies pieces", completion)
	}
	pieceBytes := make([]byte, info.TotalLength())
	if read, err := piece.ReadAt(pieceBytes, 0); err != nil || int64(read) != info.TotalLength() {
		t.Fatalf("read seed piece = %d, %v; want %d bytes", read, err, info.TotalLength())
	}
	if _, err := piece.WriteAt([]byte("corrupt"), 0); err == nil {
		t.Fatal("write to seed storage succeeded")
	}
	if err := piece.MarkComplete(); err != nil {
		t.Fatalf("mark complete: %v", err)
	}
	if err := piece.MarkNotComplete(); err != nil {
		t.Fatalf("mark not complete: %v", err)
	}
	after := snapshotSeedTree(t, paths.seedDir)
	if len(after) != len(before) {
		t.Fatalf("seed files changed from %d to %d", len(before), len(after))
	}
	for path, state := range before {
		if after[path] != state {
			t.Fatalf("seed file %s changed: before %+v after %+v", path, state, after[path])
		}
	}

	if err := os.Remove(filepath.Join(paths.seedDir, dataset.Name, "manifest")); err != nil {
		t.Fatalf("remove seed file: %v", err)
	}
	if _, err := storage.OpenTorrent(context.Background(), &info, metaInfo.HashInfoBytes()); err == nil {
		t.Fatal("missing seed file was accepted")
	}
	if _, err := os.Stat(filepath.Join(paths.seedDir, dataset.Name, "manifest")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing seed file was recreated: %v", err)
	}
}

func TestSeederServesReadOnlyDatasetToLoopbackPeer(t *testing.T) {
	paths := newTestPaths(t)
	result := ingestFiles(t, paths, 10, map[string]string{
		"a.txt": "alpha content",
		"b.txt": strings.Repeat("bravo ", 100),
	})
	dataset := result.Datasets[0]
	before := snapshotSeedTree(t, paths.seedDir)
	instance := newTestSeeder(t, paths)
	if err := instance.Sync(context.Background(), refreshSnapshot(t, paths)); err != nil {
		t.Fatalf("sync seeder: %v", err)
	}

	torrentPath := filepath.Join(paths.torrentDir, dataset.Name+".torrent")
	metaInfo, err := metainfo.LoadFromFile(torrentPath)
	if err != nil {
		t.Fatalf("load torrent: %v", err)
	}
	info, err := metaInfo.UnmarshalInfo()
	if err != nil {
		t.Fatalf("decode torrent info: %v", err)
	}
	leecherDir := t.TempDir()
	leecherConfig := torrent.NewDefaultClientConfig()
	leecherConfig.ListenHost = func(string) string { return "127.0.0.1" }
	leecherConfig.ListenPort = 0
	leecherConfig.DisableIPv6 = true
	leecherConfig.NoDHT = true
	leecherConfig.DisableTrackers = true
	leecherConfig.NoDefaultPortForwarding = true
	leecherConfig.DataDir = leecherDir
	leecher, err := torrent.NewClient(leecherConfig)
	if err != nil {
		t.Fatalf("new leecher client: %v", err)
	}
	defer leecher.Close()
	leecherTorrent, _, err := leecher.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(metaInfo))
	if err != nil {
		t.Fatalf("add leecher torrent: %v", err)
	}
	leecherTorrent.AddClientPeer(instance.client)
	leecherTorrent.DownloadAll()
	select {
	case <-leecherTorrent.Complete().On():
	case <-time.After(10 * time.Second):
		t.Fatal("leecher did not complete loopback download")
	}

	for _, fileInfo := range info.Files {
		relative := filepath.Join(fileInfo.BestPath()...)
		seedContent, err := os.ReadFile(filepath.Join(paths.seedDir, dataset.Name, relative))
		if err != nil {
			t.Fatalf("read seed file %s: %v", relative, err)
		}
		downloadedContent, err := os.ReadFile(filepath.Join(leecherDir, dataset.Name, relative))
		if err != nil {
			t.Fatalf("read downloaded file %s: %v", relative, err)
		}
		if !bytes.Equal(seedContent, downloadedContent) {
			t.Fatalf("downloaded file %s differs from seed file", relative)
		}
	}
	after := snapshotSeedTree(t, paths.seedDir)
	if len(after) != len(before) {
		t.Fatalf("seed files changed from %d to %d", len(before), len(after))
	}
	for path, state := range before {
		if after[path] != state {
			t.Fatalf("seed file %s changed: before %+v after %+v", path, state, after[path])
		}
	}
}

func TestSeederDoesNotAdvertiseSameSizeCorruption(t *testing.T) {
	paths := newTestPaths(t)
	content := "original content"
	result := ingestFiles(t, paths, 10, map[string]string{"a.txt": content})
	dataset := result.Datasets[0]
	sum := sha256.Sum256([]byte(content))
	hash := hex.EncodeToString(sum[:])
	seedPath := filepath.Join(paths.seedDir, dataset.Name, hash[:2], hash)
	corrupt := []byte(strings.Repeat("x", len(content)))
	if err := os.WriteFile(seedPath, corrupt, 0o644); err != nil {
		t.Fatalf("corrupt seed file: %v", err)
	}
	before := snapshotSeedTree(t, paths.seedDir)
	instance := newTestSeeder(t, paths)
	if err := instance.Sync(context.Background(), refreshSnapshot(t, paths)); err != nil {
		t.Fatalf("sync seeder: %v", err)
	}
	seededTorrent, found := instance.client.Torrent(metainfo.NewHashFromHex(dataset.InfoHash))
	if !found {
		t.Fatal("corrupt dataset was not added to client")
	}
	verifyContext, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := seededTorrent.VerifyDataContext(verifyContext); err != nil {
		t.Fatalf("verify seeded torrent: %v", err)
	}
	if seededTorrent.BytesCompleted() == dataset.SizeBytes || seededTorrent.Complete().Bool() {
		t.Fatal("corrupt seed piece was marked complete")
	}
	after := snapshotSeedTree(t, paths.seedDir)
	if len(after) != len(before) {
		t.Fatalf("seed files changed from %d to %d", len(before), len(after))
	}
	for path, state := range before {
		if after[path] != state {
			t.Fatalf("seed file %s changed: before %+v after %+v", path, state, after[path])
		}
	}
}

func TestSeederIsolatesFailedTorrentAndRetries(t *testing.T) {
	paths := newTestPaths(t)
	result := ingestFiles(t, paths, 1, map[string]string{"a.txt": "alpha", "b.txt": "bravo"})
	if len(result.Datasets) != 2 {
		t.Fatalf("datasets = %+v, want 2", result.Datasets)
	}
	datasets := append([]catalogue.Dataset(nil), result.Datasets...)
	sort.Slice(datasets, func(left, right int) bool {
		return datasets[left].InfoHash < datasets[right].InfoHash
	})
	failed := datasets[0]
	healthy := datasets[1]
	failedTorrentPath := filepath.Join(paths.torrentDir, failed.Name+".torrent")
	failedTorrent, err := os.ReadFile(failedTorrentPath)
	if err != nil {
		t.Fatalf("read failed torrent: %v", err)
	}
	if err := os.Remove(failedTorrentPath); err != nil {
		t.Fatalf("remove failed torrent: %v", err)
	}

	instance := newTestSeeder(t, paths)
	snapshot := refreshSnapshot(t, paths)
	if err := instance.Sync(context.Background(), snapshot); err == nil {
		t.Fatal("sync with missing torrent returned no error")
	}
	if instance.IsSeeding(failed.InfoHash) {
		t.Fatal("failed dataset was marked as seeding")
	}
	if !instance.IsSeeding(healthy.InfoHash) {
		t.Fatal("healthy dataset after failed one was not seeded")
	}
	failedHashes := instance.FailedInfoHashes()
	if _, found := failedHashes[failed.InfoHash]; !found {
		t.Fatalf("failed info hashes = %v, want %s", failedHashes, failed.InfoHash)
	}
	if _, found := failedHashes[healthy.InfoHash]; found {
		t.Fatalf("healthy dataset in failed info hashes: %v", failedHashes)
	}

	if err := os.WriteFile(failedTorrentPath, failedTorrent, 0o644); err != nil {
		t.Fatalf("restore failed torrent: %v", err)
	}
	if err := instance.Sync(context.Background(), snapshot); err != nil {
		t.Fatalf("retry sync: %v", err)
	}
	if !instance.IsSeeding(failed.InfoHash) || !instance.IsSeeding(healthy.InfoHash) {
		t.Fatal("retried dataset was not seeded")
	}
	if failedHashes := instance.FailedInfoHashes(); len(failedHashes) != 0 {
		t.Fatalf("failed info hashes after retry = %v, want empty", failedHashes)
	}
}

func TestSeederSyncAddsNewPublishedDatasets(t *testing.T) {
	paths := newTestPaths(t)
	first := ingestFiles(t, paths, 10, map[string]string{"a.txt": "alpha"})
	instance := newTestSeeder(t, paths)
	if err := instance.Sync(context.Background(), refreshSnapshot(t, paths)); err != nil {
		t.Fatalf("first sync: %v", err)
	}
	if count := len(instance.client.Torrents()); count != 1 {
		t.Fatalf("seeded torrents = %d, want 1", count)
	}

	second := ingestFiles(t, paths, 10, map[string]string{"b.txt": "bravo"})
	if err := instance.Sync(context.Background(), refreshSnapshot(t, paths)); err != nil {
		t.Fatalf("second sync: %v", err)
	}
	if count := len(instance.client.Torrents()); count != 2 {
		t.Fatalf("seeded torrents = %d, want 2", count)
	}
	for _, dataset := range []catalogue.Dataset{first.Datasets[0], second.Datasets[0]} {
		infoHash := metainfo.NewHashFromHex(dataset.InfoHash)
		if _, found := instance.client.Torrent(infoHash); !found {
			t.Fatalf("dataset %s was not added to client", dataset.Name)
		}
	}
}
