package client

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
)

type recoveryDataset struct {
	name        string
	infoHash    string
	content     []byte
	contentHash string
	manifest    []byte
	metaInfo    *metainfo.MetaInfo
	info        metainfo.Info
	torrentData []byte
}

func buildRecoveryDataset(t *testing.T, name string, content []byte, pieceLength int64) recoveryDataset {
	t.Helper()
	sum := sha256.Sum256(content)
	contentHash := hex.EncodeToString(sum[:])
	manifest := []byte(contentHash + "  example.bin\n")
	info := metainfo.Info{
		PieceLength: pieceLength,
		Name:        name,
		Files: []metainfo.FileInfo{
			{Path: []string{contentHash[:2], contentHash}, Length: int64(len(content))},
			{Path: []string{"manifest"}, Length: int64(len(manifest))},
		},
	}
	if err := info.GeneratePieces(func(fileInfo metainfo.FileInfo) (io.ReadCloser, error) {
		path, err := validatedTorrentRelativePath(fileInfo.BestPath())
		if err != nil {
			return nil, err
		}
		if path == "manifest" {
			return io.NopCloser(bytes.NewReader(manifest)), nil
		}
		return io.NopCloser(bytes.NewReader(content)), nil
	}); err != nil {
		t.Fatalf("generate pieces: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("encode torrent info: %v", err)
	}
	metaInfo := &metainfo.MetaInfo{
		Announce:  "https://tracker.example/announce",
		InfoBytes: infoBytes,
	}
	var encoded bytes.Buffer
	if err := metaInfo.Write(&encoded); err != nil {
		t.Fatalf("encode torrent: %v", err)
	}
	return recoveryDataset{
		name:        name,
		infoHash:    metaInfo.HashInfoBytes().HexString(),
		content:     content,
		contentHash: contentHash,
		manifest:    manifest,
		metaInfo:    metaInfo,
		info:        info,
		torrentData: encoded.Bytes(),
	}
}

func writeSeedDataset(t *testing.T, seedDir string, dataset recoveryDataset) {
	t.Helper()
	datasetDir := filepath.Join(seedDir, dataset.name)
	contentPath := filepath.Join(datasetDir, dataset.contentHash[:2], dataset.contentHash)
	if err := os.MkdirAll(filepath.Dir(contentPath), 0o755); err != nil {
		t.Fatalf("create seed content dir: %v", err)
	}
	if err := os.WriteFile(contentPath, dataset.content, 0o644); err != nil {
		t.Fatalf("write seed content: %v", err)
	}
	if err := os.WriteFile(filepath.Join(datasetDir, "manifest"), dataset.manifest, 0o644); err != nil {
		t.Fatalf("write seed manifest: %v", err)
	}
}

func newRecoveryStorage(t *testing.T, serverConfig ServerConfig, datasets ...recoveryDataset) *Storage {
	t.Helper()
	storage, err := OpenStorage(serverConfig)
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	t.Cleanup(func() {
		if err := storage.Close(); err != nil {
			t.Errorf("close storage: %v", err)
		}
	})
	if err := ensureStorageSubdirectory(filepath.Join(storage.Path(), TorrentsDirName)); err != nil {
		t.Fatalf("create torrent directory: %v", err)
	}
	for _, dataset := range datasets {
		if err := os.WriteFile(torrentPath(storage.Path(), dataset.infoHash), dataset.torrentData, 0o644); err != nil {
			t.Fatalf("write client torrent metadata: %v", err)
		}
	}
	return storage
}

func waitForDatasetInstalled(t *testing.T, torrentInstance *torrent.Torrent, dataset recoveryDataset, storageRoot, description string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	datasetDir := filepath.Join(storageRoot, dataset.infoHash)
	for {
		installed := torrentInstance.BytesCompleted() == dataset.info.TotalLength()
		if installed {
			paths := []string{
				filepath.Join(datasetDir, dataset.contentHash[:2], dataset.contentHash),
				filepath.Join(datasetDir, "manifest"),
			}
			for _, path := range paths {
				info, err := os.Lstat(path)
				if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
					installed = false
					break
				}
			}
		}
		if installed {
			walkErr := filepath.WalkDir(datasetDir, func(path string, entry os.DirEntry, err error) error {
				if err != nil {
					return err
				}
				if !entry.IsDir() && strings.HasSuffix(path, ".part") {
					installed = false
				}
				return nil
			})
			if walkErr != nil {
				installed = false
			}
		}
		if installed {
			return
		}
		if time.Now().After(deadline) {
			entries := make([]string, 0)
			_ = filepath.WalkDir(datasetDir, func(path string, entry os.DirEntry, err error) error {
				if err == nil {
					entries = append(entries, fmt.Sprintf("%s/%s", path, entry.Type()))
				}
				return nil
			})
			t.Fatalf("%s was not fully installed: bytes=%d/%d info=%v seeding=%v runs=%s stats=%+v entries=%v",
				description, torrentInstance.BytesCompleted(), dataset.info.TotalLength(),
				torrentInstance.Info() != nil, torrentInstance.Seeding(), torrentInstance.PieceStateRuns(),
				torrentInstance.Stats(), entries)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestInterruptedLargePartKeepsCompletePiecesAfterRestart(t *testing.T) {
	content := bytes.Repeat([]byte("q"), 150_000)
	dataset := buildRecoveryDataset(t, "coll-000001", content, 64<<10)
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
	if err := os.MkdirAll(filepath.Dir(contentPath), 0o755); err != nil {
		t.Fatalf("create provider content dir: %v", err)
	}
	interrupted := content[:100_000]
	if err := os.WriteFile(contentPath+".part", interrupted, 0o644); err != nil {
		t.Fatalf("write interrupted staging file: %v", err)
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
	if !engineTorrent.PieceState(0).Complete {
		t.Fatalf("complete piece in interrupted staging did not survive restart: state=%+v", engineTorrent.PieceState(0))
	}
	if engineTorrent.PieceState(1).Complete {
		t.Fatal("incomplete piece was marked complete")
	}
	if engineTorrent.BytesCompleted() < dataset.info.PieceLength ||
		engineTorrent.BytesCompleted() >= dataset.info.TotalLength() {
		t.Fatalf("completed bytes = %d, want partial progress preserving piece 0", engineTorrent.BytesCompleted())
	}

	seedClient := newDisabledTestTorrentClient(t, seedDir)
	seedTorrent, _, err := seedClient.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(dataset.metaInfo))
	if err != nil {
		t.Fatalf("add seed torrent: %v", err)
	}
	seedTorrent.DisallowDataDownload()
	waitForTorrentComplete(t, seedTorrent, "seed torrent")
	engineTorrent.AddClientPeer(seedClient)
	waitForDatasetInstalled(t, engineTorrent, dataset, storage.Path(), "engine resumed dataset")
	if err := engine.Close(); err != nil {
		t.Fatalf("close engine: %v", err)
	}
	finalContent, err := os.ReadFile(contentPath)
	if err != nil || !bytes.Equal(finalContent, content) {
		t.Fatalf("resumed content differs: %v", err)
	}
	if _, err := os.Stat(contentPath + ".part"); !os.IsNotExist(err) {
		t.Fatalf("staging file remains after completion: %v", err)
	}
}

func TestPrivateStorageRecoversInterruptedStaging(t *testing.T) {
	content := bytes.Repeat([]byte("staging"), 1000)
	dataset := buildRecoveryDataset(t, "coll-000001", content, 64<<10)
	root := t.TempDir()
	datasetDir := filepath.Join(root, dataset.infoHash)
	contentPath := filepath.Join(datasetDir, dataset.contentHash[:2], dataset.contentHash)
	manifestPath := filepath.Join(datasetDir, "manifest")
	if err := os.MkdirAll(filepath.Dir(contentPath), 0o755); err != nil {
		t.Fatalf("create dataset dirs: %v", err)
	}
	if err := os.WriteFile(contentPath, content, 0o644); err != nil {
		t.Fatalf("write content: %v", err)
	}
	if err := os.WriteFile(manifestPath, dataset.manifest, 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	if err := os.Chmod(contentPath, 0o444); err != nil {
		t.Fatalf("chmod content: %v", err)
	}
	if err := os.Chmod(manifestPath, 0o444); err != nil {
		t.Fatalf("chmod manifest: %v", err)
	}
	partPath := contentPath + ".part"
	copyTempPath := partPath + ".copy"
	if err := os.WriteFile(partPath, content[:len(content)/2], 0o644); err != nil {
		t.Fatalf("write incomplete private copy: %v", err)
	}
	if err := os.WriteFile(copyTempPath, []byte("partial copy"), 0o644); err != nil {
		t.Fatalf("write partial copy temp: %v", err)
	}
	linkTempPath := filepath.Join(filepath.Dir(contentPath), ".elephant-link-leftover")
	if err := os.Link(contentPath, linkTempPath); err != nil {
		t.Fatalf("create interrupted hard link temp: %v", err)
	}
	privateStore := newPrivateStorage(root)
	impl, err := privateStore.OpenTorrent(context.Background(), &dataset.info, dataset.metaInfo.HashInfoBytes())
	if err != nil {
		t.Fatalf("open torrent storage: %v", err)
	}
	for _, path := range []string{partPath, copyTempPath, linkTempPath} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("interrupted staging %s was not removed: %v", path, err)
		}
	}
	expected := append(append([]byte(nil), content...), dataset.manifest...)
	buffer := make([]byte, len(expected))
	read, err := impl.Piece(dataset.info.Piece(0)).ReadAt(buffer, 0)
	if err != nil || read != len(expected) || !bytes.Equal(buffer, expected) {
		t.Fatalf("recovered final file read = %d, %v", read, err)
	}
}

func TestTorrentEngineRepairsSharedDatasetSpanningPieces(t *testing.T) {
	content := bytes.Repeat([]byte("repair"), 40_000)
	datasetA := buildRecoveryDataset(t, "coll-000001", content, 64<<10)
	datasetB := buildRecoveryDataset(t, "coll-000002", content, 64<<10)
	seedDir := t.TempDir()
	writeSeedDataset(t, seedDir, datasetA)
	writeSeedDataset(t, seedDir, datasetB)
	serverConfig := ServerConfig{
		URL:                    "https://operator.example",
		StorageDir:             filepath.Join(t.TempDir(), "provider-storage"),
		AllocatedBytes:         16 << 20,
		UploadBytesPerSecond:   100 << 20,
		DownloadBytesPerSecond: 100 << 20,
		ListenAddress:          "127.0.0.1:0",
	}
	storage := newRecoveryStorage(t, serverConfig, datasetA, datasetB)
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
	if err := engine.SyncWanted(context.Background(), []string{datasetA.infoHash}); err != nil {
		t.Fatalf("sync wanted A: %v", err)
	}
	seedClientA := newDisabledTestTorrentClient(t, seedDir)
	seedTorrentA, _, err := seedClientA.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(datasetA.metaInfo))
	if err != nil {
		t.Fatalf("add seed A: %v", err)
	}
	seedTorrentA.DisallowDataDownload()
	waitForTorrentComplete(t, seedTorrentA, "seed A")
	engineTorrentA := engine.torrents[datasetA.infoHash]
	waitForInitialHash(t, engineTorrentA)
	engineTorrentA.AddClientPeer(seedClientA)
	waitForDatasetInstalled(t, engineTorrentA, datasetA, storage.Path(), "engine A")
	if errs := seedClientA.Close(); len(errs) != 0 {
		t.Fatalf("close seed A: %v", errs)
	}

	if err := engine.SyncWanted(context.Background(), []string{datasetA.infoHash, datasetB.infoHash}); err != nil {
		t.Fatalf("sync wanted A and B: %v", err)
	}
	engineTorrentB := engine.torrents[datasetB.infoHash]
	seedClientB := newDisabledTestTorrentClient(t, seedDir)
	seedTorrentB, _, err := seedClientB.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(datasetB.metaInfo))
	if err != nil {
		t.Fatalf("add seed B: %v", err)
	}
	seedTorrentB.DisallowDataDownload()
	waitForTorrentComplete(t, seedTorrentB, "seed B")
	waitForInitialHash(t, engineTorrentB)
	engineTorrentB.AddClientPeer(seedClientB)
	waitForDatasetInstalled(t, engineTorrentB, datasetB, storage.Path(), "engine B")
	if errs := seedClientB.Close(); len(errs) != 0 {
		t.Fatalf("close seed B: %v", errs)
	}

	pathContentA := filepath.Join(storage.Path(), datasetA.infoHash, datasetA.contentHash[:2], datasetA.contentHash)
	pathManifestA := filepath.Join(storage.Path(), datasetA.infoHash, "manifest")
	pathContentB := filepath.Join(storage.Path(), datasetB.infoHash, datasetB.contentHash[:2], datasetB.contentHash)
	pathManifestB := filepath.Join(storage.Path(), datasetB.infoHash, "manifest")
	contentAInfo, err := os.Lstat(pathContentA)
	if err != nil {
		t.Fatalf("stat A content: %v", err)
	}
	contentBInfo, err := os.Lstat(pathContentB)
	if err != nil {
		t.Fatalf("stat B content: %v", err)
	}
	if !os.SameFile(contentAInfo, contentBInfo) {
		t.Fatal("test setup did not hard link shared content")
	}
	manifestAOriginal, err := os.ReadFile(pathManifestA)
	if err != nil {
		t.Fatalf("read A manifest: %v", err)
	}
	manifestBInfo, err := os.Lstat(pathManifestB)
	if err != nil {
		t.Fatalf("stat B manifest: %v", err)
	}
	corruptManifest := append([]byte(nil), datasetB.manifest...)
	corruptManifest[len(corruptManifest)-2] ^= 0xff
	if err := os.Chmod(pathManifestB, 0o644); err != nil {
		t.Fatalf("chmod B manifest for corruption: %v", err)
	}
	if err := os.WriteFile(pathManifestB, corruptManifest, 0o644); err != nil {
		t.Fatalf("corrupt B manifest: %v", err)
	}

	if err := engine.verifyAll(context.Background()); err != nil {
		t.Fatalf("verify all: %v", err)
	}
	if engineTorrentB.BytesCompleted() >= datasetB.info.TotalLength() {
		t.Fatal("corrupt shared dataset was not reported incomplete after verification")
	}
	reports, err := engine.Report()
	if err != nil {
		t.Fatalf("report after verification: %v", err)
	}
	foundIncomplete := false
	for _, report := range reports {
		if report.InfoHash == datasetB.infoHash && report.DownloadedBytes < datasetB.info.TotalLength() {
			foundIncomplete = true
		}
	}
	if !foundIncomplete {
		t.Fatalf("report lacks incomplete dataset B: %+v", reports)
	}
	if _, err := os.Stat(pathManifestB); !os.IsNotExist(err) {
		t.Fatalf("unshared corrupt manifest was not moved to staging: %v", err)
	}
	manifestPartInfo, err := os.Lstat(pathManifestB + ".part")
	if err != nil {
		t.Fatalf("stat staged B manifest: %v", err)
	}
	if !os.SameFile(manifestBInfo, manifestPartInfo) {
		t.Fatal("unshared repair file was duplicated instead of moved")
	}
	partContentB := pathContentB + ".part"
	partBInfo, err := os.Lstat(partContentB)
	if err != nil {
		t.Fatalf("shared content was not given a private repair copy: %v", err)
	}
	if _, err := os.Lstat(pathContentB); !os.IsNotExist(err) {
		t.Fatalf("redundant shared final link was not released: %v", err)
	}
	if partBInfo.Size() != int64(len(content)) {
		t.Fatalf("private repair copy size = %d, want %d", partBInfo.Size(), len(content))
	}
	if contentAAfter, err := os.ReadFile(pathContentA); err != nil || !bytes.Equal(contentAAfter, content) {
		t.Fatalf("shared content A changed during repair preparation: %v", err)
	}
	if contentPartAfter, err := os.ReadFile(partContentB); err != nil || !bytes.Equal(contentPartAfter, content) {
		t.Fatalf("private repair copy B changed during repair preparation: %v", err)
	}

	repairSeedClient := newDisabledTestTorrentClient(t, seedDir)
	repairSeedTorrent, _, err := repairSeedClient.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(datasetB.metaInfo))
	if err != nil {
		t.Fatalf("add repair seed B: %v", err)
	}
	repairSeedTorrent.DisallowDataDownload()
	waitForTorrentComplete(t, repairSeedTorrent, "repair seed B")
	engineTorrentB.AddClientPeer(repairSeedClient)
	waitForDatasetInstalled(t, engineTorrentB, datasetB, storage.Path(), "repaired engine B")
	reports, err = engine.Report()
	if err != nil {
		t.Fatalf("report after repair: %v", err)
	}
	for _, report := range reports {
		if report.InfoHash == datasetB.infoHash && report.DownloadedBytes != datasetB.info.TotalLength() {
			t.Fatalf("repaired dataset B report = %+v", report)
		}
	}
	repairedBManifest, err := os.ReadFile(pathManifestB)
	if err != nil || !bytes.Equal(repairedBManifest, datasetB.manifest) {
		t.Fatalf("repaired B manifest = %q, %v", repairedBManifest, err)
	}
	repairedAManifest, err := os.ReadFile(pathManifestA)
	if err != nil || !bytes.Equal(repairedAManifest, manifestAOriginal) {
		t.Fatalf("A manifest changed during B repair: %q, %v", repairedAManifest, err)
	}
	contentAAfterInfo, err := os.Lstat(pathContentA)
	if err != nil {
		t.Fatalf("stat A content after repair: %v", err)
	}
	contentBAfterInfo, err := os.Lstat(pathContentB)
	if err != nil {
		t.Fatalf("stat B content after repair: %v", err)
	}
	if !os.SameFile(contentAAfterInfo, contentBAfterInfo) {
		t.Fatal("repaired content was not relinked to the verified copy")
	}
	if contentAAfterInfo.Mode().Perm()&0o222 != 0 || contentBAfterInfo.Mode().Perm()&0o222 != 0 {
		t.Fatalf("shared files are writable: A=%o B=%o", contentAAfterInfo.Mode().Perm(), contentBAfterInfo.Mode().Perm())
	}
	for _, path := range []string{pathContentB + ".part", pathManifestB + ".part"} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("repair staging file remains after finalization: %v", err)
		}
	}
}

func TestTorrentEngineBackgroundVerificationMarksDatasetIncomplete(t *testing.T) {
	content := bytes.Repeat([]byte("background"), 1000)
	dataset := buildRecoveryDataset(t, "coll-000001", content, 64<<10)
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
	engine, err := newTorrentEngine(serverConfig, storage, torrentEngineOptions{
		DisableDHT:            true,
		DisableTrackers:       true,
		DisablePortForwarding: true,
		VerifyInterval:        20 * time.Millisecond,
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
	seedClient := newDisabledTestTorrentClient(t, seedDir)
	seedTorrent, _, err := seedClient.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(dataset.metaInfo))
	if err != nil {
		t.Fatalf("add seed torrent: %v", err)
	}
	seedTorrent.DisallowDataDownload()
	waitForTorrentComplete(t, seedTorrent, "seed torrent")
	engineTorrent := engine.torrents[dataset.infoHash]
	waitForInitialHash(t, engineTorrent)
	engineTorrent.AddClientPeer(seedClient)
	waitForDatasetInstalled(t, engineTorrent, dataset, storage.Path(), "engine dataset")
	if errs := seedClient.Close(); len(errs) != 0 {
		t.Fatalf("close seed client: %v", errs)
	}
	manifestPath := filepath.Join(storage.Path(), dataset.infoHash, "manifest")
	corrupt := append([]byte(nil), dataset.manifest...)
	corrupt[0] ^= 0xff
	if err := os.Chmod(manifestPath, 0o644); err != nil {
		t.Fatalf("chmod manifest: %v", err)
	}
	if err := os.WriteFile(manifestPath, corrupt, 0o644); err != nil {
		t.Fatalf("corrupt manifest: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for engineTorrent.BytesCompleted() == dataset.info.TotalLength() {
		if time.Now().After(deadline) {
			t.Fatal("background verification did not mark corrupt dataset incomplete")
		}
		time.Sleep(10 * time.Millisecond)
	}
	reports, err := engine.Report()
	if err != nil {
		t.Fatalf("report: %v", err)
	}
	if len(reports) != 1 || reports[0].DownloadedBytes >= dataset.info.TotalLength() {
		t.Fatalf("report after background check = %+v", reports)
	}
}
