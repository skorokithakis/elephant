package client

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"golang.org/x/sys/unix"

	"github.com/skorokithakis/elephant/internal/operator"
)

func createRecoveryFinalFiles(t *testing.T, root string, dataset recoveryDataset, corruptContent bool) (string, string) {
	t.Helper()
	datasetDir := filepath.Join(root, dataset.infoHash)
	contentPath := filepath.Join(datasetDir, dataset.contentHash[:2], dataset.contentHash)
	manifestPath := filepath.Join(datasetDir, "manifest")
	if err := os.MkdirAll(filepath.Dir(contentPath), 0o755); err != nil {
		t.Fatalf("create dataset dirs: %v", err)
	}
	contentData := append([]byte(nil), dataset.content...)
	if corruptContent && len(contentData) > 0 {
		contentData[0] ^= 0xff
	}
	if err := os.WriteFile(contentPath, contentData, 0o644); err != nil {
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
	return contentPath, manifestPath
}

func TestRepairWaitsForStorageLock(t *testing.T) {
	content := bytes.Repeat([]byte("locked"), 10_000)
	datasetA := buildRecoveryDataset(t, "coll-000001", content, 64<<10)
	datasetB := buildRecoveryDataset(t, "coll-000002", content, 64<<10)
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, TorrentsDirName), 0o755); err != nil {
		t.Fatalf("create torrents dir: %v", err)
	}
	for _, dataset := range []recoveryDataset{datasetA, datasetB} {
		if err := os.WriteFile(torrentPath(root, dataset.infoHash), dataset.torrentData, 0o644); err != nil {
			t.Fatalf("write torrent metadata: %v", err)
		}
	}
	contentPathA, _ := createRecoveryFinalFiles(t, root, datasetA, false)
	contentPathB, _ := createRecoveryFinalFiles(t, root, datasetB, false)
	if err := os.Remove(contentPathB); err != nil {
		t.Fatalf("remove B content: %v", err)
	}
	if err := os.Link(contentPathA, contentPathB); err != nil {
		t.Fatalf("link B content to A: %v", err)
	}
	privateStore := newPrivateStorage(root)
	implB, err := privateStore.OpenTorrent(context.Background(), &datasetB.info, datasetB.metaInfo.HashInfoBytes())
	if err != nil {
		t.Fatalf("open B storage: %v", err)
	}
	pieceB := implB.Piece(datasetB.info.Piece(0))
	privateStore.mutex.Lock()
	done := make(chan error, 1)
	go func() {
		done <- pieceB.MarkNotComplete()
	}()
	select {
	case err := <-done:
		privateStore.mutex.Unlock()
		t.Fatalf("repair did not wait for storage lock: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	privateStore.mutex.Unlock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("repair after lock release: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("repair did not finish after storage lock release")
	}
	if _, err := os.Lstat(contentPathB); !os.IsNotExist(err) {
		t.Fatalf("shared final link not released: %v", err)
	}
	partData, err := os.ReadFile(contentPathB + ".part")
	if err != nil || !bytes.Equal(partData, content) {
		t.Fatalf("private repair copy differs: %v", err)
	}
}

func TestRepairAndFinalizationSerializeAndReleaseSharedFinalLink(t *testing.T) {
	content := bytes.Repeat([]byte("serialize"), 20_000)
	datasetA := buildRecoveryDataset(t, "coll-000001", content, 64<<10)
	datasetB := buildRecoveryDataset(t, "coll-000002", content, 64<<10)
	datasetC := buildRecoveryDataset(t, "coll-000003", content, 64<<10)
	root := t.TempDir()
	for _, dataset := range []recoveryDataset{datasetA, datasetB, datasetC} {
		if err := os.MkdirAll(filepath.Join(root, TorrentsDirName), 0o755); err != nil {
			t.Fatalf("create torrents dir: %v", err)
		}
		if err := os.WriteFile(torrentPath(root, dataset.infoHash), dataset.torrentData, 0o644); err != nil {
			t.Fatalf("write torrent metadata: %v", err)
		}
	}
	contentPathA, _ := createRecoveryFinalFiles(t, root, datasetA, false)
	contentPathB, _ := createRecoveryFinalFiles(t, root, datasetB, false)
	if err := os.Remove(contentPathB); err != nil {
		t.Fatalf("replace B content with link: %v", err)
	}
	if err := os.Link(contentPathA, contentPathB); err != nil {
		t.Fatalf("link B content to A: %v", err)
	}
	// C is staged as private `.part` files ready to finalize and hard link to A.
	contentPathC := filepath.Join(root, datasetC.infoHash, datasetC.contentHash[:2], datasetC.contentHash)
	manifestPathC := filepath.Join(root, datasetC.infoHash, "manifest")
	if err := os.MkdirAll(filepath.Dir(contentPathC), 0o755); err != nil {
		t.Fatalf("create C dirs: %v", err)
	}
	if err := os.WriteFile(contentPathC+".part", datasetC.content, 0o644); err != nil {
		t.Fatalf("write C content staging: %v", err)
	}
	if err := os.WriteFile(manifestPathC+".part", datasetC.manifest, 0o644); err != nil {
		t.Fatalf("write C manifest staging: %v", err)
	}

	privateStore := newPrivateStorage(root)
	implB, err := privateStore.OpenTorrent(context.Background(), &datasetB.info, datasetB.metaInfo.HashInfoBytes())
	if err != nil {
		t.Fatalf("open B storage: %v", err)
	}
	implC, err := privateStore.OpenTorrent(context.Background(), &datasetC.info, datasetC.metaInfo.HashInfoBytes())
	if err != nil {
		t.Fatalf("open C storage: %v", err)
	}
	_ = implC
	torrentC := privateStore.torrentFor(datasetC.infoHash)
	if torrentC == nil {
		t.Fatal("C torrent was not registered")
	}
	pieceB := implB.Piece(datasetB.info.Piece(0))
	var waitGroup sync.WaitGroup
	waitGroup.Add(2)
	errs := make(chan error, 2)
	go func() {
		defer waitGroup.Done()
		errs <- pieceB.MarkNotComplete()
	}()
	go func() {
		defer waitGroup.Done()
		errs <- privateStore.finalize(torrentC)
	}()
	done := make(chan struct{})
	go func() {
		waitGroup.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("concurrent repair and finalization deadlocked")
	}
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent repair/finalization: %v", err)
		}
	}
	if _, err := os.Lstat(contentPathB); !os.IsNotExist(err) {
		t.Fatalf("B's shared final link was not released: %v", err)
	}
	partB, err := os.ReadFile(filepath.Join(root, datasetB.infoHash, datasetB.contentHash[:2], datasetB.contentHash+".part"))
	if err != nil || !bytes.Equal(partB, content) {
		t.Fatalf("B private repair copy differs: %v", err)
	}
	contentA, err := os.ReadFile(contentPathA)
	if err != nil || !bytes.Equal(contentA, content) {
		t.Fatalf("A shared content changed: %v", err)
	}
	contentC, err := os.ReadFile(contentPathC)
	if err != nil || !bytes.Equal(contentC, content) {
		t.Fatalf("C finalized content differs: %v", err)
	}
	infoA, _ := os.Lstat(contentPathA)
	infoC, _ := os.Lstat(contentPathC)
	if !os.SameFile(infoA, infoC) {
		t.Fatal("C finalized content was not linked to verified A copy")
	}
}

func TestRepairAndEvictionSerialize(t *testing.T) {
	content := bytes.Repeat([]byte("evict"), 20_000)
	datasetA := buildRecoveryDataset(t, "coll-000001", content, 64<<10)
	datasetB := buildRecoveryDataset(t, "coll-000002", content, 64<<10)
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, TorrentsDirName), 0o755); err != nil {
		t.Fatalf("create torrents dir: %v", err)
	}
	for _, dataset := range []recoveryDataset{datasetA, datasetB} {
		if err := os.WriteFile(torrentPath(root, dataset.infoHash), dataset.torrentData, 0o644); err != nil {
			t.Fatalf("write torrent metadata: %v", err)
		}
	}
	contentPathA, _ := createRecoveryFinalFiles(t, root, datasetA, false)
	contentPathB, _ := createRecoveryFinalFiles(t, root, datasetB, false)
	if err := os.Remove(contentPathB); err != nil {
		t.Fatalf("remove B content: %v", err)
	}
	if err := os.Link(contentPathA, contentPathB); err != nil {
		t.Fatalf("link B to A: %v", err)
	}
	privateStore := newPrivateStorage(root)
	implB, err := privateStore.OpenTorrent(context.Background(), &datasetB.info, datasetB.metaInfo.HashInfoBytes())
	if err != nil {
		t.Fatalf("open B storage: %v", err)
	}
	pieceB := implB.Piece(datasetB.info.Piece(0))
	var waitGroup sync.WaitGroup
	var repairErr, evictErr error
	waitGroup.Add(2)
	go func() {
		defer waitGroup.Done()
		repairErr = pieceB.MarkNotComplete()
	}()
	go func() {
		defer waitGroup.Done()
		evictErr = privateStore.removeDatasetDirectory(datasetA.infoHash)
	}()
	waitGroup.Wait()
	if repairErr != nil || evictErr != nil {
		t.Fatalf("repair error = %v, eviction error = %v", repairErr, evictErr)
	}
	if _, err := os.Stat(filepath.Join(root, datasetA.infoHash)); !os.IsNotExist(err) {
		t.Fatalf("evicted dataset A remains: %v", err)
	}
	if _, err := os.Lstat(contentPathB); !os.IsNotExist(err) {
		t.Fatalf("B final link remains after repair and eviction: %v", err)
	}
	partData, err := os.ReadFile(contentPathB + ".part")
	if err != nil || !bytes.Equal(partData, content) {
		t.Fatalf("B private repair copy differs after concurrent eviction: %v", err)
	}
}

func TestPieceValidHashInvalidTorrentDoesNotSeedOrReportFullProgress(t *testing.T) {
	actualContent := bytes.Repeat([]byte("actual content"), 1000)
	wrongSum := sha256.Sum256([]byte("different content"))
	wrongHash := hex.EncodeToString(wrongSum[:])
	manifest := []byte(wrongHash + "  example.bin\n")
	info := metainfo.Info{
		PieceLength: 64 << 10,
		Name:        "coll-000001",
		Files: []metainfo.FileInfo{
			{Path: []string{wrongHash[:2], wrongHash}, Length: int64(len(actualContent))},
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
		return io.NopCloser(bytes.NewReader(actualContent)), nil
	}); err != nil {
		t.Fatalf("generate pieces: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("encode info: %v", err)
	}
	metaInfo := &metainfo.MetaInfo{Announce: "https://tracker.example/announce", InfoBytes: infoBytes}
	var torrentData bytes.Buffer
	if err := metaInfo.Write(&torrentData); err != nil {
		t.Fatalf("write torrent: %v", err)
	}
	infoHash := metaInfo.HashInfoBytes().HexString()
	seedDir := t.TempDir()
	seedDatasetDir := filepath.Join(seedDir, "coll-000001")
	if err := os.MkdirAll(filepath.Join(seedDatasetDir, wrongHash[:2]), 0o755); err != nil {
		t.Fatalf("create seed dataset dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(seedDatasetDir, wrongHash[:2], wrongHash), actualContent, 0o644); err != nil {
		t.Fatalf("write seed content: %v", err)
	}
	if err := os.WriteFile(filepath.Join(seedDatasetDir, "manifest"), manifest, 0o644); err != nil {
		t.Fatalf("write seed manifest: %v", err)
	}
	serverConfig := ServerConfig{
		URL:                    "https://operator.example",
		StorageDir:             filepath.Join(t.TempDir(), "provider-storage"),
		AllocatedBytes:         16 << 20,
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
		t.Fatalf("create torrent dir: %v", err)
	}
	if err := os.WriteFile(torrentPath(storage.Path(), infoHash), torrentData.Bytes(), 0o644); err != nil {
		t.Fatalf("write client torrent: %v", err)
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
	if err := engine.SyncWanted(context.Background(), []string{infoHash}); err != nil {
		t.Fatalf("sync wanted: %v", err)
	}
	seedClient := newDisabledTestTorrentClient(t, seedDir)
	seedTorrent, _, err := seedClient.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(metaInfo))
	if err != nil {
		t.Fatalf("add seed torrent: %v", err)
	}
	seedTorrent.DisallowDataDownload()
	waitForTorrentComplete(t, seedTorrent, "seed torrent")
	engineTorrent := engine.torrents[infoHash]
	waitForInitialHash(t, engineTorrent)
	engineTorrent.AddClientPeer(seedClient)
	deadline := time.Now().Add(10 * time.Second)
	for engineTorrent.BytesCompleted() != info.TotalLength() {
		if time.Now().After(deadline) {
			t.Fatalf("engine did not finish invalid torrent pieces: %d/%d", engineTorrent.BytesCompleted(), info.TotalLength())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if engineTorrent.Seeding() {
		t.Fatal("piece-valid hash-invalid torrent was allowed to seed")
	}
	reports, err := engine.Report()
	if err != nil {
		t.Fatalf("report: %v", err)
	}
	if len(reports) != 1 || reports[0].DownloadedBytes >= info.TotalLength() {
		t.Fatalf("invalid torrent reported full progress: %+v", reports)
	}
	if _, complete, err := datasetCompleteOnDisk(storage.Path(), infoHash); err != nil || complete {
		t.Fatalf("invalid content hash torrent was marked complete on disk: %v", err)
	}
	leecherDir := t.TempDir()
	leecher := newDisabledTestTorrentClient(t, leecherDir)
	leecherTorrent, _, err := leecher.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(metaInfo))
	if err != nil {
		t.Fatalf("add leecher torrent: %v", err)
	}
	leecherTorrent.AddClientPeer(engine.client)
	leecherTorrent.DownloadAll()
	select {
	case <-leecherTorrent.Complete().On():
		t.Fatal("invalid torrent was served to a peer")
	case <-time.After(300 * time.Millisecond):
	}
	stats := engineTorrent.Stats()
	if stats.AllConnStats.BytesWrittenData.Int64() != 0 {
		t.Fatalf("invalid torrent uploaded %d bytes", stats.AllConnStats.BytesWrittenData.Int64())
	}
}

func TestSymlinkPrefixDoesNotEscapeStoreDuringRecoveryOrEviction(t *testing.T) {
	content := bytes.Repeat([]byte("sentinel"), 1000)
	dataset := buildRecoveryDataset(t, "coll-000001", content, 64<<10)
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, TorrentsDirName), 0o755); err != nil {
		t.Fatalf("create torrents dir: %v", err)
	}
	if err := os.WriteFile(torrentPath(root, dataset.infoHash), dataset.torrentData, 0o644); err != nil {
		t.Fatalf("write torrent metadata: %v", err)
	}
	outsideDir := t.TempDir()
	sentinelPath := filepath.Join(outsideDir, "sentinel")
	if err := os.WriteFile(sentinelPath, []byte("keep"), 0o644); err != nil {
		t.Fatalf("write external sentinel: %v", err)
	}
	outsideLinkTemp := filepath.Join(outsideDir, ".elephant-link-external")
	if err := os.WriteFile(outsideLinkTemp, []byte("keep-temp"), 0o644); err != nil {
		t.Fatalf("write external temp sentinel: %v", err)
	}
	datasetDir := filepath.Join(root, dataset.infoHash)
	if err := os.MkdirAll(datasetDir, 0o755); err != nil {
		t.Fatalf("create dataset dir: %v", err)
	}
	if err := os.Symlink(outsideDir, filepath.Join(datasetDir, dataset.contentHash[:2])); err != nil {
		t.Fatalf("create symlink prefix: %v", err)
	}
	if err := os.WriteFile(filepath.Join(outsideDir, dataset.contentHash), []byte("outside"), 0o644); err != nil {
		t.Fatalf("write external content sentinel: %v", err)
	}
	privateStore := newPrivateStorage(root)
	if _, err := privateStore.OpenTorrent(context.Background(), &dataset.info, dataset.metaInfo.HashInfoBytes()); err == nil {
		t.Fatal("torrent with symlinked prefix directory was accepted")
	}
	if content, err := os.ReadFile(sentinelPath); err != nil || string(content) != "keep" {
		t.Fatalf("external sentinel changed during recovery: %q, %v", content, err)
	}
	if content, err := os.ReadFile(outsideLinkTemp); err != nil || string(content) != "keep-temp" {
		t.Fatalf("external temp sentinel was removed through symlink: %q, %v", content, err)
	}
	if err := removeOwnedDatasetDirectory(root, dataset.infoHash); err != nil {
		t.Fatalf("remove dataset directory with symlink prefix: %v", err)
	}
	if content, err := os.ReadFile(sentinelPath); err != nil || string(content) != "keep" {
		t.Fatalf("external sentinel changed during eviction: %q, %v", content, err)
	}
	if content, err := os.ReadFile(outsideLinkTemp); err != nil || string(content) != "keep-temp" {
		t.Fatalf("external temp sentinel removed during eviction: %q, %v", content, err)
	}
}

func TestReuseCandidateHashesAreVerified(t *testing.T) {
	content := []byte("verified reuse candidate")
	datasetBad := buildRecoveryDataset(t, "coll-000001", content, 64<<10)
	datasetGood := buildRecoveryDataset(t, "coll-000002", content, 64<<10)
	target := buildRecoveryDataset(t, "coll-000003", content, 64<<10)
	if datasetBad.infoHash > datasetGood.infoHash {
		datasetBad, datasetGood = datasetGood, datasetBad
	}
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, TorrentsDirName), 0o755); err != nil {
		t.Fatalf("create torrents dir: %v", err)
	}
	for _, dataset := range []recoveryDataset{datasetBad, datasetGood} {
		if err := os.WriteFile(torrentPath(root, dataset.infoHash), dataset.torrentData, 0o644); err != nil {
			t.Fatalf("write torrent metadata: %v", err)
		}
	}
	createRecoveryFinalFiles(t, root, datasetBad, true)
	createRecoveryFinalFiles(t, root, datasetGood, false)
	privateStore := newPrivateStorage(root)
	if err := privateStore.prepareReusedFiles(target.infoHash, target.info); err != nil {
		t.Fatalf("prepare reused files: %v", err)
	}
	partPath := filepath.Join(root, target.infoHash, target.contentHash[:2], target.contentHash+".part")
	reused, err := os.ReadFile(partPath)
	if err != nil || !bytes.Equal(reused, content) {
		t.Fatalf("reused candidate did not skip corrupt source: %q, %v", reused, err)
	}
}

func TestPersistedWantedFlagsRestoreAtStartup(t *testing.T) {
	content := bytes.Repeat([]byte("wanted"), 500)
	dataset := buildRecoveryDataset(t, "coll-000001", content, 64<<10)
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, TorrentsDirName), 0o755); err != nil {
		t.Fatalf("create torrents dir: %v", err)
	}
	if err := os.WriteFile(torrentPath(root, dataset.infoHash), dataset.torrentData, 0o644); err != nil {
		t.Fatalf("write torrent metadata: %v", err)
	}
	createRecoveryFinalFiles(t, root, dataset, false)
	writeStoreState(t, root, persistentState{
		Version: stateVersion,
		Datasets: map[string]persistentDatasetState{
			dataset.infoHash: {SizeBytes: dataset.info.TotalLength(), Wanted: true},
		},
	})
	serverConfig := ServerConfig{
		URL:                    "https://operator.example",
		StorageDir:             root,
		AllocatedBytes:         1 << 20,
		UploadBytesPerSecond:   1 << 20,
		DownloadBytesPerSecond: 1 << 20,
		ListenAddress:          "127.0.0.1:0",
	}
	storage := &Storage{root: root, serverURL: serverConfig.URL}
	engine, err := newTorrentEngine(serverConfig, storage, torrentEngineOptions{
		DisableDHT:            true,
		DisableTrackers:       true,
		DisablePortForwarding: true,
		VerifyInterval:        time.Hour,
	})
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	reports, err := engine.Report()
	if err != nil || len(reports) != 1 || !reports[0].Wanted {
		engine.Close()
		t.Fatalf("startup report did not restore wanted flag: %+v, %v", reports, err)
	}
	if err := engine.Close(); err != nil {
		t.Fatalf("close engine: %v", err)
	}
	writeStoreState(t, root, persistentState{
		Version: stateVersion,
		Datasets: map[string]persistentDatasetState{
			dataset.infoHash: {SizeBytes: dataset.info.TotalLength(), Wanted: false, UnwantedMark: 1},
		},
	})
	engine, err = newTorrentEngine(serverConfig, storage, torrentEngineOptions{
		DisableDHT:            true,
		DisableTrackers:       true,
		DisablePortForwarding: true,
		VerifyInterval:        time.Hour,
	})
	if err != nil {
		t.Fatalf("new engine after unwanted state: %v", err)
	}
	defer engine.Close()
	reports, err = engine.Report()
	if err != nil || len(reports) != 1 || reports[0].Wanted {
		t.Fatalf("startup report wrong for persisted unwanted flag: %+v, %v", reports, err)
	}
}

func TestPollOnceInvalidIndexDestinationPreservesDataBeforeEviction(t *testing.T) {
	torrentA, hashA := validDatasetTorrent(t, "coll-000001", strings.Repeat("a", 100))
	torrentB, hashB := validDatasetTorrent(t, "coll-000002", strings.Repeat("b", 100))
	infoA, err := parseTorrentInfo(torrentA, hashA, "coll-000001")
	if err != nil {
		t.Fatalf("parse A: %v", err)
	}
	infoB, err := parseTorrentInfo(torrentB, hashB, "coll-000002")
	if err != nil {
		t.Fatalf("parse B: %v", err)
	}
	if infoA.TotalLength() != infoB.TotalLength() {
		t.Fatalf("dataset sizes differ: %d != %d", infoA.TotalLength(), infoB.TotalLength())
	}
	datasetSize := infoA.TotalLength()
	ordered := []string{hashA, hashB}
	if ordered[0] > ordered[1] {
		ordered[0], ordered[1] = ordered[1], ordered[0]
	}
	names := map[string]string{hashA: "coll-000001", hashB: "coll-000002"}
	indexA := []byte(hashA + " coll-000001\n")
	indexB := []byte(ordered[0] + " " + names[ordered[0]] + "\n" + ordered[1] + " " + names[ordered[1]] + "\n")
	publicKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	var wantedMutex sync.Mutex
	wanted := []string{hashA}
	indexData := indexA
	handler := &switchableHandler{current: http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		wantedMutex.Lock()
		currentWanted := append([]string(nil), wanted...)
		currentIndex := append([]byte(nil), indexData...)
		wantedMutex.Unlock()
		switch {
		case request.Method == http.MethodPost && request.URL.Path == "/poll":
			if len(currentWanted) == 0 {
				currentWanted = make([]string, 0)
			}
			writePollResponse(writer, testPollResponse{
				Wanted:              currentWanted,
				PollIntervalSeconds: 300,
				PublicKey:           operator.EncodePublicKey(publicKey),
				IndexHash:           indexSHA256(currentIndex),
				DeletionOrders:      make([]testDeletionOrder, 0),
			})
		case request.Method == http.MethodGet && request.URL.Path == "/index":
			writer.Write(currentIndex)
		case request.Method == http.MethodGet && request.URL.Path == "/torrents/"+hashA:
			writer.Write(torrentA)
		case request.Method == http.MethodGet && request.URL.Path == "/torrents/"+hashB:
			writer.Write(torrentB)
		default:
			http.NotFound(writer, request)
		}
	})}
	serverURL, rootCAs := newTestTLSHandler(t, handler)
	serverConfig := ServerConfig{
		URL:                    serverURL,
		StorageDir:             filepath.Join(t.TempDir(), "storage"),
		AllocatedBytes:         4096 + datasetSize,
		UploadBytesPerSecond:   100 << 20,
		DownloadBytesPerSecond: 100 << 20,
		ListenAddress:          "127.0.0.1:6881",
	}
	storage, err := OpenStorage(serverConfig)
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer storage.Close()
	poller, err := NewPoller(serverConfig, storage, PollOptions{RootCAs: rootCAs})
	if err != nil {
		t.Fatalf("new poller: %v", err)
	}
	defer poller.Close()
	if _, err := poller.PollOnce(context.Background()); err != nil {
		t.Fatalf("initial poll: %v", err)
	}
	datasetDirA := filepath.Join(storage.Path(), hashA)
	if err := os.Mkdir(datasetDirA, 0o755); err != nil {
		t.Fatalf("create owned dataset dir: %v", err)
	}
	ownedFile := filepath.Join(datasetDirA, "manifest")
	if err := os.WriteFile(ownedFile, []byte("owned data"), 0o644); err != nil {
		t.Fatalf("write owned data: %v", err)
	}
	stateBefore, err := os.ReadFile(filepath.Join(storage.Path(), StateFileName))
	if err != nil {
		t.Fatalf("read state before: %v", err)
	}
	indexPath := filepath.Join(storage.Path(), IndexFileName)
	if err := os.Remove(indexPath); err != nil {
		t.Fatalf("remove index file: %v", err)
	}
	if err := os.Mkdir(indexPath, 0o755); err != nil {
		t.Fatalf("replace index with directory: %v", err)
	}
	wantedMutex.Lock()
	wanted = []string{hashB}
	indexData = indexB
	wantedMutex.Unlock()
	if _, err := poller.PollOnce(context.Background()); err == nil {
		t.Fatal("poll accepted invalid index destination")
	}
	if content, err := os.ReadFile(ownedFile); err != nil || string(content) != "owned data" {
		t.Fatalf("owned dataset data was lost after failed metadata staging: %q, %v", content, err)
	}
	if info, err := os.Stat(indexPath); err != nil || !info.IsDir() {
		t.Fatalf("invalid index destination directory changed: %v", err)
	}
	stateAfter, err := os.ReadFile(filepath.Join(storage.Path(), StateFileName))
	if err != nil || !bytes.Equal(stateAfter, stateBefore) {
		t.Fatalf("state changed after failed metadata staging: %v", err)
	}
	if _, err := os.Stat(torrentPath(storage.Path(), hashB)); !os.IsNotExist(err) {
		t.Fatalf("new torrent metadata persisted after failed staging: %v", err)
	}
}

func TestPollOnceReplacesFullStoreWithNewWanted(t *testing.T) {
	torrentA, hashA := validDatasetTorrent(t, "coll-000001", strings.Repeat("a", 100))
	torrentB, hashB := validDatasetTorrent(t, "coll-000002", strings.Repeat("b", 100))
	infoA, err := parseTorrentInfo(torrentA, hashA, "coll-000001")
	if err != nil {
		t.Fatalf("parse A: %v", err)
	}
	infoB, err := parseTorrentInfo(torrentB, hashB, "coll-000002")
	if err != nil {
		t.Fatalf("parse B: %v", err)
	}
	if infoA.TotalLength() != infoB.TotalLength() {
		t.Fatalf("dataset sizes differ: %d != %d", infoA.TotalLength(), infoB.TotalLength())
	}
	indexA := []byte(hashA + " coll-000001\n")
	indexB := []byte(hashB + " coll-000002\n")
	publicKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	handler := &switchableHandler{current: validPollHandler(indexA, torrentA, hashA, publicKey, 300)}
	serverURL, rootCAs := newTestTLSHandler(t, handler)
	serverConfig := ServerConfig{
		URL:                    serverURL,
		StorageDir:             filepath.Join(t.TempDir(), "storage"),
		AllocatedBytes:         4096 + infoA.TotalLength(),
		UploadBytesPerSecond:   100 << 20,
		DownloadBytesPerSecond: 100 << 20,
		ListenAddress:          "127.0.0.1:6881",
	}
	storage, err := OpenStorage(serverConfig)
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer storage.Close()
	poller, err := NewPoller(serverConfig, storage, PollOptions{RootCAs: rootCAs})
	if err != nil {
		t.Fatalf("new poller: %v", err)
	}
	defer poller.Close()
	if _, err := poller.PollOnce(context.Background()); err != nil {
		t.Fatalf("initial poll: %v", err)
	}
	stateData, err := os.ReadFile(filepath.Join(storage.Path(), StateFileName))
	if err != nil {
		t.Fatalf("read state after A: %v", err)
	}
	state, err := decodePersistentState(stateData)
	if err != nil || !state.Datasets[hashA].Wanted {
		t.Fatalf("state after A wanted = %+v, %v", state.Datasets[hashA], err)
	}
	datasetDirA := filepath.Join(storage.Path(), hashA)
	if err := os.Mkdir(datasetDirA, 0o755); err != nil {
		t.Fatalf("create dataset A dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(datasetDirA, "manifest"), []byte("owned"), 0o644); err != nil {
		t.Fatalf("write dataset A data: %v", err)
	}
	sentinelPath := filepath.Join(storage.Path(), "keep.txt")
	if err := os.WriteFile(sentinelPath, []byte("keep"), 0o644); err != nil {
		t.Fatalf("write sentinel: %v", err)
	}
	handler.set(validPollHandler(indexB, torrentB, hashB, publicKey, 300))
	result, err := poller.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("replacement poll: %v", err)
	}
	if len(result.Wanted) != 1 || result.Wanted[0] != hashB {
		t.Fatalf("replacement wanted = %v, want [%s]", result.Wanted, hashB)
	}
	if _, err := os.Stat(datasetDirA); !os.IsNotExist(err) {
		t.Fatalf("replaced dataset A remains: %v", err)
	}
	if _, err := os.Stat(torrentPath(storage.Path(), hashA)); !os.IsNotExist(err) {
		t.Fatalf("replaced dataset A torrent metadata remains: %v", err)
	}
	if _, err := os.Stat(torrentPath(storage.Path(), hashB)); err != nil {
		t.Fatalf("replacement dataset B metadata missing: %v", err)
	}
	if content, err := os.ReadFile(sentinelPath); err != nil || string(content) != "keep" {
		t.Fatalf("replacement changed unrelated file: %q, %v", content, err)
	}
	stateData, err = os.ReadFile(filepath.Join(storage.Path(), StateFileName))
	if err != nil {
		t.Fatalf("read state after B: %v", err)
	}
	state, err = decodePersistentState(stateData)
	if err != nil {
		t.Fatalf("decode state after B: %v", err)
	}
	if len(state.Datasets) != 1 || !state.Datasets[hashB].Wanted || state.Datasets[hashB].UnwantedMark != 0 {
		t.Fatalf("replacement state = %+v", state)
	}
}

func TestSharedPrivateStagingFileIsRejectedAfterRestart(t *testing.T) {
	content := bytes.Repeat([]byte("shared-staging"), 1000)
	dataset := buildRecoveryDataset(t, "coll-000001", content, 64<<10)
	root := t.TempDir()
	partPath := filepath.Join(root, dataset.infoHash, dataset.contentHash[:2], dataset.contentHash+".part")
	if err := os.MkdirAll(filepath.Dir(partPath), 0o755); err != nil {
		t.Fatalf("create staging dir: %v", err)
	}
	externalDir := t.TempDir()
	externalPath := filepath.Join(externalDir, "external-shared")
	externalContent := []byte("keep external data")
	if err := os.WriteFile(externalPath, externalContent, 0o644); err != nil {
		t.Fatalf("write external sentinel: %v", err)
	}
	if err := os.Link(externalPath, partPath); err != nil {
		t.Fatalf("link external file to staging path: %v", err)
	}
	privateStore := newPrivateStorage(root)
	defer privateStore.Close()
	impl, err := privateStore.OpenTorrent(context.Background(), &dataset.info, dataset.metaInfo.HashInfoBytes())
	if err != nil {
		t.Fatalf("open torrent storage: %v", err)
	}
	if _, err := impl.Piece(dataset.info.Piece(0)).WriteAt([]byte{0xff}, 0); err == nil {
		t.Fatal("shared private staging file accepted writes")
	}
	afterExternal, err := os.ReadFile(externalPath)
	if err != nil || !bytes.Equal(afterExternal, externalContent) {
		t.Fatalf("external hard link changed: %q, %v", afterExternal, err)
	}
	afterPart, err := os.ReadFile(partPath)
	if err != nil || !bytes.Equal(afterPart, externalContent) {
		t.Fatalf("shared staging file changed: %q, %v", afterPart, err)
	}
}

func TestFullLengthSharedStagingPreservesGoodFinal(t *testing.T) {
	content := bytes.Repeat([]byte("good-final"), 1000)
	dataset := buildRecoveryDataset(t, "coll-000001", content, 64<<10)
	root := t.TempDir()
	finalContentPath, finalManifestPath := createRecoveryFinalFiles(t, root, dataset, false)
	partPath := finalContentPath + ".part"
	externalDir := t.TempDir()
	externalPath := filepath.Join(externalDir, "external-full-stage")
	externalContent := bytes.Repeat([]byte{0x5a}, len(content))
	if err := os.WriteFile(externalPath, externalContent, 0o644); err != nil {
		t.Fatalf("write external sentinel: %v", err)
	}
	if err := os.Link(externalPath, partPath); err != nil {
		t.Fatalf("link full-length staging file: %v", err)
	}
	privateStore := newPrivateStorage(root)
	defer privateStore.Close()
	impl, err := privateStore.OpenTorrent(context.Background(), &dataset.info, dataset.metaInfo.HashInfoBytes())
	if err != nil {
		t.Fatalf("open torrent storage: %v", err)
	}
	if _, err := os.Lstat(partPath); !os.IsNotExist(err) {
		t.Fatalf("shared full-length staging file was not removed during recovery: %v", err)
	}
	finalData, err := os.ReadFile(finalContentPath)
	if err != nil || !bytes.Equal(finalData, content) {
		t.Fatalf("good final content was dropped or changed: %v", err)
	}
	manifestData, err := os.ReadFile(finalManifestPath)
	if err != nil || !bytes.Equal(manifestData, dataset.manifest) {
		t.Fatalf("good final manifest was dropped or changed: %v", err)
	}
	externalData, err := os.ReadFile(externalPath)
	if err != nil || !bytes.Equal(externalData, externalContent) {
		t.Fatalf("external sentinel changed during recovery: %v", err)
	}

	externalSecondPath := filepath.Join(externalDir, "external-second-stage")
	externalSecondContent := bytes.Repeat([]byte{0xa5}, len(content))
	if err := os.WriteFile(externalSecondPath, externalSecondContent, 0o644); err != nil {
		t.Fatalf("write second external sentinel: %v", err)
	}
	if err := os.Link(externalSecondPath, partPath); err != nil {
		t.Fatalf("link second full-length staging file: %v", err)
	}
	if err := impl.Piece(dataset.info.Piece(0)).MarkNotComplete(); err != nil {
		t.Fatalf("prepare private repair staging: %v", err)
	}
	partData, err := os.ReadFile(partPath)
	if err != nil || !bytes.Equal(partData, content) {
		t.Fatalf("good final bytes were not preserved in private staging: %v", err)
	}
	partInfo, err := os.Lstat(partPath)
	if err != nil {
		t.Fatalf("stat private staging: %v", err)
	}
	externalSecondInfo, err := os.Lstat(externalSecondPath)
	if err != nil {
		t.Fatalf("stat second external sentinel: %v", err)
	}
	if os.SameFile(partInfo, externalSecondInfo) {
		t.Fatal("private repair staging remained linked to the external file")
	}
	externalSecondData, err := os.ReadFile(externalSecondPath)
	if err != nil || !bytes.Equal(externalSecondData, externalSecondContent) {
		t.Fatalf("second external sentinel changed during repair preparation: %v", err)
	}
}

func TestFinalizeRejectsSharedStagingBeforePromotion(t *testing.T) {
	content := bytes.Repeat([]byte("finalize-shared"), 1000)
	dataset := buildRecoveryDataset(t, "coll-000001", content, 64<<10)
	root := t.TempDir()
	manifestPath := filepath.Join(root, dataset.infoHash, "manifest")
	contentPath := filepath.Join(root, dataset.infoHash, dataset.contentHash[:2], dataset.contentHash)
	if err := os.MkdirAll(filepath.Dir(contentPath), 0o755); err != nil {
		t.Fatalf("create dataset dirs: %v", err)
	}
	if err := os.WriteFile(manifestPath, dataset.manifest, 0o444); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	privateStore := newPrivateStorage(root)
	defer privateStore.Close()
	if _, err := privateStore.OpenTorrent(context.Background(), &dataset.info, dataset.metaInfo.HashInfoBytes()); err != nil {
		t.Fatalf("open torrent storage: %v", err)
	}
	externalDir := t.TempDir()
	externalPath := filepath.Join(externalDir, "external-shared-stage")
	if err := os.WriteFile(externalPath, content, 0o600); err != nil {
		t.Fatalf("write external sentinel: %v", err)
	}
	partPath := contentPath + ".part"
	if err := os.Link(externalPath, partPath); err != nil {
		t.Fatalf("link shared staging file: %v", err)
	}
	torrent := privateStore.torrentFor(dataset.infoHash)
	if torrent == nil {
		t.Fatal("dataset was not registered")
	}
	if err := privateStore.finalize(torrent); err == nil {
		t.Fatal("finalize promoted shared private staging file")
	}
	if _, err := os.Lstat(contentPath); !os.IsNotExist(err) {
		t.Fatalf("final file was promoted despite shared staging: %v", err)
	}
	externalData, err := os.ReadFile(externalPath)
	if err != nil || !bytes.Equal(externalData, content) {
		t.Fatalf("external content changed during finalization: %v", err)
	}
	externalInfo, err := os.Lstat(externalPath)
	if err != nil || externalInfo.Mode().Perm() != 0o600 {
		t.Fatalf("external mode changed during finalization: %v, %v", externalInfo, err)
	}
}

func TestPollOncePrunesStaleMetadataBeforeReducedQuotaAdmission(t *testing.T) {
	files := []testTorrentFile{{path: []string{"manifest"}, content: "manifest\n"}}
	for index := 0; index < 150; index++ {
		sum := sha256.Sum256([]byte{byte(index), byte(index >> 8)})
		hash := hex.EncodeToString(sum[:])
		files = append(files, testTorrentFile{path: []string{hash[:2], hash}, content: ""})
	}
	torrentData, infoHash := buildTestTorrent(t, "coll-000001", files, nil, nil)
	if int64(len(torrentData)) <= metadataAllowance(8192) {
		t.Fatalf("test torrent size %d does not exceed reduced metadata allowance", len(torrentData))
	}
	indexData := []byte(infoHash + " coll-000001\n")
	publicKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	handler := &switchableHandler{current: validPollHandler(indexData, torrentData, infoHash, publicKey, 300)}
	serverURL, rootCAs := newTestTLSHandler(t, handler)
	storageDir := filepath.Join(t.TempDir(), "storage")
	highConfig := ServerConfig{
		URL:                    serverURL,
		StorageDir:             storageDir,
		AllocatedBytes:         1 << 20,
		UploadBytesPerSecond:   100 << 20,
		DownloadBytesPerSecond: 100 << 20,
		ListenAddress:          "127.0.0.1:6881",
	}
	storage, err := OpenStorage(highConfig)
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer storage.Close()
	firstPoller, err := NewPoller(highConfig, storage, PollOptions{RootCAs: rootCAs})
	if err != nil {
		t.Fatalf("new first poller: %v", err)
	}
	if _, err := firstPoller.PollOnce(context.Background()); err != nil {
		firstPoller.Close()
		t.Fatalf("initial poll: %v", err)
	}
	firstPoller.Close()
	if _, err := os.Stat(torrentPath(storage.Path(), infoHash)); err != nil {
		t.Fatalf("initial metadata-only torrent missing: %v", err)
	}
	emptyIndex := []byte{}
	handler.set(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/poll":
			writePollResponse(writer, testPollResponse{
				Wanted:              make([]string, 0),
				PollIntervalSeconds: 300,
				PublicKey:           operator.EncodePublicKey(publicKey),
				IndexHash:           indexSHA256(emptyIndex),
				DeletionOrders:      make([]testDeletionOrder, 0),
			})
		case "/index":
			writer.Write(emptyIndex)
		default:
			http.NotFound(writer, request)
		}
	}))
	lowConfig := highConfig
	lowConfig.AllocatedBytes = 8192
	secondPoller, err := NewPoller(lowConfig, storage, PollOptions{RootCAs: rootCAs})
	if err != nil {
		t.Fatalf("new reduced-quota poller: %v", err)
	}
	defer secondPoller.Close()
	if _, err := secondPoller.PollOnce(context.Background()); err != nil {
		t.Fatalf("reduced-quota poll did not recover by pruning stale metadata: %v", err)
	}
	if _, err := os.Stat(torrentPath(storage.Path(), infoHash)); !os.IsNotExist(err) {
		t.Fatalf("stale metadata-only torrent was not pruned: %v", err)
	}
}

func TestOpenStorageReconcilesAbandonedMetadataStagingNearQuota(t *testing.T) {
	publicKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	emptyIndex := []byte{}
	handler := &switchableHandler{current: http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/poll":
			writePollResponse(writer, testPollResponse{
				Wanted:              make([]string, 0),
				PollIntervalSeconds: 300,
				PublicKey:           operator.EncodePublicKey(publicKey),
				IndexHash:           indexSHA256(emptyIndex),
				DeletionOrders:      make([]testDeletionOrder, 0),
			})
		case "/index":
			writer.Write(emptyIndex)
		default:
			http.NotFound(writer, request)
		}
	})}
	serverURL, rootCAs := newTestTLSHandler(t, handler)
	root := filepath.Join(t.TempDir(), "storage")
	serverConfig := ServerConfig{
		URL:                    serverURL,
		StorageDir:             root,
		AllocatedBytes:         8192,
		UploadBytesPerSecond:   100 << 20,
		DownloadBytesPerSecond: 100 << 20,
		ListenAddress:          "127.0.0.1:6881",
	}
	storage, err := OpenStorage(serverConfig)
	if err != nil {
		t.Fatalf("initial open storage: %v", err)
	}
	if err := storage.Close(); err != nil {
		t.Fatalf("close initial storage: %v", err)
	}
	torrentsDir := filepath.Join(root, TorrentsDirName)
	if err := os.Mkdir(torrentsDir, 0o755); err != nil {
		t.Fatalf("create torrents dir: %v", err)
	}
	allowance := metadataAllowance(serverConfig.AllocatedBytes)
	abandonedRoot := filepath.Join(root, metadataStagingPrefix+strings.Repeat("a", 24))
	abandonedTorrent := filepath.Join(torrentsDir, metadataStagingPrefix+strings.Repeat("b", 24))
	for _, path := range []string{abandonedRoot, abandonedTorrent} {
		if err := os.WriteFile(path, make([]byte, int(allowance)), 0o644); err != nil {
			t.Fatalf("write abandoned staging %s: %v", path, err)
		}
	}
	legacyFiles := []string{
		filepath.Join(root, ".elephant-"+strings.Repeat("c", 24)),
		filepath.Join(torrentsDir, ".elephant-123456789"),
	}
	for _, path := range legacyFiles {
		if err := os.WriteFile(path, []byte("legacy"), 0o644); err != nil {
			t.Fatalf("write legacy staging %s: %v", path, err)
		}
	}
	unrelatedFiles := []string{
		filepath.Join(root, ".elephant-notes"),
		filepath.Join(root, metadataStagingPrefix+strings.Repeat("d", 23)),
		filepath.Join(root, metadataStagingPrefix+strings.Repeat("E", 24)),
		filepath.Join(root, metadataStagingPrefix+"similar-name"),
		filepath.Join(root, ".elephant-0000000001"),
		filepath.Join(root, ".elephant-9999999999"),
		filepath.Join(root, ".elephant-12345678901"),
		filepath.Join(torrentsDir, ".elephant-keep"),
		filepath.Join(torrentsDir, metadataStagingPrefix+strings.Repeat("f", 25)),
		filepath.Join(torrentsDir, ".elephant-link-similar"),
	}
	for _, path := range unrelatedFiles {
		if err := os.WriteFile(path, []byte("keep"), 0o644); err != nil {
			t.Fatalf("write unrelated file %s: %v", path, err)
		}
	}
	restarted, err := OpenStorage(serverConfig)
	if err != nil {
		t.Fatalf("restart open storage: %v", err)
	}
	defer restarted.Close()
	for _, path := range append([]string{abandonedRoot, abandonedTorrent}, legacyFiles...) {
		if _, err := os.Lstat(path); !os.IsNotExist(err) {
			t.Fatalf("abandoned metadata staging %s was not reconciled: %v", path, err)
		}
	}
	for _, path := range unrelatedFiles {
		if content, err := os.ReadFile(path); err != nil || string(content) != "keep" {
			t.Fatalf("unrelated file %s changed during reconciliation: %q, %v", path, content, err)
		}
	}
	poller, err := NewPoller(serverConfig, restarted, PollOptions{RootCAs: rootCAs})
	if err != nil {
		t.Fatalf("new near-quota poller: %v", err)
	}
	defer poller.Close()
	if _, err := poller.PollOnce(context.Background()); err != nil {
		t.Fatalf("near-quota poll after reconciliation: %v", err)
	}
}

func TestFIFOPrivateStagingRejectedWithoutBlocking(t *testing.T) {
	content := bytes.Repeat([]byte("fifo-staging"), 1000)
	dataset := buildRecoveryDataset(t, "coll-000001", content, 64<<10)
	root := t.TempDir()
	partPath := filepath.Join(root, dataset.infoHash, dataset.contentHash[:2], dataset.contentHash+".part")
	if err := os.MkdirAll(filepath.Dir(partPath), 0o755); err != nil {
		t.Fatalf("create staging dir: %v", err)
	}
	if err := unix.Mkfifo(partPath, 0o600); err != nil {
		t.Fatalf("create staging FIFO: %v", err)
	}
	privateStore := newPrivateStorage(root)
	defer privateStore.Close()
	relativePaths := []string{dataset.contentHash[:2] + "/" + dataset.contentHash, "manifest"}
	done := make(chan error, 1)
	go func() {
		done <- validateDatasetNestedDestinations(privateStore.fs, dataset.infoHash, relativePaths)
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("FIFO private staging destination was accepted")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("private staging preflight blocked on FIFO")
	}
}

func TestPollPreservesLiveDownloadBeforeFirstDirectory(t *testing.T) {
	content := bytes.Repeat([]byte("live-download"), 1000)
	dataset := buildRecoveryDataset(t, "coll-000001", content, 64<<10)
	seedDir := t.TempDir()
	writeSeedDataset(t, seedDir, dataset)
	publicKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	indexData := []byte(dataset.infoHash + " coll-000001\n")
	var wantedMutex sync.Mutex
	wanted := []string{dataset.infoHash}
	handler := &switchableHandler{current: http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		wantedMutex.Lock()
		currentWanted := append([]string(nil), wanted...)
		wantedMutex.Unlock()
		if len(currentWanted) == 0 {
			currentWanted = make([]string, 0)
		}
		switch {
		case request.Method == http.MethodPost && request.URL.Path == "/poll":
			writePollResponse(writer, testPollResponse{
				Wanted:              currentWanted,
				PollIntervalSeconds: 300,
				PublicKey:           operator.EncodePublicKey(publicKey),
				IndexHash:           indexSHA256(indexData),
				DeletionOrders:      make([]testDeletionOrder, 0),
			})
		case request.Method == http.MethodGet && request.URL.Path == "/index":
			writer.Write(indexData)
		case request.Method == http.MethodGet && request.URL.Path == "/torrents/"+dataset.infoHash:
			writer.Write(dataset.torrentData)
		default:
			http.NotFound(writer, request)
		}
	})}
	serverURL, rootCAs := newTestTLSHandler(t, handler)
	serverConfig := ServerConfig{
		URL:                    serverURL,
		StorageDir:             filepath.Join(t.TempDir(), "storage"),
		AllocatedBytes:         1 << 20,
		UploadBytesPerSecond:   100 << 20,
		DownloadBytesPerSecond: 100 << 20,
		ListenAddress:          "127.0.0.1:6881",
	}
	storage, err := OpenStorage(serverConfig)
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer storage.Close()
	stateStore, err := newDatasetStoreWithDirectory(storage.root, serverConfig.AllocatedBytes, storage.directory)
	if err != nil {
		t.Fatalf("new state store: %v", err)
	}
	engine, err := newTorrentEngine(serverConfig, storage, torrentEngineOptions{
		DisableDHT:            true,
		DisableTrackers:       true,
		DisablePortForwarding: true,
		VerifyInterval:        time.Hour,
		stateStore:            stateStore,
	})
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	defer func() {
		if err := engine.Close(); err != nil {
			t.Errorf("close engine: %v", err)
		}
	}()
	poller, err := NewPoller(serverConfig, storage, PollOptions{
		RootCAs: rootCAs,
		Report:  engine.Report,
		HandleResult: func(ctx context.Context, result PollResult) error {
			return engine.SyncWanted(ctx, result.Wanted)
		},
		evict: engine.EvictDatasets,
		store: stateStore,
	})
	if err != nil {
		t.Fatalf("new poller: %v", err)
	}
	defer poller.Close()
	if _, err := poller.PollOnce(context.Background()); err != nil {
		t.Fatalf("initial poll: %v", err)
	}
	engine.mutex.Lock()
	engineTorrent := engine.torrents[dataset.infoHash]
	engine.mutex.Unlock()
	if engineTorrent == nil {
		t.Fatal("live wanted dataset was not added to engine")
	}
	waitForInitialHash(t, engineTorrent)
	datasetDir := filepath.Join(storage.Path(), dataset.infoHash)
	if info, err := os.Stat(datasetDir); err != nil || !info.IsDir() {
		t.Fatalf("live download dataset directory missing before first chunk: %v", err)
	}
	wantedMutex.Lock()
	wanted = []string{}
	wantedMutex.Unlock()
	if _, err := poller.PollOnce(context.Background()); err != nil {
		t.Fatalf("poll after live download start: %v", err)
	}
	if _, err := os.Stat(torrentPath(storage.Path(), dataset.infoHash)); err != nil {
		t.Fatalf("live download torrent metadata was pruned: %v", err)
	}
	engine.mutex.Lock()
	engineTorrent = engine.torrents[dataset.infoHash]
	engine.mutex.Unlock()
	if engineTorrent == nil {
		t.Fatal("live download was dropped after poll")
	}
	seedClient := newDisabledTestTorrentClient(t, seedDir)
	seedTorrent, _, err := seedClient.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(dataset.metaInfo))
	if err != nil {
		t.Fatalf("add seed torrent: %v", err)
	}
	seedTorrent.DisallowDataDownload()
	waitForTorrentComplete(t, seedTorrent, "seed torrent")
	engineTorrent.AddClientPeer(seedClient)
	waitForTorrentComplete(t, engineTorrent, "live download after poll")
	waitForDatasetInstalled(t, engineTorrent, dataset, storage.Path(), "live download after poll")
	if _, err := os.Stat(torrentPath(storage.Path(), dataset.infoHash)); err != nil {
		t.Fatalf("torrent metadata disappeared while live download completed: %v", err)
	}
}

func TestTruncatedSharedFileKeepsAvailableBytesAndRepairsOverLoopback(t *testing.T) {
	content := bytes.Repeat([]byte("truncated-shared-content-"), 6000)
	dataset := buildRecoveryDataset(t, "coll-000001", content, 64<<10)
	available := dataset.info.PieceLength + 10_000
	if available >= int64(len(content)) {
		t.Fatalf("truncated length %d does not leave missing ranges for %d bytes", available, len(content))
	}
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
	contentPath, _ := createRecoveryFinalFiles(t, storage.Path(), dataset, false)
	externalDir := t.TempDir()
	externalPath := filepath.Join(externalDir, "shared-content")
	if err := os.Link(contentPath, externalPath); err != nil {
		t.Fatalf("link shared content: %v", err)
	}
	if err := os.Chmod(contentPath, 0o644); err != nil {
		t.Fatalf("make shared content truncatable: %v", err)
	}
	if err := os.Truncate(contentPath, available); err != nil {
		t.Fatalf("truncate shared content: %v", err)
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
		t.Fatal("dataset was not added to engine")
	}
	waitForInitialHash(t, engineTorrent)
	partPath := contentPath + ".part"
	deadline := time.Now().Add(5 * time.Second)
	for {
		partInfo, partErr := os.Lstat(partPath)
		_, finalErr := os.Lstat(contentPath)
		partReady := partErr == nil && partInfo.Mode().IsRegular() && partInfo.Size() == available
		finalReleased := os.IsNotExist(finalErr)
		if partReady && finalReleased {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("private repair staging did not finish: part=%v partErr=%v finalErr=%v", partInfo, partErr, finalErr)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Lstat(contentPath); !os.IsNotExist(err) {
		t.Fatalf("shared final link was not released: %v", err)
	}
	availableData, err := os.ReadFile(partPath)
	if err != nil || !bytes.Equal(availableData, content[:available]) {
		t.Fatalf("private staging differs from available shared bytes: %v", err)
	}
	externalInfo, err := os.Lstat(externalPath)
	if err != nil || externalInfo.Size() != available {
		t.Fatalf("external link changed while preparing private staging: %v, %v", externalInfo, err)
	}
	externalData, err := os.ReadFile(externalPath)
	if err != nil || !bytes.Equal(externalData, content[:available]) {
		t.Fatalf("external link content changed: %v", err)
	}
	seedClient := newDisabledTestTorrentClient(t, seedDir)
	seedTorrent, _, err := seedClient.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(dataset.metaInfo))
	if err != nil {
		t.Fatalf("add seed torrent: %v", err)
	}
	seedTorrent.DisallowDataDownload()
	waitForTorrentComplete(t, seedTorrent, "seed torrent")
	engineTorrent.AddClientPeer(seedClient)
	waitForTorrentComplete(t, engineTorrent, "repaired engine dataset")
	waitForDatasetInstalled(t, engineTorrent, dataset, storage.Path(), "repaired truncated dataset")
	repaired, err := os.ReadFile(contentPath)
	if err != nil || !bytes.Equal(repaired, content) {
		t.Fatalf("repaired content differs: %v", err)
	}
	if _, err := os.Stat(partPath); !os.IsNotExist(err) {
		t.Fatalf("repair staging file remains after completion: %v", err)
	}
	externalAfter, err := os.ReadFile(externalPath)
	if err != nil || !bytes.Equal(externalAfter, content[:available]) {
		t.Fatalf("external link changed during repair: %v", err)
	}
}

func TestPollOncePreflightPreservesSeedingOnObstructedReplacement(t *testing.T) {
	contentA := bytes.Repeat([]byte("a"), 100)
	contentB := bytes.Repeat([]byte("b"), 100)
	datasetA := buildRecoveryDataset(t, "coll-000001", contentA, 64<<10)
	datasetB := buildRecoveryDataset(t, "coll-000002", contentB, 64<<10)
	if datasetA.info.TotalLength() != datasetB.info.TotalLength() {
		t.Fatalf("dataset sizes differ: %d != %d", datasetA.info.TotalLength(), datasetB.info.TotalLength())
	}
	ordered := []string{datasetA.infoHash, datasetB.infoHash}
	names := map[string]string{datasetA.infoHash: "coll-000001", datasetB.infoHash: "coll-000002"}
	if ordered[0] > ordered[1] {
		ordered[0], ordered[1] = ordered[1], ordered[0]
	}
	indexData := []byte(ordered[0] + " " + names[ordered[0]] + "\n" + ordered[1] + " " + names[ordered[1]] + "\n")
	publicKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	var wantedMutex sync.Mutex
	wanted := []string{datasetA.infoHash}
	handler := &switchableHandler{current: http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		wantedMutex.Lock()
		currentWanted := append([]string(nil), wanted...)
		wantedMutex.Unlock()
		switch {
		case request.Method == http.MethodPost && request.URL.Path == "/poll":
			writePollResponse(writer, testPollResponse{
				Wanted:              currentWanted,
				PollIntervalSeconds: 300,
				PublicKey:           operator.EncodePublicKey(publicKey),
				IndexHash:           indexSHA256(indexData),
				DeletionOrders:      make([]testDeletionOrder, 0),
			})
		case request.Method == http.MethodGet && request.URL.Path == "/index":
			writer.Write(indexData)
		case request.Method == http.MethodGet && request.URL.Path == "/torrents/"+datasetA.infoHash:
			writer.Write(datasetA.torrentData)
		case request.Method == http.MethodGet && request.URL.Path == "/torrents/"+datasetB.infoHash:
			writer.Write(datasetB.torrentData)
		default:
			http.NotFound(writer, request)
		}
	})}
	serverURL, rootCAs := newTestTLSHandler(t, handler)
	totalBytes := int64(4096) + datasetA.info.TotalLength()
	serverConfig := ServerConfig{
		URL:                    serverURL,
		StorageDir:             filepath.Join(t.TempDir(), "storage"),
		AllocatedBytes:         totalBytes,
		UploadBytesPerSecond:   100 << 20,
		DownloadBytesPerSecond: 100 << 20,
		ListenAddress:          "127.0.0.1:6881",
	}
	storage, err := OpenStorage(serverConfig)
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer storage.Close()
	stateStore, err := newDatasetStoreWithDirectory(storage.root, serverConfig.AllocatedBytes, storage.directory)
	if err != nil {
		t.Fatalf("new state store: %v", err)
	}
	engine, err := newTorrentEngine(serverConfig, storage, torrentEngineOptions{
		DisableDHT:            true,
		DisableTrackers:       true,
		DisablePortForwarding: true,
		VerifyInterval:        time.Hour,
		stateStore:            stateStore,
	})
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	defer func() {
		if err := engine.Close(); err != nil {
			t.Errorf("close engine: %v", err)
		}
	}()
	poller, err := NewPoller(serverConfig, storage, PollOptions{
		RootCAs: rootCAs,
		Report:  engine.Report,
		HandleResult: func(ctx context.Context, result PollResult) error {
			return engine.SyncWanted(ctx, result.Wanted)
		},
		evict: engine.EvictDatasets,
		store: stateStore,
	})
	if err != nil {
		t.Fatalf("new poller: %v", err)
	}
	defer poller.Close()
	contentPathA, _ := createRecoveryFinalFiles(t, storage.Path(), datasetA, false)
	if _, err := poller.PollOnce(context.Background()); err != nil {
		t.Fatalf("initial poll: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		engine.mutex.Lock()
		torrentA := engine.torrents[datasetA.infoHash]
		engine.mutex.Unlock()
		if torrentA != nil && torrentA.Seeding() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("dataset A did not begin seeding before replacement poll")
		}
		time.Sleep(10 * time.Millisecond)
	}
	obstructionPath := filepath.Join(storage.Path(), datasetB.infoHash)
	if err := os.WriteFile(obstructionPath, []byte("obstructed"), 0o644); err != nil {
		t.Fatalf("write obstruction: %v", err)
	}
	wantedMutex.Lock()
	wanted = []string{datasetB.infoHash}
	wantedMutex.Unlock()
	if _, err := poller.PollOnce(context.Background()); err == nil {
		t.Fatal("poll evicted around an obstructed wanted destination")
	}
	if content, err := os.ReadFile(contentPathA); err != nil || !bytes.Equal(content, contentA) {
		t.Fatalf("seeding dataset A content was lost after failed poll: %q, %v", content, err)
	}
	engine.mutex.Lock()
	torrentA := engine.torrents[datasetA.infoHash]
	engine.mutex.Unlock()
	if torrentA == nil || !torrentA.Seeding() {
		t.Fatal("failed poll stopped dataset A from seeding")
	}
	if content, err := os.ReadFile(obstructionPath); err != nil || string(content) != "obstructed" {
		t.Fatalf("obstructed replacement path changed: %q, %v", content, err)
	}
	stateData, err := os.ReadFile(filepath.Join(storage.Path(), StateFileName))
	if err != nil {
		t.Fatalf("read state after failed poll: %v", err)
	}
	state, err := decodePersistentState(stateData)
	if err != nil {
		t.Fatalf("decode state after failed poll: %v", err)
	}
	if !state.Datasets[datasetA.infoHash].Wanted {
		t.Fatalf("state after failed poll = %+v", state.Datasets)
	}

	if err := os.Remove(obstructionPath); err != nil {
		t.Fatalf("remove obstruction file: %v", err)
	}
	partParent := filepath.Join(obstructionPath, datasetB.contentHash[:2])
	if err := os.MkdirAll(partParent, 0o755); err != nil {
		t.Fatalf("create B staging prefix: %v", err)
	}
	externalDir := t.TempDir()
	externalPath := filepath.Join(externalDir, "shared-staging-sentinel")
	externalContent := bytes.Repeat([]byte{0xee}, len(contentB))
	if err := os.WriteFile(externalPath, externalContent, 0o644); err != nil {
		t.Fatalf("write external staging sentinel: %v", err)
	}
	partPath := filepath.Join(partParent, datasetB.contentHash+".part")
	if err := os.Link(externalPath, partPath); err != nil {
		t.Fatalf("link shared staging destination: %v", err)
	}
	if _, err := poller.PollOnce(context.Background()); err == nil {
		t.Fatal("poll evicted around a shared wanted staging destination")
	}
	engine.mutex.Lock()
	torrentA = engine.torrents[datasetA.infoHash]
	engine.mutex.Unlock()
	if torrentA == nil || !torrentA.Seeding() {
		t.Fatal("shared staging preflight stopped dataset A from seeding")
	}
	if content, err := os.ReadFile(externalPath); err != nil || !bytes.Equal(content, externalContent) {
		t.Fatalf("shared staging external sentinel changed: %q, %v", content, err)
	}
}

func TestPrivateStorageAnchorsTraversalToRootDescriptor(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "store")
	if err := os.Mkdir(root, 0o755); err != nil {
		t.Fatalf("create storage root: %v", err)
	}
	content := bytes.Repeat([]byte("anchored"), 1000)
	dataset := buildRecoveryDataset(t, "coll-000001", content, 64<<10)
	originalPrefix := filepath.Join(root, dataset.infoHash, dataset.contentHash[:2])
	if err := os.MkdirAll(originalPrefix, 0o755); err != nil {
		t.Fatalf("create original prefix: %v", err)
	}
	originalLink := filepath.Join(originalPrefix, ".elephant-link-original")
	originalCopy := filepath.Join(originalPrefix, dataset.contentHash+".part.copy")
	for path, value := range map[string]string{
		originalLink: "leftover-link",
		originalCopy: "leftover-copy",
	} {
		if err := os.WriteFile(path, []byte(value), 0o644); err != nil {
			t.Fatalf("write original staging %s: %v", path, err)
		}
	}
	privateStore := newPrivateStorage(root)
	defer privateStore.Close()
	movedRoot := filepath.Join(base, "moved-store")
	if err := os.Rename(root, movedRoot); err != nil {
		t.Fatalf("move storage root behind descriptor: %v", err)
	}
	replacementPrefix := filepath.Join(root, dataset.infoHash, dataset.contentHash[:2])
	if err := os.MkdirAll(replacementPrefix, 0o755); err != nil {
		t.Fatalf("create replacement prefix: %v", err)
	}
	replacementEntries := map[string]string{
		filepath.Join(replacementPrefix, ".elephant-link-replacement"):     "keep-link",
		filepath.Join(replacementPrefix, dataset.contentHash+".part.copy"): "keep-copy",
		filepath.Join(replacementPrefix, dataset.contentHash+".part"):      "keep-part",
	}
	for path, value := range replacementEntries {
		if err := os.WriteFile(path, []byte(value), 0o644); err != nil {
			t.Fatalf("write replacement sentinel %s: %v", path, err)
		}
	}
	impl, err := privateStore.OpenTorrent(context.Background(), &dataset.info, dataset.metaInfo.HashInfoBytes())
	if err != nil {
		t.Fatalf("open torrent storage: %v", err)
	}
	for _, path := range []string{originalLink, originalCopy} {
		if _, err := os.Lstat(filepath.Join(movedRoot, strings.TrimPrefix(path, root+string(filepath.Separator)))); !os.IsNotExist(err) {
			t.Fatalf("original cleanup did not remove %s: %v", path, err)
		}
	}
	for path, value := range replacementEntries {
		actual, err := os.ReadFile(path)
		if err != nil || string(actual) != value {
			t.Fatalf("replacement sentinel %s changed during cleanup: %q, %v", path, actual, err)
		}
	}
	if _, err := impl.Piece(dataset.info.Piece(0)).WriteAt(content, 0); err != nil {
		t.Fatalf("write anchored private staging: %v", err)
	}
	movedPart := filepath.Join(movedRoot, dataset.infoHash, dataset.contentHash[:2], dataset.contentHash+".part")
	written, err := os.ReadFile(movedPart)
	if err != nil || !bytes.Equal(written, content) {
		t.Fatalf("anchored write did not reach moved root: %v", err)
	}
	for path, value := range replacementEntries {
		actual, err := os.ReadFile(path)
		if err != nil || string(actual) != value {
			t.Fatalf("replacement sentinel %s changed during write: %q, %v", path, actual, err)
		}
	}
}

func TestPrivateStorageRequiresPrivateStagingForWrites(t *testing.T) {
	content := bytes.Repeat([]byte("staged"), 1000)
	dataset := buildRecoveryDataset(t, "coll-000001", content, 64<<10)
	root := t.TempDir()
	createRecoveryFinalFiles(t, root, dataset, false)
	privateStore := newPrivateStorage(root)
	impl, err := privateStore.OpenTorrent(context.Background(), &dataset.info, dataset.metaInfo.HashInfoBytes())
	if err != nil {
		t.Fatalf("open torrent storage: %v", err)
	}
	if _, err := impl.Piece(dataset.info.Piece(0)).WriteAt([]byte{0xff}, 0); err == nil {
		t.Fatal("write to final-file path without private staging succeeded")
	}
}
