package client

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"golang.org/x/sys/unix"
)

type sharedRepairFixture struct {
	dataset      recoveryDataset
	seedDir      string
	serverConfig ServerConfig
	storage      *Storage
	contentPath  string
	externalPath string
}

func newSharedRepairFixture(t *testing.T, content []byte, pieceLength int64) sharedRepairFixture {
	t.Helper()
	dataset := buildRecoveryDataset(t, "coll-000001", content, pieceLength)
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
	externalPath := filepath.Join(t.TempDir(), "shared-content")
	if err := os.Link(contentPath, externalPath); err != nil {
		t.Fatalf("link shared content: %v", err)
	}
	return sharedRepairFixture{
		dataset:      dataset,
		seedDir:      seedDir,
		serverConfig: serverConfig,
		storage:      storage,
		contentPath:  contentPath,
		externalPath: externalPath,
	}
}

func newSharedRepairEngine(t *testing.T, fixture sharedRepairFixture) *torrentEngine {
	t.Helper()
	engine, err := newTorrentEngine(fixture.serverConfig, fixture.storage, torrentEngineOptions{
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
	if err := engine.SyncWanted(context.Background(), []string{fixture.dataset.infoHash}); err != nil {
		t.Fatalf("sync wanted: %v", err)
	}
	return engine
}

func failSharedContentReadAt(storage *privateStorage, contentName string, failedOffset *int64) {
	storage.readAt = func(file *os.File, buffer []byte, offset int64) (int, error) {
		if file.Name() == contentName {
			if failedOffset == nil || (offset <= *failedOffset && *failedOffset < offset+int64(len(buffer))) {
				return 0, unix.EIO
			}
		}
		return file.ReadAt(buffer, offset)
	}
}

func TestPrivateStorageRepairsSharedFileWithInjectedReadFailure(t *testing.T) {
	content := bytes.Repeat([]byte("read-failure-repair-"), 2000)
	fixture := newSharedRepairFixture(t, content, 16<<10)
	engine := newSharedRepairEngine(t, fixture)
	engineTorrent := engine.torrents[fixture.dataset.infoHash]
	if engineTorrent == nil {
		t.Fatal("dataset not added to engine")
	}
	waitForInitialHash(t, engineTorrent)
	if engineTorrent.BytesCompleted() != fixture.dataset.info.TotalLength() {
		t.Fatalf("initial completed bytes = %d, want %d", engineTorrent.BytesCompleted(), fixture.dataset.info.TotalLength())
	}
	failedOffset := int64(16<<10) + 1024
	failSharedContentReadAt(engine.dataStorage, fixture.dataset.contentHash, &failedOffset)
	if err := engine.verifyAll(context.Background()); err != nil {
		t.Fatalf("verify all: %v", err)
	}
	if !engineTorrent.PieceState(0).Complete || engineTorrent.PieceState(1).Complete || !engineTorrent.PieceState(2).Complete {
		t.Fatalf("piece states after injected read failure: p0=%+v p1=%+v p2=%+v",
			engineTorrent.PieceState(0), engineTorrent.PieceState(1), engineTorrent.PieceState(2))
	}
	partPath := fixture.contentPath + ".part"
	if _, err := os.Lstat(fixture.contentPath); !os.IsNotExist(err) {
		t.Fatalf("shared final link was not released during repair staging: %v", err)
	}
	partInfo, err := os.Lstat(partPath)
	if err != nil || !partInfo.Mode().IsRegular() || partInfo.Size() != int64(len(content)) {
		t.Fatalf("private repair staging = %v, %v; want regular size %d", partInfo, err, len(content))
	}
	externalInfo, err := os.Lstat(fixture.externalPath)
	if err != nil {
		t.Fatalf("stat external shared content: %v", err)
	}
	if os.SameFile(partInfo, externalInfo) {
		t.Fatal("private repair staging remained linked to external content")
	}
	partData, err := os.ReadFile(partPath)
	if err != nil {
		t.Fatalf("read private repair staging: %v", err)
	}
	pieceLength := fixture.dataset.info.PieceLength
	if !bytes.Equal(partData[:pieceLength], content[:pieceLength]) ||
		!bytes.Equal(partData[2*pieceLength:], content[2*pieceLength:]) {
		t.Fatal("valid neighboring pieces were not preserved in private repair staging")
	}
	if bytes.Equal(partData[pieceLength:pieceLength+privateRepairCopyMinBlockSize], content[pieceLength:pieceLength+privateRepairCopyMinBlockSize]) {
		t.Fatal("injected read failure did not affect repair staging")
	}
	externalData, err := os.ReadFile(fixture.externalPath)
	if err != nil || !bytes.Equal(externalData, content) {
		t.Fatalf("external shared content changed: %v", err)
	}

	seedClient := newDisabledTestTorrentClient(t, fixture.seedDir)
	seedTorrent, _, err := seedClient.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(fixture.dataset.metaInfo))
	if err != nil {
		t.Fatalf("add seed torrent: %v", err)
	}
	seedTorrent.DisallowDataDownload()
	waitForTorrentComplete(t, seedTorrent, "seed torrent")
	engineTorrent.AddClientPeer(seedClient)
	waitForDatasetInstalled(t, engineTorrent, fixture.dataset, fixture.storage.Path(), "read-failure repaired dataset")
	repaired, err := os.ReadFile(fixture.contentPath)
	if err != nil || !bytes.Equal(repaired, content) {
		t.Fatalf("repaired content differs: %v", err)
	}
	externalAfter, err := os.ReadFile(fixture.externalPath)
	if err != nil || !bytes.Equal(externalAfter, content) {
		t.Fatalf("external shared content changed during repair: %v", err)
	}
}

func buildUnalignedRecoveryDataset(
	t *testing.T, name string, leading, content []byte, pieceLength int64,
) recoveryDataset {
	t.Helper()
	leadingSum := sha256.Sum256(leading)
	leadingHash := hex.EncodeToString(leadingSum[:])
	contentSum := sha256.Sum256(content)
	contentHash := hex.EncodeToString(contentSum[:])
	manifest := []byte(contentHash + "  example.bin\n")
	info := metainfo.Info{
		PieceLength: pieceLength,
		Name:        name,
		Files: []metainfo.FileInfo{
			{Path: []string{leadingHash[:2], leadingHash}, Length: int64(len(leading))},
			{Path: []string{contentHash[:2], contentHash}, Length: int64(len(content))},
			{Path: []string{"manifest"}, Length: int64(len(manifest))},
		},
	}
	if err := info.GeneratePieces(func(fileInfo metainfo.FileInfo) (io.ReadCloser, error) {
		path, err := validatedTorrentRelativePath(fileInfo.BestPath())
		if err != nil {
			return nil, err
		}
		switch path {
		case "manifest":
			return io.NopCloser(bytes.NewReader(manifest)), nil
		case leadingHash[:2] + "/" + leadingHash:
			return io.NopCloser(bytes.NewReader(leading)), nil
		default:
			return io.NopCloser(bytes.NewReader(content)), nil
		}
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

func TestPrivateStorageRepairsUnalignedSharedFileAcrossPieceBoundary(t *testing.T) {
	leading := bytes.Repeat([]byte("l"), 100)
	content := bytes.Repeat([]byte("u"), 40_000)
	pieceLength := int64(16 << 10)
	dataset := buildUnalignedRecoveryDataset(t, "coll-000001", leading, content, pieceLength)
	leadingSum := sha256.Sum256(leading)
	leadingHash := hex.EncodeToString(leadingSum[:])
	seedDir := t.TempDir()
	writeSeedDataset(t, seedDir, dataset)
	leadingSeedPath := filepath.Join(seedDir, dataset.name, leadingHash[:2], leadingHash)
	if err := os.MkdirAll(filepath.Dir(leadingSeedPath), 0o755); err != nil {
		t.Fatalf("create seed leading dir: %v", err)
	}
	if err := os.WriteFile(leadingSeedPath, leading, 0o644); err != nil {
		t.Fatalf("write seed leading file: %v", err)
	}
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
	leadingPath := filepath.Join(storage.Path(), dataset.infoHash, leadingHash[:2], leadingHash)
	if err := os.MkdirAll(filepath.Dir(leadingPath), 0o755); err != nil {
		t.Fatalf("create leading dir: %v", err)
	}
	if err := os.WriteFile(leadingPath, leading, 0o444); err != nil {
		t.Fatalf("write leading final: %v", err)
	}
	externalPath := filepath.Join(t.TempDir(), "shared-content")
	if err := os.Link(contentPath, externalPath); err != nil {
		t.Fatalf("link shared content: %v", err)
	}
	fixture := sharedRepairFixture{
		dataset:      dataset,
		seedDir:      seedDir,
		serverConfig: serverConfig,
		storage:      storage,
		contentPath:  contentPath,
		externalPath: externalPath,
	}
	engine := newSharedRepairEngine(t, fixture)
	engineTorrent := engine.torrents[dataset.infoHash]
	if engineTorrent == nil {
		t.Fatal("dataset not added to engine")
	}
	waitForInitialHash(t, engineTorrent)
	if engineTorrent.BytesCompleted() != dataset.info.TotalLength() {
		t.Fatalf("initial completed bytes = %d, want %d", engineTorrent.BytesCompleted(), dataset.info.TotalLength())
	}
	boundary := pieceLength - int64(len(leading))
	failedOffset := boundary + 1
	failSharedContentReadAt(engine.dataStorage, dataset.contentHash, &failedOffset)
	if err := engine.verifyAll(context.Background()); err != nil {
		t.Fatalf("verify all: %v", err)
	}
	if !engineTorrent.PieceState(0).Complete || engineTorrent.PieceState(1).Complete || !engineTorrent.PieceState(2).Complete {
		t.Fatalf("piece states after unaligned read failure: p0=%+v p1=%+v p2=%+v",
			engineTorrent.PieceState(0), engineTorrent.PieceState(1), engineTorrent.PieceState(2))
	}
	partPath := contentPath + ".part"
	if _, err := os.Lstat(contentPath); !os.IsNotExist(err) {
		t.Fatalf("shared final link was not released during repair staging: %v", err)
	}
	partData, err := os.ReadFile(partPath)
	if err != nil || len(partData) != len(content) {
		t.Fatalf("private repair staging = %d bytes, %v; want %d", len(partData), err, len(content))
	}
	if !bytes.Equal(partData[:boundary], content[:boundary]) {
		t.Fatal("verified earlier piece bytes were zeroed in private repair staging")
	}
	if !bytes.Equal(partData[2*pieceLength-int64(len(leading)):], content[2*pieceLength-int64(len(leading)):]) {
		t.Fatal("verified later piece bytes were zeroed in private repair staging")
	}
	if bytes.Equal(partData[boundary:boundary+privateRepairCopyMinBlockSize], content[boundary:boundary+privateRepairCopyMinBlockSize]) {
		t.Fatal("injected read failure did not leave an unreadable range in repair staging")
	}
	if externalData, err := os.ReadFile(externalPath); err != nil || !bytes.Equal(externalData, content) {
		t.Fatalf("external shared content changed: %v", err)
	}

	seedClient := newDisabledTestTorrentClient(t, seedDir)
	seedTorrent, _, err := seedClient.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(dataset.metaInfo))
	if err != nil {
		t.Fatalf("add seed torrent: %v", err)
	}
	seedTorrent.DisallowDataDownload()
	waitForTorrentComplete(t, seedTorrent, "seed torrent")
	engineTorrent.AddClientPeer(seedClient)
	waitForDatasetInstalled(t, engineTorrent, dataset, storage.Path(), "unaligned read-failure repaired dataset")
	repaired, err := os.ReadFile(contentPath)
	if err != nil || !bytes.Equal(repaired, content) {
		t.Fatalf("repaired content differs: %v", err)
	}
	if repairedLeading, err := os.ReadFile(leadingPath); err != nil || !bytes.Equal(repairedLeading, leading) {
		t.Fatalf("leading content differs: %v", err)
	}
	if externalAfter, err := os.ReadFile(externalPath); err != nil || !bytes.Equal(externalAfter, content) {
		t.Fatalf("external shared content changed during repair: %v", err)
	}
}

func TestPrivateStorageRechecksVerifiedPiecesAfterCopyOnlyReadFailure(t *testing.T) {
	content := bytes.Repeat([]byte("copy-only-hole-"), 2500)
	fixture := newSharedRepairFixture(t, content, 16<<10)
	engine := newSharedRepairEngine(t, fixture)
	engineTorrent := engine.torrents[fixture.dataset.infoHash]
	if engineTorrent == nil {
		t.Fatal("dataset not added to engine")
	}
	waitForInitialHash(t, engineTorrent)
	manifestPath := filepath.Join(fixture.storage.Path(), fixture.dataset.infoHash, "manifest")
	corruptManifest := append([]byte(nil), fixture.dataset.manifest...)
	corruptManifest[len(corruptManifest)-2] ^= 0xff
	if err := os.Chmod(manifestPath, 0o644); err != nil {
		t.Fatalf("chmod manifest for corruption: %v", err)
	}
	if err := os.WriteFile(manifestPath, corruptManifest, 0o644); err != nil {
		t.Fatalf("corrupt manifest: %v", err)
	}
	copyFailedOffset := int64(8 * 1024)
	engine.dataStorage.copyReadAt = func(file *os.File, buffer []byte, offset int64) (int, error) {
		if file.Name() == fixture.dataset.contentHash &&
			offset <= copyFailedOffset && copyFailedOffset < offset+int64(len(buffer)) {
			return 0, unix.EIO
		}
		return file.ReadAt(buffer, offset)
	}
	if err := engine.verifyAll(context.Background()); err != nil {
		t.Fatalf("verify all: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		piece0 := engineTorrent.PieceState(0)
		piece1 := engineTorrent.PieceState(1)
		piece2 := engineTorrent.PieceState(2)
		if !piece0.Complete && piece1.Complete && !piece2.Complete {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("copy-time hole did not recheck intersecting pieces: p0=%+v p1=%+v p2=%+v", piece0, piece1, piece2)
		}
		time.Sleep(10 * time.Millisecond)
	}
	partPath := fixture.contentPath + ".part"
	if _, err := os.Lstat(fixture.contentPath); !os.IsNotExist(err) {
		t.Fatalf("shared final link was not released during repair staging: %v", err)
	}
	partData, err := os.ReadFile(partPath)
	if err != nil || len(partData) != len(content) {
		t.Fatalf("private repair staging = %d bytes, %v; want %d", len(partData), err, len(content))
	}
	if bytes.Equal(partData[copyFailedOffset:copyFailedOffset+privateRepairCopyMinBlockSize],
		content[copyFailedOffset:copyFailedOffset+privateRepairCopyMinBlockSize]) {
		t.Fatal("injected copy read failure did not leave a hole")
	}
	pieceLength := fixture.dataset.info.PieceLength
	if !bytes.Equal(partData[pieceLength:2*pieceLength], content[pieceLength:2*pieceLength]) {
		t.Fatal("verified neighboring piece was not preserved during repair copy")
	}
	if externalData, err := os.ReadFile(fixture.externalPath); err != nil || !bytes.Equal(externalData, content) {
		t.Fatalf("external shared content changed: %v", err)
	}

	seedClient := newDisabledTestTorrentClient(t, fixture.seedDir)
	seedTorrent, _, err := seedClient.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(fixture.dataset.metaInfo))
	if err != nil {
		t.Fatalf("add seed torrent: %v", err)
	}
	seedTorrent.DisallowDataDownload()
	waitForTorrentComplete(t, seedTorrent, "seed torrent")
	engineTorrent.AddClientPeer(seedClient)
	waitForDatasetInstalled(t, engineTorrent, fixture.dataset, fixture.storage.Path(), "copy-only hole repaired dataset")
	repaired, err := os.ReadFile(fixture.contentPath)
	if err != nil || !bytes.Equal(repaired, content) {
		t.Fatalf("repaired content differs: %v", err)
	}
	if externalAfter, err := os.ReadFile(fixture.externalPath); err != nil || !bytes.Equal(externalAfter, content) {
		t.Fatalf("external shared content changed during repair: %v", err)
	}
}

func TestPrivateStorageRepairsSharedFileWhenWholeSourceUnreadable(t *testing.T) {
	content := bytes.Repeat([]byte("whole-file-unreadable-"), 2000)
	fixture := newSharedRepairFixture(t, content, 16<<10)
	engine := newSharedRepairEngine(t, fixture)
	engineTorrent := engine.torrents[fixture.dataset.infoHash]
	if engineTorrent == nil {
		t.Fatal("dataset not added to engine")
	}
	waitForInitialHash(t, engineTorrent)
	failSharedContentReadAt(engine.dataStorage, fixture.dataset.contentHash, nil)
	if err := engine.verifyAll(context.Background()); err != nil {
		t.Fatalf("verify all: %v", err)
	}
	for index := 0; index < int(engineTorrent.NumPieces()); index++ {
		if engineTorrent.PieceState(index).Complete {
			t.Fatalf("piece %d remained complete after whole shared file read failure", index)
		}
	}
	if _, err := os.Lstat(fixture.contentPath); !os.IsNotExist(err) {
		t.Fatalf("shared final link was not released: %v", err)
	}
	partInfo, err := os.Lstat(fixture.contentPath + ".part")
	if err != nil || !partInfo.Mode().IsRegular() {
		t.Fatalf("private repair staging missing: %v, %v", partInfo, err)
	}

	seedClient := newDisabledTestTorrentClient(t, fixture.seedDir)
	seedTorrent, _, err := seedClient.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(fixture.dataset.metaInfo))
	if err != nil {
		t.Fatalf("add seed torrent: %v", err)
	}
	seedTorrent.DisallowDataDownload()
	waitForTorrentComplete(t, seedTorrent, "seed torrent")
	engineTorrent.AddClientPeer(seedClient)
	waitForDatasetInstalled(t, engineTorrent, fixture.dataset, fixture.storage.Path(), "whole unreadable repaired dataset")
	repaired, err := os.ReadFile(fixture.contentPath)
	if err != nil || !bytes.Equal(repaired, content) {
		t.Fatalf("repaired content differs: %v", err)
	}
	externalAfter, err := os.ReadFile(fixture.externalPath)
	if err != nil || !bytes.Equal(externalAfter, content) {
		t.Fatalf("external shared content changed during repair: %v", err)
	}
}

func TestPrivateStorageBreaksSharedLinkWhenRepairSourceCannotBeOpened(t *testing.T) {
	content := bytes.Repeat([]byte("unopenable-shared-"), 1000)
	dataset := buildRecoveryDataset(t, "coll-000001", content, 16<<10)
	root := t.TempDir()
	contentPath, _ := createRecoveryFinalFiles(t, root, dataset, false)
	externalPath := filepath.Join(t.TempDir(), "shared-unreadable")
	if err := os.Link(contentPath, externalPath); err != nil {
		t.Fatalf("link shared content: %v", err)
	}
	if err := os.Chmod(contentPath, 0o000); err != nil {
		t.Fatalf("make shared content unreadable: %v", err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(externalPath, 0o644)
		_ = os.Chmod(contentPath, 0o644)
	})
	privateStore := newPrivateStorage(root)
	defer privateStore.Close()
	impl, err := privateStore.OpenTorrent(context.Background(), &dataset.info, dataset.metaInfo.HashInfoBytes())
	if err != nil {
		t.Fatalf("open torrent storage: %v", err)
	}
	if err := impl.Piece(dataset.info.Piece(0)).MarkNotComplete(); err != nil {
		t.Fatalf("prepare private repair staging from unreadable shared file: %v", err)
	}
	if _, err := os.Lstat(contentPath); !os.IsNotExist(err) {
		t.Fatalf("unreadable shared final link was not released: %v", err)
	}
	partPath := contentPath + ".part"
	partInfo, err := os.Lstat(partPath)
	if err != nil || !partInfo.Mode().IsRegular() || partInfo.Mode().Perm()&0o200 == 0 || partInfo.Size() != int64(len(content)) {
		t.Fatalf("private repair staging = %v, %v; want writable regular size %d", partInfo, err, len(content))
	}
	externalInfo, err := os.Lstat(externalPath)
	if err != nil || externalInfo.Mode().Perm() != 0 {
		t.Fatalf("external shared content = %v, %v; want unreadable", externalInfo, err)
	}
	if os.SameFile(partInfo, externalInfo) {
		t.Fatal("private repair staging remained linked to external content")
	}
	if err := os.Chmod(externalPath, 0o644); err != nil {
		t.Fatalf("restore external mode: %v", err)
	}
	externalData, err := os.ReadFile(externalPath)
	if err != nil || !bytes.Equal(externalData, content) {
		t.Fatalf("external shared content changed: %v", err)
	}
}
