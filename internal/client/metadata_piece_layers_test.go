package client

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/skorokithakis/elephant/internal/operator"
)

func TestPollOnceRejectsReplacementTorrentPieceLayersPreservingSeeding(t *testing.T) {
	contentA := bytes.Repeat([]byte("a"), 100)
	contentB := bytes.Repeat([]byte("b"), 100)
	datasetA := buildRecoveryDataset(t, "coll-000001", contentA, 64<<10)
	datasetB := buildRecoveryDataset(t, "coll-000002", contentB, 64<<10)
	if datasetA.info.TotalLength() != datasetB.info.TotalLength() {
		t.Fatalf("dataset sizes differ: %d != %d", datasetA.info.TotalLength(), datasetB.info.TotalLength())
	}

	replacementMeta := *datasetB.metaInfo
	replacementMeta.PieceLayers = map[string]string{
		strings.Repeat("a", 64): strings.Repeat("b", 32),
	}
	var replacementEncoded bytes.Buffer
	if err := replacementMeta.Write(&replacementEncoded); err != nil {
		t.Fatalf("encode replacement torrent: %v", err)
	}
	replacementTorrentB := replacementEncoded.Bytes()
	if replacementMeta.HashInfoBytes().HexString() != datasetB.infoHash {
		t.Fatal("replacement torrent info hash changed")
	}
	if err := validateTorrent(replacementTorrentB, datasetB.infoHash, datasetB.name); err == nil {
		t.Fatal("replacement torrent with piece layers accepted")
	}

	indexA := []byte(datasetA.infoHash + " coll-000001\n")
	indexB := []byte(datasetB.infoHash + " coll-000002\n")
	publicKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	var wantedMutex sync.Mutex
	wanted := []string{datasetA.infoHash}
	currentIndex := indexA
	handler := &switchableHandler{current: http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		wantedMutex.Lock()
		currentWanted := append([]string(nil), wanted...)
		indexData := append([]byte(nil), currentIndex...)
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
			writer.Write(replacementTorrentB)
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
	stateBefore, err := os.ReadFile(filepath.Join(storage.Path(), StateFileName))
	if err != nil {
		t.Fatalf("read state before replacement: %v", err)
	}
	indexBefore, err := os.ReadFile(filepath.Join(storage.Path(), IndexFileName))
	if err != nil {
		t.Fatalf("read index before replacement: %v", err)
	}
	torrentABefore, err := os.ReadFile(torrentPath(storage.Path(), datasetA.infoHash))
	if err != nil {
		t.Fatalf("read torrent A before replacement: %v", err)
	}

	wantedMutex.Lock()
	wanted = []string{datasetB.infoHash}
	currentIndex = indexB
	wantedMutex.Unlock()
	if _, err := poller.PollOnce(context.Background()); err == nil {
		t.Fatal("poll accepted replacement torrent with piece layers")
	} else if !strings.Contains(err.Error(), "piece layers") {
		t.Fatalf("replacement poll failed for an unexpected reason: %v", err)
	}

	if content, err := os.ReadFile(contentPathA); err != nil || !bytes.Equal(content, contentA) {
		t.Fatalf("seeding dataset A content changed after rejected replacement: %q, %v", content, err)
	}
	engine.mutex.Lock()
	torrentA := engine.torrents[datasetA.infoHash]
	engine.mutex.Unlock()
	if torrentA == nil || !torrentA.Seeding() {
		t.Fatal("rejected replacement stopped dataset A from seeding")
	}
	if _, err := os.Stat(filepath.Join(storage.Path(), datasetB.infoHash)); !os.IsNotExist(err) {
		t.Fatalf("rejected replacement created dataset B directory: %v", err)
	}
	if _, err := os.Stat(torrentPath(storage.Path(), datasetB.infoHash)); !os.IsNotExist(err) {
		t.Fatalf("rejected replacement persisted torrent B metadata: %v", err)
	}
	torrentAAfter, err := os.ReadFile(torrentPath(storage.Path(), datasetA.infoHash))
	if err != nil || !bytes.Equal(torrentAAfter, torrentABefore) {
		t.Fatalf("rejected replacement changed torrent A metadata: %v", err)
	}
	stateAfter, err := os.ReadFile(filepath.Join(storage.Path(), StateFileName))
	if err != nil || !bytes.Equal(stateAfter, stateBefore) {
		t.Fatalf("rejected replacement changed state: %v", err)
	}
	indexAfter, err := os.ReadFile(filepath.Join(storage.Path(), IndexFileName))
	if err != nil || !bytes.Equal(indexAfter, indexBefore) {
		t.Fatalf("rejected replacement changed index: %v", err)
	}
}
