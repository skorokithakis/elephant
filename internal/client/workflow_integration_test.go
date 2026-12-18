package client

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/binary"
	"encoding/hex"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"

	"github.com/skorokithakis/elephant/internal/catalogue"
	"github.com/skorokithakis/elephant/internal/ingest"
	"github.com/skorokithakis/elephant/internal/server"
)

type workflowTrackerPeer struct {
	infoHash string
	address  string
}

type workflowTrackerResponse struct {
	Interval int32  `bencode:"interval"`
	Peers    string `bencode:"peers"`
}

type workflowTracker struct {
	server  *httptest.Server
	mutex   sync.Mutex
	peers   map[string]workflowTrackerPeer
	blocked map[string]struct{}
}

func newWorkflowTracker(t *testing.T) *workflowTracker {
	t.Helper()
	tracker := &workflowTracker{
		peers:   make(map[string]workflowTrackerPeer),
		blocked: make(map[string]struct{}),
	}
	tracker.server = httptest.NewServer(http.HandlerFunc(tracker.handle))
	t.Cleanup(tracker.server.Close)
	return tracker
}

func (t *workflowTracker) announceURL() string {
	return t.server.URL + "/announce"
}

func (t *workflowTracker) handle(writer http.ResponseWriter, request *http.Request) {
	if request.URL.Path != "/announce" {
		http.NotFound(writer, request)
		return
	}
	query := request.URL.Query()
	rawInfoHash := query.Get("info_hash")
	if len(rawInfoHash) != 20 {
		http.Error(writer, "bad info hash", http.StatusBadRequest)
		return
	}
	infoHash := hex.EncodeToString([]byte(rawInfoHash))
	host, _, err := net.SplitHostPort(request.RemoteAddr)
	if err != nil {
		http.Error(writer, "bad remote address", http.StatusBadRequest)
		return
	}
	port, err := strconv.Atoi(query.Get("port"))
	if err != nil || port < 1 || port > 65535 {
		http.Error(writer, "bad port", http.StatusBadRequest)
		return
	}
	self := net.JoinHostPort(host, strconv.Itoa(port))
	t.mutex.Lock()
	defer t.mutex.Unlock()
	if _, blocked := t.blocked[self]; blocked || query.Get("event") == "stopped" {
		delete(t.peers, self+"|"+infoHash)
	} else {
		t.peers[self+"|"+infoHash] = workflowTrackerPeer{infoHash: infoHash, address: self}
	}
	compactPeers := make([]byte, 0)
	for _, peer := range t.peers {
		if peer.infoHash != infoHash || peer.address == self {
			continue
		}
		if _, blocked := t.blocked[peer.address]; blocked {
			continue
		}
		peerHost, peerPortString, err := net.SplitHostPort(peer.address)
		if err != nil {
			continue
		}
		peerPort, err := strconv.Atoi(peerPortString)
		if err != nil || peerPort < 1 || peerPort > 65535 {
			continue
		}
		ip := net.ParseIP(peerHost).To4()
		if ip == nil {
			continue
		}
		compactPeers = append(compactPeers, ip...)
		compactPeers = binary.BigEndian.AppendUint16(compactPeers, uint16(peerPort))
	}
	encoded, err := bencode.Marshal(workflowTrackerResponse{
		Interval: 1,
		Peers:    string(compactPeers),
	})
	if err != nil {
		http.Error(writer, "encode response", http.StatusInternalServerError)
		return
	}
	writer.Header().Set("Content-Type", "text/plain")
	writer.Write(encoded)
}

func (t *workflowTracker) peerAddresses(infoHash string) []string {
	t.mutex.Lock()
	defer t.mutex.Unlock()
	addresses := make([]string, 0)
	for _, peer := range t.peers {
		if peer.infoHash == infoHash {
			addresses = append(addresses, peer.address)
		}
	}
	return addresses
}

func (t *workflowTracker) block(addresses []string) {
	t.mutex.Lock()
	defer t.mutex.Unlock()
	for _, address := range addresses {
		t.blocked[address] = struct{}{}
	}
	for key, peer := range t.peers {
		if _, blocked := t.blocked[peer.address]; blocked {
			delete(t.peers, key)
		}
	}
}

func waitForTrackerPeers(t *testing.T, tracker *workflowTracker, datasets []catalogue.Dataset) []string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		addresses := make([]string, 0)
		seen := make(map[string]struct{})
		ready := true
		for _, dataset := range datasets {
			datasetPeers := tracker.peerAddresses(dataset.InfoHash)
			if len(datasetPeers) == 0 {
				ready = false
				break
			}
			for _, address := range datasetPeers {
				if _, duplicate := seen[address]; duplicate {
					continue
				}
				seen[address] = struct{}{}
				addresses = append(addresses, address)
			}
		}
		if ready {
			return addresses
		}
		if time.Now().After(deadline) {
			t.Fatal("operator seeder did not announce to local tracker")
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func newWorkflowTorrentClient(t *testing.T, dataDir string, seed bool) *torrent.Client {
	t.Helper()
	config := torrent.NewDefaultClientConfig()
	config.ListenHost = func(string) string { return "127.0.0.1" }
	config.ListenPort = 0
	config.DisableIPv6 = true
	config.DisablePEX = true
	config.NoDHT = true
	config.DisableTrackers = false
	config.NoDefaultPortForwarding = true
	config.Seed = seed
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

func waitForWorkflowDatasetsInstalled(t *testing.T, root string, datasets []catalogue.Dataset, description string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		allInstalled := true
		for _, dataset := range datasets {
			_, complete, err := datasetCompleteOnDisk(root, dataset.InfoHash)
			if err != nil || !complete {
				allInstalled = false
				break
			}
		}
		if allInstalled {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s datasets were not fully installed", description)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func verifyWorkflowDatasetFiles(t *testing.T, root string, dataset catalogue.Dataset, content, manifestLine string) {
	t.Helper()
	sum := sha256.Sum256([]byte(content))
	contentHash := hex.EncodeToString(sum[:])
	datasetDir := filepath.Join(root, dataset.InfoHash)
	contentData, err := os.ReadFile(filepath.Join(datasetDir, contentHash[:2], contentHash))
	if err != nil || string(contentData) != content {
		t.Fatalf("dataset %s content differs: %v", dataset.Name, err)
	}
	manifestData, err := os.ReadFile(filepath.Join(datasetDir, "manifest"))
	if err != nil || string(manifestData) != manifestLine {
		t.Fatalf("dataset %s manifest = %q, %v", dataset.Name, manifestData, err)
	}
}

func workflowContentPath(root string, dataset catalogue.Dataset, content string) string {
	sum := sha256.Sum256([]byte(content))
	contentHash := hex.EncodeToString(sum[:])
	return filepath.Join(root, dataset.InfoHash, contentHash[:2], contentHash)
}

func TestCompleteProviderWorkflowLoopback(t *testing.T) {
	root := t.TempDir()
	sourceDir := filepath.Join(root, "source")
	if err := os.Mkdir(sourceDir, 0o755); err != nil {
		t.Fatalf("create source: %v", err)
	}
	content := strings.Repeat("provider workflow content ", 200)
	if err := os.WriteFile(filepath.Join(sourceDir, "a.txt"), []byte(content), 0o644); err != nil {
		t.Fatalf("write first source file: %v", err)
	}
	cataloguePath := filepath.Join(root, "catalogue.db")
	seedDir := filepath.Join(root, "seed")
	torrentDir := filepath.Join(root, "torrents")
	tracker := newWorkflowTracker(t)
	store, err := catalogue.Open(cataloguePath)
	if err != nil {
		t.Fatalf("open catalogue: %v", err)
	}
	ingestOptions := ingest.Options{
		SourceDir:  sourceDir,
		SeedDir:    seedDir,
		TorrentDir: torrentDir,
		Collection: "coll",
		TrackerURL: tracker.announceURL(),
		SizeCap:    1 << 20,
		FileCap:    10,
	}
	firstIngest, err := ingest.Run(context.Background(), store, ingestOptions)
	if err != nil {
		store.Close()
		t.Fatalf("first ingest: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sourceDir, "b.txt"), []byte(content), 0o644); err != nil {
		store.Close()
		t.Fatalf("write duplicate source file: %v", err)
	}
	secondIngest, err := ingest.Run(context.Background(), store, ingestOptions)
	if err != nil {
		store.Close()
		t.Fatalf("second ingest: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close catalogue: %v", err)
	}
	if len(firstIngest.Datasets) != 1 || len(secondIngest.Datasets) != 1 {
		t.Fatalf("ingest results = %d and %d datasets", len(firstIngest.Datasets), len(secondIngest.Datasets))
	}
	datasetA := firstIngest.Datasets[0]
	datasetB := secondIngest.Datasets[0]
	datasets := []catalogue.Dataset{datasetA, datasetB}
	contentSum := sha256.Sum256([]byte(content))
	contentHash := hex.EncodeToString(contentSum[:])
	manifestA := contentHash + "  a.txt\n"
	manifestB := contentHash + "  b.txt\n"

	publicKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate operator key: %v", err)
	}
	serverInstance, err := server.New(server.Options{
		CataloguePath:           cataloguePath,
		SeedDir:                 seedDir,
		TorrentDir:              torrentDir,
		HTTPListenAddress:       "127.0.0.1:0",
		BitTorrentListenAddress: "127.0.0.1:0",
		PublicKey:               publicKey,
		PollInterval:            time.Second,
		DisableDHT:              true,
		DisableTrackers:         false,
	})
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		serverInstance.Close()
		t.Fatalf("listen server: %v", err)
	}
	serverContext, stopServerContext := context.WithCancel(context.Background())
	serveResult := make(chan error, 1)
	go func() {
		serveResult <- serverInstance.Serve(serverContext, listener)
	}()
	var stopServerOnce sync.Once
	stopServer := func() {
		stopServerOnce.Do(func() {
			stopServerContext()
			select {
			case err := <-serveResult:
				if err != nil {
					t.Errorf("server stopped with error: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Error("server did not shut down")
			}
			if err := serverInstance.Close(); err != nil {
				t.Errorf("close server: %v", err)
			}
		})
	}
	t.Cleanup(stopServer)
	proxy := httputil.NewSingleHostReverseProxy(&url.URL{
		Scheme: "http",
		Host:   listener.Addr().String(),
	})
	tlsProxy := httptest.NewTLSServer(proxy)
	t.Cleanup(tlsProxy.Close)
	rootCAs := x509.NewCertPool()
	rootCAs.AddCert(tlsProxy.Certificate())
	operatorSeedPeers := waitForTrackerPeers(t, tracker, datasets)

	providerOptions := NodeOptions{
		Poll:                  PollOptions{RootCAs: rootCAs},
		DisableDHT:            true,
		DisableTrackers:       false,
		DisablePortForwarding: true,
		VerifyInterval:        time.Hour,
	}
	largeAllocation := int64(1 << 20)
	storageDirA := filepath.Join(t.TempDir(), "provider-a")
	configA := ServerConfig{
		URL:                    tlsProxy.URL,
		PublicKey:              publicKey,
		StorageDir:             storageDirA,
		AllocatedBytes:         largeAllocation,
		UploadBytesPerSecond:   100 << 20,
		DownloadBytesPerSecond: 100 << 20,
		ListenAddress:          "127.0.0.1:0",
	}
	storageA, err := OpenStorage(configA)
	if err != nil {
		t.Fatalf("open provider A storage: %v", err)
	}
	nodeA, err := NewNode(configA, storageA, providerOptions)
	if err != nil {
		t.Fatalf("new provider A node: %v", err)
	}
	resultA, err := nodeA.poller.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("provider A poll: %v", err)
	}
	if len(resultA.Wanted) != 2 {
		t.Fatalf("provider A wanted = %v, want both datasets", resultA.Wanted)
	}
	waitForWorkflowDatasetsInstalled(t, storageA.Path(), datasets, "provider A")
	verifyWorkflowDatasetFiles(t, storageA.Path(), datasetA, content, manifestA)
	verifyWorkflowDatasetFiles(t, storageA.Path(), datasetB, content, manifestB)
	contentAInfo, err := os.Lstat(workflowContentPath(storageA.Path(), datasetA, content))
	if err != nil {
		t.Fatalf("stat provider A dataset A content: %v", err)
	}
	contentBInfo, err := os.Lstat(workflowContentPath(storageA.Path(), datasetB, content))
	if err != nil {
		t.Fatalf("stat provider A dataset B content: %v", err)
	}
	if !os.SameFile(contentAInfo, contentBInfo) {
		t.Fatal("provider A did not deduplicate identical content across datasets")
	}
	if contentAInfo.Mode().Perm()&0o222 != 0 {
		t.Fatalf("provider A content file is writable: %o", contentAInfo.Mode().Perm())
	}

	seedEntries, err := os.ReadDir(seedDir)
	if err != nil {
		t.Fatalf("read seed directory: %v", err)
	}
	for _, entry := range seedEntries {
		if err := os.RemoveAll(filepath.Join(seedDir, entry.Name())); err != nil {
			t.Fatalf("remove operator seed data %s: %v", entry.Name(), err)
		}
	}
	tracker.block(operatorSeedPeers)

	storageDirB := filepath.Join(t.TempDir(), "provider-b")
	configB := ServerConfig{
		URL:                    tlsProxy.URL,
		PublicKey:              publicKey,
		StorageDir:             storageDirB,
		AllocatedBytes:         largeAllocation,
		UploadBytesPerSecond:   100 << 20,
		DownloadBytesPerSecond: 100 << 20,
		ListenAddress:          "127.0.0.1:0",
	}
	storageB, err := OpenStorage(configB)
	if err != nil {
		t.Fatalf("open provider B storage: %v", err)
	}
	nodeB, err := NewNode(configB, storageB, providerOptions)
	if err != nil {
		t.Fatalf("new provider B node: %v", err)
	}
	resultB, err := nodeB.poller.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("provider B poll: %v", err)
	}
	if len(resultB.Wanted) != 2 {
		t.Fatalf("provider B wanted = %v, want both datasets", resultB.Wanted)
	}
	waitForWorkflowDatasetsInstalled(t, storageB.Path(), datasets, "provider B")
	verifyWorkflowDatasetFiles(t, storageB.Path(), datasetA, content, manifestA)
	verifyWorkflowDatasetFiles(t, storageB.Path(), datasetB, content, manifestB)
	contentAInfoB, err := os.Lstat(workflowContentPath(storageB.Path(), datasetA, content))
	if err != nil {
		t.Fatalf("stat provider B dataset A content: %v", err)
	}
	contentBInfoB, err := os.Lstat(workflowContentPath(storageB.Path(), datasetB, content))
	if err != nil {
		t.Fatalf("stat provider B dataset B content: %v", err)
	}
	if !os.SameFile(contentAInfoB, contentBInfoB) {
		t.Fatal("provider B did not deduplicate identical content across datasets")
	}
	var uploadedByA int64
	for _, torrentInstance := range nodeA.engine.torrents {
		stats := torrentInstance.Stats()
		uploadedByA += stats.AllConnStats.BytesWrittenData.Int64()
	}
	if uploadedByA == 0 {
		t.Fatal("provider A did not upload data to provider B")
	}
	if err := nodeB.Close(); err != nil {
		t.Fatalf("close provider B node: %v", err)
	}
	if err := storageB.Close(); err != nil {
		t.Fatalf("close provider B storage: %v", err)
	}

	sentinelPath := filepath.Join(storageA.Path(), "keep.txt")
	if err := os.WriteFile(sentinelPath, []byte("keep"), 0o644); err != nil {
		t.Fatalf("write sentinel file: %v", err)
	}
	if err := nodeA.Close(); err != nil {
		t.Fatalf("close provider A node: %v", err)
	}
	emptyConfig := configA
	emptyConfig.AllocatedBytes = 4096
	emptyNode, err := NewNode(emptyConfig, storageA, providerOptions)
	if err != nil {
		t.Fatalf("new empty-quota provider node: %v", err)
	}
	emptyResult, err := emptyNode.poller.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("empty wanted poll: %v", err)
	}
	if len(emptyResult.Wanted) != 0 {
		t.Fatalf("zero budget wanted = %v, want empty", emptyResult.Wanted)
	}
	for _, dataset := range datasets {
		if _, err := os.Stat(filepath.Join(storageA.Path(), dataset.InfoHash)); err != nil {
			t.Fatalf("empty wanted removed dataset %s: %v", dataset.Name, err)
		}
	}
	stateBytes, err := os.ReadFile(filepath.Join(storageA.Path(), StateFileName))
	if err != nil {
		t.Fatalf("read state after empty wanted: %v", err)
	}
	state, err := decodePersistentState(stateBytes)
	if err != nil {
		t.Fatalf("decode state after empty wanted: %v", err)
	}
	for _, dataset := range datasets {
		if state.Datasets[dataset.InfoHash].UnwantedMark == 0 {
			t.Fatalf("dataset %s was not marked unwanted", dataset.Name)
		}
	}
	if err := emptyNode.Close(); err != nil {
		t.Fatalf("close empty-quota provider node: %v", err)
	}

	datasetSize := datasetA.SizeBytes
	if datasetB.SizeBytes > datasetSize {
		datasetSize = datasetB.SizeBytes
	}
	if datasetSize >= 36_864 {
		t.Fatalf("workflow dataset size %d is too large for deterministic small quota setup", datasetSize)
	}
	quotaConfig := configA
	quotaConfig.AllocatedBytes = 4096 + datasetSize
	quotaNode, err := NewNode(quotaConfig, storageA, providerOptions)
	if err != nil {
		t.Fatalf("new reduced-quota provider node: %v", err)
	}
	quotaResult, err := quotaNode.poller.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("reduced quota poll: %v", err)
	}
	if len(quotaResult.Wanted) != 1 {
		t.Fatalf("reduced quota wanted = %v, want one dataset", quotaResult.Wanted)
	}
	keptHash := quotaResult.Wanted[0]
	var keptDataset, evictedDataset catalogue.Dataset
	for _, dataset := range datasets {
		if dataset.InfoHash == keptHash {
			keptDataset = dataset
		} else {
			evictedDataset = dataset
		}
	}
	if keptDataset.InfoHash == "" {
		t.Fatalf("kept hash %s is not a workflow dataset", keptHash)
	}
	waitForWorkflowDatasetsInstalled(t, storageA.Path(), []catalogue.Dataset{keptDataset}, "kept dataset after eviction")
	if _, err := os.Stat(filepath.Join(storageA.Path(), evictedDataset.InfoHash)); !os.IsNotExist(err) {
		t.Fatalf("evicted dataset %s directory remains: %v", evictedDataset.Name, err)
	}
	if _, err := os.Stat(torrentPath(storageA.Path(), evictedDataset.InfoHash)); !os.IsNotExist(err) {
		t.Fatalf("evicted dataset %s torrent metadata remains: %v", evictedDataset.Name, err)
	}
	if sentinel, err := os.ReadFile(sentinelPath); err != nil || string(sentinel) != "keep" {
		t.Fatalf("quota eviction changed unrelated file: %q, %v", sentinel, err)
	}
	stateBytes, err = os.ReadFile(filepath.Join(storageA.Path(), StateFileName))
	if err != nil {
		t.Fatalf("read state after eviction: %v", err)
	}
	state, err = decodePersistentState(stateBytes)
	if err != nil {
		t.Fatalf("decode state after eviction: %v", err)
	}
	if len(state.Datasets) != 1 || state.Datasets[keptHash].SizeBytes > datasetSize ||
		state.Datasets[keptHash].UnwantedMark != 0 {
		t.Fatalf("state after quota eviction = %+v", state)
	}
	if err := quotaNode.Close(); err != nil {
		t.Fatalf("close reduced-quota provider node: %v", err)
	}
	if err := storageA.Close(); err != nil {
		t.Fatalf("close provider A storage: %v", err)
	}

	stopServer()
	tlsProxy.Close()

	offlineConfig := configA
	offlineConfig.AllocatedBytes = largeAllocation
	offlineStorage, err := OpenStorage(offlineConfig)
	if err != nil {
		t.Fatalf("reopen provider A storage offline: %v", err)
	}
	defer offlineStorage.Close()
	offlineNode, err := NewNode(offlineConfig, offlineStorage, providerOptions)
	if err != nil {
		t.Fatalf("new offline provider A node: %v", err)
	}
	defer func() {
		if err := offlineNode.Close(); err != nil {
			t.Errorf("close offline provider A node: %v", err)
		}
	}()
	deadline := time.Now().Add(10 * time.Second)
	var offlineTorrent *torrent.Torrent
	for {
		offlineTorrent = offlineNode.engine.torrents[keptHash]
		if offlineTorrent != nil && offlineTorrent.BytesCompleted() == offlineTorrent.Length() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("offline restarted provider did not load and verify local dataset")
		}
		time.Sleep(10 * time.Millisecond)
	}
	torrentData, err := os.ReadFile(filepath.Join(torrentDir, keptDataset.Name+".torrent"))
	if err != nil {
		t.Fatalf("read kept torrent metadata: %v", err)
	}
	metaInfo, err := metainfo.Load(bytes.NewReader(torrentData))
	if err != nil {
		t.Fatalf("load kept torrent metadata: %v", err)
	}
	leecherDir := t.TempDir()
	leecherClient := newWorkflowTorrentClient(t, leecherDir, false)
	leecherTorrent, _, err := leecherClient.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(metaInfo))
	if err != nil {
		t.Fatalf("add offline leecher torrent: %v", err)
	}
	leecherTorrent.DownloadAll()
	waitForTorrentComplete(t, leecherTorrent, "offline leecher")
	leecherContent, err := os.ReadFile(filepath.Join(
		leecherDir,
		keptDataset.Name,
		contentHash[:2],
		contentHash,
	))
	if err != nil || string(leecherContent) != content {
		t.Fatalf("offline leecher content differs: %v", err)
	}
	if offlineTorrent.BytesCompleted() != offlineTorrent.Length() {
		t.Fatal("offline provider stopped seeding after restart")
	}
	if keptDataset.InfoHash == datasetA.InfoHash {
		verifyWorkflowDatasetFiles(t, offlineStorage.Path(), datasetA, content, manifestA)
	} else {
		verifyWorkflowDatasetFiles(t, offlineStorage.Path(), datasetB, content, manifestB)
	}
}
