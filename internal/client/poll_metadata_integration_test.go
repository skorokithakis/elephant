package client

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"fmt"
	"net"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/skorokithakis/elephant/internal/catalogue"
	"github.com/skorokithakis/elephant/internal/ingest"
	"github.com/skorokithakis/elephant/internal/server"
)

func startProviderPollServer(t *testing.T, fileNames []string) (string, *x509.CertPool, []catalogue.Dataset, ed25519.PublicKey) {
	t.Helper()
	root := t.TempDir()
	sourceDir := filepath.Join(root, "source")
	if err := os.Mkdir(sourceDir, 0o755); err != nil {
		t.Fatalf("create source: %v", err)
	}
	for index, name := range fileNames {
		if err := os.WriteFile(filepath.Join(sourceDir, name), []byte(fmt.Sprintf("content %d", index)), 0o644); err != nil {
			t.Fatalf("write source %s: %v", name, err)
		}
	}
	cataloguePath := filepath.Join(root, "catalogue.db")
	seedDir := filepath.Join(root, "seed")
	torrentDir := filepath.Join(root, "torrents")
	store, err := catalogue.Open(cataloguePath)
	if err != nil {
		t.Fatalf("open catalogue: %v", err)
	}
	ingested, err := ingest.Run(context.Background(), store, ingest.Options{
		SourceDir:  sourceDir,
		SeedDir:    seedDir,
		TorrentDir: torrentDir,
		Collection: "coll",
		TrackerURL: "https://tracker.example/announce",
		SizeCap:    1 << 20,
		FileCap:    1,
	})
	if err != nil {
		store.Close()
		t.Fatalf("ingest: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close catalogue: %v", err)
	}
	if len(ingested.Datasets) != len(fileNames) {
		t.Fatalf("datasets = %d, want %d", len(ingested.Datasets), len(fileNames))
	}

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
		PollInterval:            time.Minute,
		DisableDHT:              true,
		DisableTrackers:         true,
	})
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		serverInstance.Close()
		t.Fatalf("listen HTTP: %v", err)
	}
	serverContext, stopServer := context.WithCancel(context.Background())
	serveResult := make(chan error, 1)
	go func() {
		serveResult <- serverInstance.Serve(serverContext, listener)
	}()
	t.Cleanup(func() {
		stopServer()
		select {
		case err := <-serveResult:
			if err != nil {
				t.Errorf("serve server: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("server did not shut down")
		}
		if err := serverInstance.Close(); err != nil {
			t.Errorf("close server: %v", err)
		}
	})
	proxy := httputil.NewSingleHostReverseProxy(&url.URL{
		Scheme: "http",
		Host:   listener.Addr().String(),
	})
	tlsProxy := httptest.NewTLSServer(proxy)
	t.Cleanup(tlsProxy.Close)
	rootCAs := x509.NewCertPool()
	rootCAs.AddCert(tlsProxy.Certificate())
	return tlsProxy.URL, rootCAs, ingested.Datasets, publicKey
}

func newProviderTestPoller(
	t *testing.T,
	serverURL string,
	rootCAs *x509.CertPool,
	publicKey ed25519.PublicKey,
	totalAllocation int64,
) (*Poller, *Storage) {
	t.Helper()
	serverConfig := ServerConfig{
		URL:                    serverURL,
		PublicKey:              publicKey,
		StorageDir:             filepath.Join(t.TempDir(), "provider-storage"),
		AllocatedBytes:         totalAllocation,
		UploadBytesPerSecond:   100,
		DownloadBytesPerSecond: 100,
		ListenAddress:          "127.0.0.1:6881",
	}
	storage, err := OpenStorage(serverConfig)
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	t.Cleanup(func() {
		if err := storage.Close(); err != nil {
			t.Errorf("close storage: %v", err)
		}
	})
	poller, err := NewPoller(serverConfig, storage, PollOptions{RootCAs: rootCAs})
	if err != nil {
		t.Fatalf("new poller: %v", err)
	}
	t.Cleanup(poller.Close)
	return poller, storage
}

func TestPollerAcceptsServerSubsetUnderTightMetadataAllowance(t *testing.T) {
	fileNames := make([]string, 8)
	for index := range fileNames {
		fileNames[index] = fmt.Sprintf("file-%d.txt", index)
	}
	serverURL, rootCAs, datasets, publicKey := startProviderPollServer(t, fileNames)
	poller, _ := newProviderTestPoller(t, serverURL, rootCAs, publicKey, 8192)

	first, err := poller.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("first poll: %v", err)
	}
	if len(first.Wanted) == 0 || len(first.Wanted) >= len(datasets) {
		t.Fatalf("first wanted = %v, want a nonempty subset of %d datasets", first.Wanted, len(datasets))
	}
	second, err := poller.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("repeated poll: %v", err)
	}
	if len(second.Wanted) < len(first.Wanted) || len(second.Wanted) >= len(datasets) {
		t.Fatalf("repeated wanted = %v, want at least %v and fewer than %d datasets", second.Wanted, first.Wanted, len(datasets))
	}
	firstSet := make(map[string]struct{}, len(first.Wanted))
	for _, infoHash := range first.Wanted {
		firstSet[infoHash] = struct{}{}
	}
	for _, infoHash := range second.Wanted {
		if _, kept := firstSet[infoHash]; !kept {
			continue
		}
		delete(firstSet, infoHash)
	}
	for infoHash := range firstSet {
		t.Fatalf("repeated wanted = %v dropped sticky dataset %s", second.Wanted, infoHash)
	}
}

func TestPollerStoresIndexThenAssignsDatasetUnderFourKiBAllowance(t *testing.T) {
	fileNames := make([]string, 40)
	for index := range fileNames {
		fileNames[index] = fmt.Sprintf("f%02d.txt", index)
	}
	serverURL, rootCAs, datasets, publicKey := startProviderPollServer(t, fileNames)
	const totalAllocation int64 = 40960
	poller, storage := newProviderTestPoller(t, serverURL, rootCAs, publicKey, totalAllocation)

	first, err := poller.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("first poll: %v", err)
	}
	if len(first.Wanted) != 0 {
		t.Fatalf("first wanted = %v, want empty until the client has the current index", first.Wanted)
	}
	storedIndex, err := os.ReadFile(filepath.Join(storage.Path(), IndexFileName))
	if err != nil {
		t.Fatalf("read stored index: %v", err)
	}
	if len(storedIndex) < 2000 || len(storedIndex) > 2300 {
		t.Fatalf("stored index = %d bytes, want about 2.1 KiB", len(storedIndex))
	}

	second, err := poller.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("second poll: %v", err)
	}
	if len(second.Wanted) == 0 || len(second.Wanted) >= len(datasets) {
		t.Fatalf("second wanted = %v, want a nonempty proper subset", second.Wanted)
	}
	third, err := poller.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("third poll: %v", err)
	}
	if !reflect.DeepEqual(third.Wanted, second.Wanted) {
		t.Fatalf("third wanted = %v, want %v", third.Wanted, second.Wanted)
	}
}
