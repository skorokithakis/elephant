package client

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"net"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/skorokithakis/elephant/internal/catalogue"
	"github.com/skorokithakis/elephant/internal/ingest"
	"github.com/skorokithakis/elephant/internal/operator"
	"github.com/skorokithakis/elephant/internal/server"
)

func TestPollerAgainstRealOperatorServer(t *testing.T) {
	root := t.TempDir()
	sourceDir := filepath.Join(root, "source")
	if err := os.Mkdir(sourceDir, 0o755); err != nil {
		t.Fatalf("create source: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sourceDir, "book.txt"), []byte("book content"), 0o644); err != nil {
		t.Fatalf("write source file: %v", err)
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
		FileCap:    10,
	})
	if err != nil {
		store.Close()
		t.Fatalf("ingest: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close catalogue: %v", err)
	}
	if len(ingested.Datasets) != 1 {
		t.Fatalf("datasets = %d, want 1", len(ingested.Datasets))
	}
	dataset := ingested.Datasets[0]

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

	storageDir := filepath.Join(t.TempDir(), "provider-storage")
	poller, storage := openTestPoller(t, tlsProxy.URL, rootCAs, storageDir, publicKey, PollOptions{})
	result, err := poller.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("poll real server: %v", err)
	}
	if len(result.Wanted) != 1 || result.Wanted[0] != dataset.InfoHash {
		t.Fatalf("wanted = %v, want [%s]", result.Wanted, dataset.InfoHash)
	}
	storedIndex, err := os.ReadFile(filepath.Join(storage.Path(), IndexFileName))
	if err != nil || !bytes.Equal(storedIndex, serverInstance.Published().Snapshot().Index()) {
		t.Fatalf("stored index does not match server index: %q, %v", storedIndex, err)
	}
	storedTorrent, err := os.ReadFile(torrentPath(storage.Path(), dataset.InfoHash))
	if err != nil {
		t.Fatalf("read stored torrent: %v", err)
	}
	expectedTorrent, err := os.ReadFile(filepath.Join(torrentDir, dataset.Name+".torrent"))
	if err != nil || !bytes.Equal(storedTorrent, expectedTorrent) {
		t.Fatalf("stored torrent differs from server torrent: %v", err)
	}
	storedKey, err := os.ReadFile(filepath.Join(storage.Path(), OperatorKeyFileName))
	if err != nil || string(storedKey) != operator.EncodePublicKey(publicKey)+"\n" {
		t.Fatalf("stored operator key = %q, %v", storedKey, err)
	}
}
