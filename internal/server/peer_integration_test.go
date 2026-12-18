package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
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

func TestServerSeedsDatasetToIndependentLoopbackPeer(t *testing.T) {
	root := t.TempDir()
	sourceDir := filepath.Join(root, "source")
	seedDir := filepath.Join(root, "seed")
	torrentDir := filepath.Join(root, "torrents")
	cataloguePath := filepath.Join(root, "catalogue.db")
	if err := os.Mkdir(sourceDir, 0o755); err != nil {
		t.Fatalf("create source directory: %v", err)
	}
	writeSourceFile := func(name, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(sourceDir, name), []byte(content), 0o644); err != nil {
			t.Fatalf("write source file %s: %v", name, err)
		}
	}
	writeSourceFile("a.txt", "alpha content")
	writeSourceFile("b.txt", strings.Repeat("bravo ", 1000))
	first := runIngestForTest(t, cataloguePath, sourceDir, seedDir, torrentDir, "coll", 10)
	if len(first.Datasets) != 1 {
		t.Fatalf("first datasets = %+v, want 1", first.Datasets)
	}
	dataset := first.Datasets[0]

	publicKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate public key: %v", err)
	}
	options := Options{
		CataloguePath:           cataloguePath,
		SeedDir:                 seedDir,
		TorrentDir:              torrentDir,
		HTTPListenAddress:       "127.0.0.1:0",
		BitTorrentListenAddress: "127.0.0.1:0",
		PublicKey:               publicKey,
		PollInterval:            time.Minute,
		DisableDHT:              true,
		DisableTrackers:         true,
	}
	instance, err := New(options)
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	listener, err := net.Listen("tcp", options.HTTPListenAddress)
	if err != nil {
		instance.Close()
		t.Fatalf("listen HTTP: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	serveResult := make(chan error, 1)
	go func() {
		serveResult <- instance.Serve(ctx, listener)
	}()
	defer func() {
		cancel()
		select {
		case err := <-serveResult:
			if err != nil {
				t.Errorf("serve returned error: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("server did not shut down")
		}
		if err := instance.Close(); err != nil {
			t.Errorf("close server: %v", err)
		}
	}()

	port := instance.seeder.LocalPort()
	if port == 0 {
		t.Fatal("BitTorrent listener has no port")
	}
	torrentPath := filepath.Join(torrentDir, dataset.Name+".torrent")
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
	leecherTorrent.AddPeers([]torrent.PeerInfo{{
		Addr:    torrent.StringAddr(fmt.Sprintf("127.0.0.1:%d", port)),
		Source:  torrent.PeerSourceDirect,
		Trusted: true,
	}})
	leecherTorrent.DownloadAll()
	select {
	case <-leecherTorrent.Complete().On():
	case <-time.After(15 * time.Second):
		t.Fatal("independent peer did not complete loopback download")
	}
	for _, fileInfo := range info.Files {
		relative := filepath.Join(fileInfo.BestPath()...)
		seedData, err := os.ReadFile(filepath.Join(seedDir, dataset.Name, relative))
		if err != nil {
			t.Fatalf("read seed file %s: %v", relative, err)
		}
		downloaded, err := os.ReadFile(filepath.Join(leecherDir, dataset.Name, relative))
		if err != nil {
			t.Fatalf("read downloaded file %s: %v", relative, err)
		}
		if !bytes.Equal(seedData, downloaded) {
			t.Fatalf("downloaded file %s differs from seed", relative)
		}
		if relative != "manifest" {
			sum := sha256.Sum256(downloaded)
			if hex.EncodeToString(sum[:]) != filepath.Base(relative) {
				t.Fatalf("downloaded file %s does not match its hash", relative)
			}
		}
	}

	writeSourceFile("c.txt", "charlie content")
	second := runIngestForTest(t, cataloguePath, sourceDir, seedDir, torrentDir, "coll", 10)
	if len(second.Datasets) != 1 {
		t.Fatalf("second datasets = %+v, want 1", second.Datasets)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if instance.seeder.IsSeeding(second.Datasets[0].InfoHash) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("new dataset was not seeded after incremental ingest")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func runIngestForTest(t *testing.T, cataloguePath, sourceDir, seedDir, torrentDir, collection string, fileCap int) ingest.Result {
	t.Helper()
	store, err := catalogue.Open(cataloguePath)
	if err != nil {
		t.Fatalf("open catalogue: %v", err)
	}
	defer store.Close()
	result, err := ingest.Run(context.Background(), store, ingest.Options{
		SourceDir:  sourceDir,
		SeedDir:    seedDir,
		TorrentDir: torrentDir,
		Collection: collection,
		TrackerURL: "https://tracker.example/announce",
		SizeCap:    1 << 20,
		FileCap:    fileCap,
	})
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	return result
}
