package server_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/skorokithakis/elephant/internal/catalogue"
	"github.com/skorokithakis/elephant/internal/ingest"
	"github.com/skorokithakis/elephant/internal/server"
)

func validOptions(t *testing.T) server.Options {
	t.Helper()
	root := t.TempDir()
	cataloguePath := filepath.Join(root, "catalogue.db")
	store, err := catalogue.Open(cataloguePath)
	if err != nil {
		t.Fatalf("create catalogue: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close catalogue: %v", err)
	}
	seedDir := filepath.Join(root, "seed")
	torrentDir := filepath.Join(root, "torrents")
	for _, directory := range []string{seedDir, torrentDir} {
		if err := os.Mkdir(directory, 0o755); err != nil {
			t.Fatalf("create directory %s: %v", directory, err)
		}
	}
	publicKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate public key: %v", err)
	}
	return server.Options{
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
}

func TestNewRejectsInvalidOptions(t *testing.T) {
	valid := validOptions(t)
	regularFile := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(regularFile, []byte("content"), 0o644); err != nil {
		t.Fatalf("write file: %v", err)
	}
	cases := []struct {
		name    string
		options func(*server.Options)
	}{
		{name: "empty catalogue", options: func(options *server.Options) { options.CataloguePath = "" }},
		{name: "missing catalogue", options: func(options *server.Options) { options.CataloguePath = filepath.Join(t.TempDir(), "missing.db") }},
		{name: "catalogue directory", options: func(options *server.Options) { options.CataloguePath = t.TempDir() }},
		{name: "empty seed", options: func(options *server.Options) { options.SeedDir = "" }},
		{name: "missing seed", options: func(options *server.Options) { options.SeedDir = filepath.Join(t.TempDir(), "missing") }},
		{name: "seed file", options: func(options *server.Options) { options.SeedDir = regularFile }},
		{name: "empty torrents", options: func(options *server.Options) { options.TorrentDir = "" }},
		{name: "missing torrents", options: func(options *server.Options) { options.TorrentDir = filepath.Join(t.TempDir(), "missing") }},
		{name: "torrents file", options: func(options *server.Options) { options.TorrentDir = regularFile }},
		{name: "empty public key", options: func(options *server.Options) { options.PublicKey = nil }},
		{name: "short public key", options: func(options *server.Options) { options.PublicKey = ed25519.PublicKey([]byte("short")) }},
		{name: "zero poll interval", options: func(options *server.Options) { options.PollInterval = 0 }},
		{name: "negative poll interval", options: func(options *server.Options) { options.PollInterval = -time.Minute }},
		{name: "empty HTTP address", options: func(options *server.Options) { options.HTTPListenAddress = "" }},
		{name: "invalid HTTP address", options: func(options *server.Options) { options.HTTPListenAddress = "127.0.0.1" }},
		{name: "invalid HTTP port", options: func(options *server.Options) { options.HTTPListenAddress = "127.0.0.1:70000" }},
		{name: "empty BitTorrent address", options: func(options *server.Options) { options.BitTorrentListenAddress = "" }},
		{name: "invalid BitTorrent address", options: func(options *server.Options) { options.BitTorrentListenAddress = "6881" }},
		{name: "invalid BitTorrent port", options: func(options *server.Options) { options.BitTorrentListenAddress = ":notaport" }},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			options := valid
			testCase.options(&options)
			instance, err := server.New(options)
			if err == nil {
				instance.Close()
				t.Fatalf("%s accepted", testCase.name)
			}
		})
	}
}

func TestServeListensAndShutsDownOnContextCancellation(t *testing.T) {
	instance, err := server.New(validOptions(t))
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	defer instance.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		result <- instance.Serve(ctx, listener)
	}()

	client := &http.Client{Timeout: 5 * time.Second}
	response, err := client.Get("http://" + listener.Addr().String() + "/")
	if err != nil {
		t.Fatalf("request server: %v", err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", response.StatusCode, http.StatusNotFound)
	}

	cancel()
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("serve returned error after cancellation: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("server did not shut down after context cancellation")
	}
	if _, err := client.Get("http://" + listener.Addr().String() + "/"); err == nil {
		t.Fatal("server still accepting connections after shutdown")
	}
}

func TestServeReportsListenerFailure(t *testing.T) {
	instance, err := server.New(validOptions(t))
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	defer instance.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	if err := listener.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	if err := instance.Serve(context.Background(), listener); err == nil {
		t.Fatal("serving a closed listener succeeded")
	} else if errors.Is(err, http.ErrServerClosed) {
		t.Fatalf("serving a closed listener returned %v", err)
	}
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

func runIngest(t *testing.T, options server.Options, sourceDir, collection string, fileCap int) ingest.Result {
	t.Helper()
	store, err := catalogue.Open(options.CataloguePath)
	if err != nil {
		t.Fatalf("open catalogue for ingest: %v", err)
	}
	defer store.Close()
	result, err := ingest.Run(context.Background(), store, ingest.Options{
		SourceDir:  sourceDir,
		SeedDir:    options.SeedDir,
		TorrentDir: options.TorrentDir,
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

func newIngestedServer(t *testing.T, fileCap int, fileNames ...string) (server.Options, ingest.Result, string) {
	t.Helper()
	root := t.TempDir()
	sourceDir := filepath.Join(root, "source")
	seedDir := filepath.Join(root, "seed")
	torrentDir := filepath.Join(root, "torrents")
	if err := os.Mkdir(sourceDir, 0o755); err != nil {
		t.Fatalf("create source directory: %v", err)
	}
	for _, name := range fileNames {
		writeSourceFile(t, sourceDir, name, "content of "+name)
	}
	publicKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate public key: %v", err)
	}
	options := server.Options{
		CataloguePath:           filepath.Join(root, "catalogue.db"),
		SeedDir:                 seedDir,
		TorrentDir:              torrentDir,
		HTTPListenAddress:       "127.0.0.1:0",
		BitTorrentListenAddress: "127.0.0.1:0",
		PublicKey:               publicKey,
		PollInterval:            time.Minute,
		DisableDHT:              true,
		DisableTrackers:         true,
	}
	result := runIngest(t, options, sourceDir, "coll", fileCap)
	return options, result, sourceDir
}

func startServer(t *testing.T, options server.Options) string {
	t.Helper()
	instance, err := server.New(options)
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	listener, err := net.Listen("tcp", options.HTTPListenAddress)
	if err != nil {
		instance.Close()
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		result <- instance.Serve(ctx, listener)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-result:
			if err != nil {
				t.Errorf("serve returned error after cancellation: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("server did not shut down after context cancellation")
		}
		if err := instance.Close(); err != nil {
			t.Errorf("close server: %v", err)
		}
	})
	return "http://" + listener.Addr().String()
}

func httpGet(t *testing.T, url string) (int, http.Header, []byte) {
	t.Helper()
	client := &http.Client{Timeout: 5 * time.Second}
	response, err := client.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read response from %s: %v", url, err)
	}
	return response.StatusCode, response.Header, body
}

func expectedIndexHash(index []byte) string {
	sum := sha256.Sum256(index)
	return hex.EncodeToString(sum[:])
}

func TestServerServesIndexAndValidatedTorrent(t *testing.T) {
	options, result, _ := newIngestedServer(t, 10, "a.txt")
	baseURL := startServer(t, options)
	if len(result.Datasets) != 1 {
		t.Fatalf("datasets = %+v, want 1", result.Datasets)
	}
	dataset := result.Datasets[0]

	status, headers, index := httpGet(t, baseURL+"/index")
	if status != http.StatusOK {
		t.Fatalf("index status = %d, want %d", status, http.StatusOK)
	}
	expectedIndex := fmt.Sprintf("%s %s\n", dataset.InfoHash, dataset.Name)
	if string(index) != expectedIndex {
		t.Fatalf("index = %q, want %q", index, expectedIndex)
	}
	if headers.Get("X-Elephant-Index-Hash") != expectedIndexHash(index) {
		t.Fatalf("index hash header = %q, want %q", headers.Get("X-Elephant-Index-Hash"), expectedIndexHash(index))
	}
	if !strings.HasPrefix(headers.Get("Content-Type"), "text/plain") {
		t.Fatalf("index content type = %q", headers.Get("Content-Type"))
	}

	status, headers, torrent := httpGet(t, baseURL+"/torrents/"+dataset.InfoHash)
	if status != http.StatusOK {
		t.Fatalf("torrent status = %d, want %d", status, http.StatusOK)
	}
	expectedTorrent, err := os.ReadFile(filepath.Join(options.TorrentDir, dataset.Name+".torrent"))
	if err != nil {
		t.Fatalf("read torrent: %v", err)
	}
	if !bytes.Equal(torrent, expectedTorrent) {
		t.Fatal("served torrent differs from stored torrent")
	}
	if headers.Get("Content-Type") != "application/x-bittorrent" {
		t.Fatalf("torrent content type = %q", headers.Get("Content-Type"))
	}

	for _, path := range []string{
		"/torrents/" + strings.Repeat("0", 40),
		"/torrents/not-a-hash",
		"/torrents/" + strings.ToUpper(dataset.InfoHash),
	} {
		status, _, _ := httpGet(t, baseURL+path)
		if status != http.StatusNotFound {
			t.Fatalf("GET %s status = %d, want %d", path, status, http.StatusNotFound)
		}
	}

	torrentPath := filepath.Join(options.TorrentDir, dataset.Name+".torrent")
	if err := os.WriteFile(torrentPath, []byte("not a torrent"), 0o644); err != nil {
		t.Fatalf("corrupt torrent: %v", err)
	}
	status, _, _ = httpGet(t, baseURL+"/torrents/"+dataset.InfoHash)
	if status != http.StatusInternalServerError {
		t.Fatalf("corrupt torrent status = %d, want %d", status, http.StatusInternalServerError)
	}
}

func TestServerRefusesTorrentWithMismatchedInfoHash(t *testing.T) {
	options, result, _ := newIngestedServer(t, 1, "a.txt", "b.txt")
	if len(result.Datasets) != 2 {
		t.Fatalf("datasets = %+v, want 2", result.Datasets)
	}
	baseURL := startServer(t, options)
	firstTorrent, err := os.ReadFile(filepath.Join(options.TorrentDir, result.Datasets[0].Name+".torrent"))
	if err != nil {
		t.Fatalf("read first torrent: %v", err)
	}
	secondPath := filepath.Join(options.TorrentDir, result.Datasets[1].Name+".torrent")
	if err := os.WriteFile(secondPath, firstTorrent, 0o644); err != nil {
		t.Fatalf("replace second torrent: %v", err)
	}
	status, _, _ := httpGet(t, baseURL+"/torrents/"+result.Datasets[1].InfoHash)
	if status != http.StatusInternalServerError {
		t.Fatalf("mismatched torrent status = %d, want %d", status, http.StatusInternalServerError)
	}
	status, _, _ = httpGet(t, baseURL+"/torrents/"+result.Datasets[0].InfoHash)
	if status != http.StatusOK {
		t.Fatalf("first torrent status = %d, want %d", status, http.StatusOK)
	}
}

func TestServerDiscoversNewDatasetsWithoutRestart(t *testing.T) {
	options, first, sourceDir := newIngestedServer(t, 10, "a.txt")
	if len(first.Datasets) != 1 {
		t.Fatalf("first datasets = %+v, want 1", first.Datasets)
	}
	baseURL := startServer(t, options)
	status, _, initialIndex := httpGet(t, baseURL+"/index")
	if status != http.StatusOK {
		t.Fatalf("initial index status = %d", status)
	}
	if string(initialIndex) != fmt.Sprintf("%s %s\n", first.Datasets[0].InfoHash, first.Datasets[0].Name) {
		t.Fatalf("initial index = %q", initialIndex)
	}

	writeSourceFile(t, sourceDir, "b.txt", "content of b.txt")
	second := runIngest(t, options, sourceDir, "coll", 10)
	if len(second.Datasets) != 1 {
		t.Fatalf("second datasets = %+v, want 1", second.Datasets)
	}
	datasets := []catalogue.Dataset{first.Datasets[0], second.Datasets[0]}
	sort.Slice(datasets, func(left, right int) bool {
		return datasets[left].InfoHash < datasets[right].InfoHash
	})
	var expected strings.Builder
	for _, dataset := range datasets {
		fmt.Fprintf(&expected, "%s %s\n", dataset.InfoHash, dataset.Name)
	}
	deadline := time.Now().Add(5 * time.Second)
	var headers http.Header
	var index []byte
	for {
		status, headers, index = httpGet(t, baseURL+"/index")
		if string(index) == expected.String() {
			if status != http.StatusOK {
				t.Fatalf("updated index status = %d", status)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("updated index = %q, want %q", index, expected.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if headers.Get("X-Elephant-Index-Hash") != expectedIndexHash(index) {
		t.Fatalf("updated index hash header = %q, want %q", headers.Get("X-Elephant-Index-Hash"), expectedIndexHash(index))
	}

	status, _, torrent := httpGet(t, baseURL+"/torrents/"+second.Datasets[0].InfoHash)
	if status != http.StatusOK {
		t.Fatalf("new torrent status = %d, want %d", status, http.StatusOK)
	}
	expectedTorrent, err := os.ReadFile(filepath.Join(options.TorrentDir, second.Datasets[0].Name+".torrent"))
	if err != nil {
		t.Fatalf("read new torrent: %v", err)
	}
	if !bytes.Equal(torrent, expectedTorrent) {
		t.Fatal("served new torrent differs from stored torrent")
	}
}
