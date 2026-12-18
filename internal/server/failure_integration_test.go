package server

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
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
)

func TestServerIsolatesSeedingFailuresAndRetries(t *testing.T) {
	root := t.TempDir()
	sourceDir := filepath.Join(root, "source")
	seedDir := filepath.Join(root, "seed")
	torrentDir := filepath.Join(root, "torrents")
	cataloguePath := filepath.Join(root, "catalogue.db")
	if err := os.Mkdir(sourceDir, 0o755); err != nil {
		t.Fatalf("create source directory: %v", err)
	}
	for _, name := range []string{"a.txt", "b.txt"} {
		if err := os.WriteFile(filepath.Join(sourceDir, name), []byte("content of "+name), 0o644); err != nil {
			t.Fatalf("write source file %s: %v", name, err)
		}
	}
	result := runIngestForTest(t, cataloguePath, sourceDir, seedDir, torrentDir, "coll", 1)
	if len(result.Datasets) != 2 {
		t.Fatalf("datasets = %+v, want 2", result.Datasets)
	}
	datasets := append([]catalogue.Dataset(nil), result.Datasets...)
	sort.Slice(datasets, func(left, right int) bool {
		return datasets[left].InfoHash < datasets[right].InfoHash
	})
	failed := datasets[0]
	healthy := datasets[1]
	failedTorrentPath := filepath.Join(torrentDir, failed.Name+".torrent")
	failedTorrent, err := os.ReadFile(failedTorrentPath)
	if err != nil {
		t.Fatalf("read failed torrent: %v", err)
	}
	if err := os.Remove(failedTorrentPath); err != nil {
		t.Fatalf("remove failed torrent: %v", err)
	}

	stickyToken := "sticky-provider"
	tokenSum := sha256.Sum256([]byte(stickyToken))
	store, err := catalogue.Open(cataloguePath)
	if err != nil {
		t.Fatalf("open catalogue: %v", err)
	}
	now := time.Now().UTC().Unix()
	if _, err := store.ProcessPoll(context.Background(), catalogue.ProviderPollParams{
		TokenHash:      hex.EncodeToString(tokenSum[:]),
		Address:        "192.0.2.20",
		Port:           6881,
		AllocatedBytes: failed.SizeBytes,
		Now:            now,
		LiveSince:      now - 3600,
	}, func(catalogue.ProviderPollState) ([]int64, error) {
		return []int64{failed.ID}, nil
	}); err != nil {
		store.Close()
		t.Fatalf("preassign sticky provider: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close catalogue: %v", err)
	}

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
		RandomIntN:              rarestOnlyRandom,
	}
	instance, err := New(options)
	if err != nil {
		t.Fatalf("new server with failed torrent: %v", err)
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

	if !instance.seeder.IsSeeding(healthy.InfoHash) {
		t.Fatal("healthy dataset was not seeded")
	}
	if instance.seeder.IsSeeding(failed.InfoHash) {
		t.Fatal("failed dataset was marked as seeding")
	}
	failedHashes := instance.seeder.FailedInfoHashes()
	if _, found := failedHashes[failed.InfoHash]; !found || len(failedHashes) != 1 {
		t.Fatalf("failed info hashes = %v, want only %s", failedHashes, failed.InfoHash)
	}

	baseURL := "http://" + listener.Addr().String()
	response, err := http.Get(baseURL + "/index")
	if err != nil {
		t.Fatalf("GET /index: %v", err)
	}
	indexBody, err := io.ReadAll(response.Body)
	response.Body.Close()
	if err != nil {
		t.Fatalf("read index: %v", err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("index status = %d", response.StatusCode)
	}
	for _, dataset := range datasets {
		if !strings.Contains(string(indexBody), dataset.InfoHash+" "+dataset.Name+"\n") {
			t.Fatalf("index %q lacks failed or healthy dataset %s", indexBody, dataset.Name)
		}
	}

	stickyWanted := postPollForTest(t, baseURL, stickyToken, failed.SizeBytes+healthy.SizeBytes, "")
	if len(stickyWanted) != 2 || stickyWanted[0] != failed.InfoHash || stickyWanted[1] != healthy.InfoHash {
		t.Fatalf("sticky wanted = %v, want [%s %s]", stickyWanted, failed.InfoHash, healthy.InfoHash)
	}
	newWanted := postPollForTest(t, baseURL, "new-provider", failed.SizeBytes+healthy.SizeBytes, failed.InfoHash)
	if len(newWanted) != 1 || newWanted[0] != healthy.InfoHash {
		t.Fatalf("new provider wanted = %v, want [%s]", newWanted, healthy.InfoHash)
	}

	if err := os.WriteFile(failedTorrentPath, failedTorrent, 0o644); err != nil {
		t.Fatalf("restore failed torrent: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !instance.seeder.IsSeeding(failed.InfoHash) {
		if time.Now().After(deadline) {
			t.Fatal("failed dataset was not retried and seeded")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if failedHashes := instance.seeder.FailedInfoHashes(); len(failedHashes) != 0 {
		t.Fatalf("failed info hashes after retry = %v, want empty", failedHashes)
	}
}

func postPollForTest(t *testing.T, baseURL, token string, allocation int64, reportedInfoHash string) []string {
	t.Helper()
	datasets := "[]"
	if reportedInfoHash != "" {
		datasets = fmt.Sprintf(`[{"info_hash":%q,"downloaded_bytes":0,"wanted":true}]`, reportedInfoHash)
	}
	body := fmt.Sprintf(`{"token":%q,"allocated_bytes":%d,"port":6881,"datasets":%s}`, token, allocation, datasets)
	request, err := http.NewRequest(http.MethodPost, baseURL+"/poll", strings.NewReader(body))
	if err != nil {
		t.Fatalf("create poll request: %v", err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := (&http.Client{Timeout: 5 * time.Second}).Do(request)
	if err != nil {
		t.Fatalf("POST /poll: %v", err)
	}
	defer response.Body.Close()
	responseBody, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read poll response: %v", err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("poll status = %d: %s", response.StatusCode, responseBody)
	}
	var decoded struct {
		Wanted []string `json:"wanted"`
	}
	if err := json.Unmarshal(responseBody, &decoded); err != nil {
		t.Fatalf("decode poll response: %v", err)
	}
	return decoded.Wanted
}
