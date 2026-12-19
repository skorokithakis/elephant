package server_test

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/skorokithakis/elephant/internal/catalogue"
)

func TestServerIsolatesInvalidTorrentPathsDuringStartupAndRefresh(t *testing.T) {
	options, result, sourceDir := newIngestedServer(t, 1, "a.txt", "b.txt", "c.txt")
	datasets := append([]catalogue.Dataset(nil), result.Datasets...)
	if len(datasets) != 3 {
		t.Fatalf("datasets = %+v, want 3", datasets)
	}
	directoryPath := filepath.Join(options.TorrentDir, datasets[0].Name+".torrent")
	if err := os.Remove(directoryPath); err != nil {
		t.Fatalf("remove torrent for directory replacement: %v", err)
	}
	if err := os.Mkdir(directoryPath, 0o755); err != nil {
		t.Fatalf("create nonregular torrent path: %v", err)
	}
	symlinkPath := filepath.Join(options.TorrentDir, datasets[1].Name+".torrent")
	if err := os.Remove(symlinkPath); err != nil {
		t.Fatalf("remove torrent for symlink replacement: %v", err)
	}
	if err := os.Symlink(directoryPath, symlinkPath); err != nil {
		t.Fatalf("create symlinked torrent path: %v", err)
	}
	healthy := datasets[2]

	baseURL := startServer(t, options)
	status, _, indexBody := httpGet(t, baseURL+"/index")
	if status != http.StatusOK {
		t.Fatalf("index status = %d, want %d", status, http.StatusOK)
	}
	for _, dataset := range datasets {
		if !strings.Contains(string(indexBody), dataset.InfoHash+" "+dataset.Name+"\n") {
			t.Fatalf("index %q lacks dataset %s", indexBody, dataset.Name)
		}
	}
	status, _, _ = httpGet(t, baseURL+"/torrents/"+healthy.InfoHash)
	if status != http.StatusOK {
		t.Fatalf("healthy torrent status = %d, want %d", status, http.StatusOK)
	}
	for _, failed := range datasets[:2] {
		status, _, _ = httpGet(t, baseURL+"/torrents/"+failed.InfoHash)
		if status != http.StatusInternalServerError {
			t.Fatalf("invalid torrent status for %s = %d, want %d", failed.Name, status, http.StatusInternalServerError)
		}
	}

	var allocation int64
	for _, dataset := range datasets {
		allocation += dataset.SizeBytes
	}
	_, polled := postPoll(t, baseURL, pollTestRequest{
		Token:          "torrent-isolation-token",
		AllocatedBytes: allocation,
		Port:           6881,
	})
	if len(polled.Wanted) != 1 || polled.Wanted[0] != healthy.InfoHash {
		t.Fatalf("polled wanted = %v, want [%s]", polled.Wanted, healthy.InfoHash)
	}

	writeSourceFile(t, sourceDir, "d.txt", "content of d.txt")
	added := runIngest(t, options, sourceDir, "coll", 1)
	if len(added.Datasets) != 1 {
		t.Fatalf("added datasets = %+v, want 1", added.Datasets)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		status, _, updated := httpGet(t, baseURL+"/index")
		if status != http.StatusOK {
			t.Fatalf("updated index status = %d, want %d", status, http.StatusOK)
		}
		if strings.Contains(string(updated), added.Datasets[0].InfoHash+" "+added.Datasets[0].Name+"\n") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("updated index %q lacks new healthy dataset %s", updated, added.Datasets[0].Name)
		}
		time.Sleep(20 * time.Millisecond)
	}
	status, _, finalIndex := httpGet(t, baseURL+"/index")
	if status != http.StatusOK {
		t.Fatalf("final index status = %d, want %d", status, http.StatusOK)
	}
	if !strings.Contains(string(finalIndex), healthy.InfoHash+" "+healthy.Name+"\n") {
		t.Fatalf("final index %q lost healthy dataset %s", finalIndex, healthy.Name)
	}

	seededTorrentPath := filepath.Join(options.TorrentDir, healthy.Name+".torrent")
	if err := os.Remove(seededTorrentPath); err != nil {
		t.Fatalf("remove seeded torrent: %v", err)
	}
	if err := os.Mkdir(seededTorrentPath, 0o755); err != nil {
		t.Fatalf("replace seeded torrent with directory: %v", err)
	}
	allocation += added.Datasets[0].SizeBytes
	deadline = time.Now().Add(5 * time.Second)
	for attempt := 0; ; attempt++ {
		_, recent := postPoll(t, baseURL, pollTestRequest{
			Token:          fmt.Sprintf("seeded-invalid-token-%d", attempt),
			AllocatedBytes: allocation,
			Port:           6881,
		})
		if len(recent.Wanted) == 1 && recent.Wanted[0] == added.Datasets[0].InfoHash {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("poll after seeded torrent invalidation wanted = %v, want only new healthy dataset %s", recent.Wanted, added.Datasets[0].Name)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestServerRejectsFIFOTorrentPathDuringStartupAndServing(t *testing.T) {
	options, result, _ := newIngestedServer(t, 1, "a.txt", "b.txt")
	datasets := append([]catalogue.Dataset(nil), result.Datasets...)
	if len(datasets) != 2 {
		t.Fatalf("datasets = %+v, want 2", datasets)
	}
	fifoDataset := datasets[0]
	healthy := datasets[1]
	fifoPath := filepath.Join(options.TorrentDir, fifoDataset.Name+".torrent")
	if err := os.Remove(fifoPath); err != nil {
		t.Fatalf("remove torrent for FIFO replacement: %v", err)
	}
	if err := unix.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("create FIFO torrent path: %v", err)
	}

	baseURL := startServer(t, options)
	status, _, _ := httpGet(t, baseURL+"/torrents/"+fifoDataset.InfoHash)
	if status != http.StatusInternalServerError {
		t.Fatalf("FIFO torrent status = %d, want %d", status, http.StatusInternalServerError)
	}
	status, _, _ = httpGet(t, baseURL+"/torrents/"+healthy.InfoHash)
	if status != http.StatusOK {
		t.Fatalf("healthy torrent status = %d, want %d", status, http.StatusOK)
	}
	var allocation int64
	for _, dataset := range datasets {
		allocation += dataset.SizeBytes
	}
	_, polled := postPoll(t, baseURL, pollTestRequest{
		Token:          "fifo-isolation-token",
		AllocatedBytes: allocation,
		Port:           6881,
	})
	if len(polled.Wanted) != 1 || polled.Wanted[0] != healthy.InfoHash {
		t.Fatalf("FIFO isolation wanted = %v, want [%s]", polled.Wanted, healthy.InfoHash)
	}
}

func TestServerRevalidatesChangedTorrentAfterRefresh(t *testing.T) {
	options, result, _ := newIngestedServer(t, 1, "a.txt", "b.txt")
	options.RandomIntN = skipAssignmentRandom
	datasets := append([]catalogue.Dataset(nil), result.Datasets...)
	if len(datasets) != 2 {
		t.Fatalf("datasets = %+v, want 2", datasets)
	}
	corruptDataset := datasets[0]
	healthy := datasets[1]
	var allocation int64
	for _, dataset := range datasets {
		allocation += dataset.SizeBytes
	}
	baseURL := startServer(t, options)
	_, before := postPoll(t, baseURL, pollTestRequest{
		Token:          "before-corruption-token",
		AllocatedBytes: allocation,
		Port:           6881,
	})
	if len(before.Wanted) != 2 {
		t.Fatalf("wanted before corruption = %v, want both datasets", before.Wanted)
	}

	torrentPath := filepath.Join(options.TorrentDir, corruptDataset.Name+".torrent")
	originalTorrent, err := os.ReadFile(torrentPath)
	if err != nil {
		t.Fatalf("read original torrent: %v", err)
	}
	if err := os.WriteFile(torrentPath, []byte("not a torrent"), 0o644); err != nil {
		t.Fatalf("write corrupt torrent: %v", err)
	}
	status, _, _ := httpGet(t, baseURL+"/torrents/"+corruptDataset.InfoHash)
	if status != http.StatusInternalServerError {
		t.Fatalf("corrupt torrent status = %d, want %d", status, http.StatusInternalServerError)
	}

	deadline := time.Now().Add(5 * time.Second)
	for attempt := 0; ; attempt++ {
		_, polled := postPoll(t, baseURL, pollTestRequest{
			Token:          fmt.Sprintf("corrupt-refresh-token-%d", attempt),
			AllocatedBytes: allocation,
			Port:           6881,
		})
		if len(polled.Wanted) == 1 && polled.Wanted[0] == healthy.InfoHash {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("wanted after refresh with corrupt torrent = %v, want [%s]", polled.Wanted, healthy.InfoHash)
		}
		time.Sleep(50 * time.Millisecond)
	}

	if err := os.WriteFile(torrentPath, originalTorrent, 0o644); err != nil {
		t.Fatalf("restore torrent: %v", err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for attempt := 0; ; attempt++ {
		_, restored := postPoll(t, baseURL, pollTestRequest{
			Token:          fmt.Sprintf("restored-refresh-token-%d", attempt),
			AllocatedBytes: allocation,
			Port:           6881,
		})
		if len(restored.Wanted) == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("wanted after torrent restore = %v, want both datasets", restored.Wanted)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
