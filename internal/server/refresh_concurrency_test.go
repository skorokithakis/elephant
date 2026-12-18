package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func waitForQueuedWriter(t *testing.T, mutex *sync.RWMutex) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if !mutex.TryRLock() {
			return
		}
		mutex.RUnlock()
		if time.Now().After(deadline) {
			t.Fatal("writer did not queue behind the in-flight poll")
		}
		runtime.Gosched()
	}
}

func TestRefreshWaitsForInFlightPollSnapshot(t *testing.T) {
	root := t.TempDir()
	sourceDir := filepath.Join(root, "source")
	seedDir := filepath.Join(root, "seed")
	torrentDir := filepath.Join(root, "torrents")
	cataloguePath := filepath.Join(root, "catalogue.db")
	if err := os.Mkdir(sourceDir, 0o755); err != nil {
		t.Fatalf("create source directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sourceDir, "a.txt"), []byte("content of a.txt"), 0o644); err != nil {
		t.Fatalf("write source file: %v", err)
	}
	first := runIngestForTest(t, cataloguePath, sourceDir, seedDir, torrentDir, "coll", 10)
	if len(first.Datasets) != 1 {
		t.Fatalf("first datasets = %+v, want 1", first.Datasets)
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
		t.Fatalf("new server: %v", err)
	}
	defer instance.Close()

	if err := os.WriteFile(filepath.Join(sourceDir, "b.txt"), []byte("content of b.txt"), 0o644); err != nil {
		t.Fatalf("write second source file: %v", err)
	}
	second := runIngestForTest(t, cataloguePath, sourceDir, seedDir, torrentDir, "coll", 10)
	if len(second.Datasets) != 1 {
		t.Fatalf("second datasets = %+v, want 1", second.Datasets)
	}
	if snapshot := instance.published.Snapshot(); len(snapshot.Datasets()) != 1 {
		t.Fatalf("snapshot before refresh = %+v, want old single dataset", snapshot.Datasets())
	}

	pollPaused := make(chan struct{})
	releasePoll := make(chan struct{})
	var pauseOnce sync.Once
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() { close(releasePoll) })
	}
	defer release()
	instance.beforePollTransaction = func() {
		pauseOnce.Do(func() {
			close(pollPaused)
			<-releasePoll
		})
	}

	allocation := first.Datasets[0].SizeBytes + second.Datasets[0].SizeBytes
	poll := func() (*httptest.ResponseRecorder, chan struct{}) {
		body := fmt.Sprintf(`{"token":"shared-provider","allocated_bytes":%d,"port":6881,"datasets":[]}`, allocation)
		request := httptest.NewRequest(http.MethodPost, "/poll", bytes.NewBufferString(body))
		request.Header.Set("Content-Type", "application/json")
		recorder := httptest.NewRecorder()
		done := make(chan struct{})
		go func() {
			defer close(done)
			instance.handlePoll(recorder, request)
		}()
		return recorder, done
	}

	oldRecorder, oldDone := poll()
	select {
	case <-pollPaused:
	case <-time.After(5 * time.Second):
		t.Fatal("old poll did not pause before its transaction")
	}

	refreshStarted := make(chan struct{})
	refreshDone := make(chan error, 1)
	go func() {
		close(refreshStarted)
		refreshDone <- instance.refreshPublished(context.Background())
	}()
	<-refreshStarted
	waitForQueuedWriter(t, &instance.stateMutex)
	select {
	case err := <-refreshDone:
		t.Fatalf("refresh completed while old poll was paused: %v", err)
	default:
	}

	newRecorder, newDone := poll()
	runtime.Gosched()
	select {
	case <-newDone:
		t.Fatal("second poll completed before old poll released")
	default:
	}

	release()
	select {
	case <-oldDone:
	case <-time.After(5 * time.Second):
		t.Fatal("old poll did not complete")
	}
	var oldResponse struct {
		Wanted    []string `json:"wanted"`
		IndexHash string   `json:"index_hash"`
	}
	if err := json.Unmarshal(oldRecorder.Body.Bytes(), &oldResponse); err != nil {
		t.Fatalf("decode old poll response: %v", err)
	}
	if oldRecorder.Code != http.StatusOK {
		t.Fatalf("old poll status = %d: %s", oldRecorder.Code, oldRecorder.Body.String())
	}
	oldIndex := fmt.Sprintf("%s %s\n", first.Datasets[0].InfoHash, first.Datasets[0].Name)
	oldSum := sha256.Sum256([]byte(oldIndex))
	if len(oldResponse.Wanted) != 1 || oldResponse.Wanted[0] != first.Datasets[0].InfoHash {
		t.Fatalf("old wanted = %v, want [%s]", oldResponse.Wanted, first.Datasets[0].InfoHash)
	}
	if oldResponse.IndexHash != hex.EncodeToString(oldSum[:]) {
		t.Fatalf("old index hash = %q, want %q", oldResponse.IndexHash, hex.EncodeToString(oldSum[:]))
	}

	select {
	case err := <-refreshDone:
		if err != nil {
			t.Fatalf("refresh error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("refresh did not complete after old poll released")
	}
	select {
	case <-newDone:
	case <-time.After(5 * time.Second):
		t.Fatal("second poll did not complete after refresh")
	}
	var newResponse struct {
		Wanted    []string `json:"wanted"`
		IndexHash string   `json:"index_hash"`
	}
	if err := json.Unmarshal(newRecorder.Body.Bytes(), &newResponse); err != nil {
		t.Fatalf("decode second poll response: %v", err)
	}
	if newRecorder.Code != http.StatusOK {
		t.Fatalf("second poll status = %d: %s", newRecorder.Code, newRecorder.Body.String())
	}
	snapshot := instance.published.Snapshot()
	var expectedWanted []string
	var newIndex strings.Builder
	for _, dataset := range snapshot.Datasets() {
		expectedWanted = append(expectedWanted, dataset.InfoHash)
		fmt.Fprintf(&newIndex, "%s %s\n", dataset.InfoHash, dataset.Name)
	}
	if len(newResponse.Wanted) != len(expectedWanted) {
		t.Fatalf("second wanted = %v, want %v", newResponse.Wanted, expectedWanted)
	}
	for index := range expectedWanted {
		if newResponse.Wanted[index] != expectedWanted[index] {
			t.Fatalf("second wanted = %v, want %v", newResponse.Wanted, expectedWanted)
		}
	}
	newSum := sha256.Sum256([]byte(newIndex.String()))
	if newResponse.IndexHash != hex.EncodeToString(newSum[:]) {
		t.Fatalf("second index hash = %q, want %q", newResponse.IndexHash, hex.EncodeToString(newSum[:]))
	}
}
