package client

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"

	"github.com/skorokithakis/elephant/internal/operator"
)

type testTorrentFile struct {
	path    []string
	content string
}

func buildTestTorrent(
	t *testing.T,
	name string,
	files []testTorrentFile,
	mutateInfo func(*metainfo.Info),
	mutateMeta func(*metainfo.MetaInfo),
) ([]byte, string) {
	t.Helper()
	info := metainfo.Info{PieceLength: 4 << 20, Name: name}
	var content bytes.Buffer
	for _, file := range files {
		info.Files = append(info.Files, metainfo.FileInfo{
			Path:   file.path,
			Length: int64(len(file.content)),
		})
		content.WriteString(file.content)
	}
	if content.Len() > 0 {
		sum := sha1.Sum(content.Bytes())
		info.Pieces = sum[:]
	}
	if mutateInfo != nil {
		mutateInfo(&info)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("encode torrent info: %v", err)
	}
	metaInfo := metainfo.MetaInfo{
		Announce:  "https://tracker.example/announce",
		InfoBytes: infoBytes,
	}
	if mutateMeta != nil {
		mutateMeta(&metaInfo)
	}
	var encoded bytes.Buffer
	if err := metaInfo.Write(&encoded); err != nil {
		t.Fatalf("encode torrent: %v", err)
	}
	return encoded.Bytes(), metaInfo.HashInfoBytes().HexString()
}

func validDatasetTorrent(t *testing.T, name, content string) ([]byte, string) {
	t.Helper()
	sum := sha256.Sum256([]byte(content))
	hash := hex.EncodeToString(sum[:])
	files := []testTorrentFile{
		{path: []string{hash[:2], hash}, content: content},
		{path: []string{"manifest"}, content: hash + "  example.txt\n"},
	}
	return buildTestTorrent(t, name, files, nil, nil)
}

func newTestTLSHandler(t *testing.T, handler *switchableHandler) (string, *x509.CertPool) {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	pool := x509.NewCertPool()
	pool.AddCert(server.Certificate())
	return server.URL, pool
}

type switchableHandler struct {
	mutex   sync.Mutex
	current http.Handler
}

func (s *switchableHandler) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	s.mutex.Lock()
	handler := s.current
	s.mutex.Unlock()
	handler.ServeHTTP(writer, request)
}

func (s *switchableHandler) set(handler http.Handler) {
	s.mutex.Lock()
	s.current = handler
	s.mutex.Unlock()
}

type testPollResponse struct {
	Wanted              []string            `json:"wanted"`
	PollIntervalSeconds int64               `json:"poll_interval_seconds"`
	PublicKey           string              `json:"public_key"`
	IndexHash           string              `json:"index_hash"`
	DeletionOrders      []testDeletionOrder `json:"deletion_orders"`
}

type testDeletionOrder struct {
	InfoHash  string `json:"info_hash"`
	Signature string `json:"signature"`
}

func writePollResponse(writer http.ResponseWriter, response testPollResponse) {
	encoded, _ := json.Marshal(response)
	writer.Header().Set("Content-Type", "application/json")
	writer.Write(encoded)
}

func validPollHandler(
	indexData []byte,
	torrentData []byte,
	infoHash string,
	publicKey ed25519.PublicKey,
	intervalSeconds int64,
) http.Handler {
	indexHash := indexSHA256(indexData)
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch {
		case request.Method == http.MethodPost && request.URL.Path == "/poll":
			wanted := make([]string, 0)
			if infoHash != "" {
				wanted = append(wanted, infoHash)
			}
			writePollResponse(writer, testPollResponse{
				Wanted:              wanted,
				PollIntervalSeconds: intervalSeconds,
				PublicKey:           operator.EncodePublicKey(publicKey),
				IndexHash:           indexHash,
				DeletionOrders:      make([]testDeletionOrder, 0),
			})
		case request.Method == http.MethodGet && request.URL.Path == "/index":
			writer.Write(indexData)
		case request.Method == http.MethodGet && request.URL.Path == "/torrents/"+infoHash:
			writer.Write(torrentData)
		default:
			http.NotFound(writer, request)
		}
	})
}

func snapshotStorage(t *testing.T, root string) map[string]string {
	t.Helper()
	snapshot := make(map[string]string)
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			relative, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			snapshot[relative+"/"] = ""
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		snapshot[relative] = string(data)
		return nil
	})
	if err != nil {
		t.Fatalf("snapshot storage: %v", err)
	}
	return snapshot
}

func openTestPoller(
	t *testing.T,
	serverURL string,
	rootCAs *x509.CertPool,
	storageDir string,
	publicKey ed25519.PublicKey,
	options PollOptions,
) (*Poller, *Storage) {
	t.Helper()
	server := ServerConfig{
		URL:                    serverURL,
		PublicKey:              publicKey,
		StorageDir:             storageDir,
		AllocatedBytes:         12345,
		UploadBytesPerSecond:   100,
		DownloadBytesPerSecond: 200,
		ListenAddress:          "127.0.0.1:6881",
	}
	storage, err := OpenStorage(server)
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	t.Cleanup(func() {
		if err := storage.Close(); err != nil {
			t.Errorf("close storage: %v", err)
		}
	})
	options.RootCAs = rootCAs
	poller, err := NewPoller(server, storage, options)
	if err != nil {
		t.Fatalf("new poller: %v", err)
	}
	t.Cleanup(poller.Close)
	return poller, storage
}

func TestPollOncePersistsValidatedMetadataAndReportsFullState(t *testing.T) {
	content := "provider content"
	torrentData, infoHash := validDatasetTorrent(t, "coll-000001", content)
	indexData := []byte(infoHash + " coll-000001\n")
	publicKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	handler := &switchableHandler{current: validPollHandler(indexData, torrentData, infoHash, publicKey, 300)}
	serverURL, rootCAs := newTestTLSHandler(t, handler)

	var requestMutex sync.Mutex
	var requests []pollRequest
	var indexRequests, torrentRequests int
	handler.set(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requestMutex.Lock()
		switch {
		case request.Method == http.MethodPost && request.URL.Path == "/poll":
			var decoded pollRequest
			if err := json.NewDecoder(request.Body).Decode(&decoded); err != nil {
				requestMutex.Unlock()
				http.Error(writer, "bad request", http.StatusBadRequest)
				return
			}
			requests = append(requests, decoded)
			requestMutex.Unlock()
			writePollResponse(writer, testPollResponse{
				Wanted:              []string{infoHash},
				PollIntervalSeconds: 300,
				PublicKey:           operator.EncodePublicKey(publicKey),
				IndexHash:           indexSHA256(indexData),
				DeletionOrders:      make([]testDeletionOrder, 0),
			})
		case request.Method == http.MethodGet && request.URL.Path == "/index":
			indexRequests++
			requestMutex.Unlock()
			writer.Write(indexData)
		case request.Method == http.MethodGet && request.URL.Path == "/torrents/"+infoHash:
			torrentRequests++
			requestMutex.Unlock()
			writer.Write(torrentData)
		default:
			requestMutex.Unlock()
			http.NotFound(writer, request)
		}
	}))

	storageDir := filepath.Join(t.TempDir(), "storage")
	poller, storage := openTestPoller(t, serverURL, rootCAs, storageDir, nil, PollOptions{
		Report: func() ([]DatasetReport, error) {
			return []DatasetReport{{InfoHash: infoHash, DownloadedBytes: 7, Wanted: true}}, nil
		},
	})
	result, err := poller.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("poll once: %v", err)
	}
	if !reflect.DeepEqual(result.Wanted, []string{infoHash}) || result.PollInterval != 5*time.Minute ||
		result.IndexHash != indexSHA256(indexData) {
		t.Fatalf("poll result = %+v", result)
	}

	requestMutex.Lock()
	if len(requests) != 1 {
		t.Fatalf("poll requests = %d, want 1", len(requests))
	}
	request := requests[0]
	if request.Token != storage.Token() || request.AllocatedBytes != datasetBudget(12345) ||
		request.MetadataBytes != metadataAllowance(12345) || request.IndexHash != "" || request.Port != 6881 {
		t.Fatalf("poll request identity = %+v", request)
	}
	if len(request.Datasets) != 1 || request.Datasets[0].InfoHash != infoHash ||
		request.Datasets[0].DownloadedBytes != 7 || !request.Datasets[0].Wanted {
		t.Fatalf("poll request datasets = %+v", request.Datasets)
	}
	requestMutex.Unlock()

	indexBytes, err := os.ReadFile(filepath.Join(storage.Path(), IndexFileName))
	if err != nil || !bytes.Equal(indexBytes, indexData) {
		t.Fatalf("stored index = %q, %v", indexBytes, err)
	}
	torrentBytes, err := os.ReadFile(torrentPath(storage.Path(), infoHash))
	if err != nil || !bytes.Equal(torrentBytes, torrentData) {
		t.Fatalf("stored torrent = %d bytes, %v", len(torrentBytes), err)
	}
	keyData, err := os.ReadFile(filepath.Join(storage.Path(), OperatorKeyFileName))
	if err != nil || string(keyData) != operator.EncodePublicKey(publicKey)+"\n" {
		t.Fatalf("stored operator key = %q, %v", keyData, err)
	}

	if _, err := poller.PollOnce(context.Background()); err != nil {
		t.Fatalf("second poll: %v", err)
	}
	requestMutex.Lock()
	if len(requests) != 2 || indexRequests != 1 || torrentRequests != 1 {
		t.Fatalf("cached metadata requested again: polls=%d index=%d torrents=%d", len(requests), indexRequests, torrentRequests)
	}
	if requests[1].IndexHash != indexSHA256(indexData) {
		t.Fatalf("second poll index hash = %q, want %q", requests[1].IndexHash, indexSHA256(indexData))
	}
	requestMutex.Unlock()
	entries, err := os.ReadDir(storage.Path())
	if err != nil {
		t.Fatalf("read storage: %v", err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".elephant-metadata-") {
			t.Fatalf("staging directory left behind: %s", entry.Name())
		}
	}
}

func TestPollOncePinsKeyOnlyAfterValidResponse(t *testing.T) {
	torrentData, infoHash := validDatasetTorrent(t, "coll-000001", "content")
	indexData := []byte(infoHash + " coll-000001\n")
	firstKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate first key: %v", err)
	}
	secondKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate second key: %v", err)
	}
	badIndexHandler := http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/poll":
			writePollResponse(writer, testPollResponse{
				Wanted:              []string{infoHash},
				PollIntervalSeconds: 300,
				PublicKey:           operator.EncodePublicKey(firstKey),
				IndexHash:           indexSHA256(indexData),
				DeletionOrders:      make([]testDeletionOrder, 0),
			})
		case "/index":
			writer.Write([]byte("wrong index"))
		default:
			http.NotFound(writer, request)
		}
	})
	handler := &switchableHandler{current: badIndexHandler}
	serverURL, rootCAs := newTestTLSHandler(t, handler)
	storageDir := filepath.Join(t.TempDir(), "storage")
	poller, storage := openTestPoller(t, serverURL, rootCAs, storageDir, nil, PollOptions{})
	if _, err := poller.PollOnce(context.Background()); err == nil {
		t.Fatal("invalid index response succeeded")
	}
	if _, err := os.Stat(filepath.Join(storage.Path(), OperatorKeyFileName)); !os.IsNotExist(err) {
		t.Fatalf("operator key pinned before valid contact: %v", err)
	}

	handler.set(validPollHandler(indexData, torrentData, infoHash, secondKey, 300))
	if _, err := poller.PollOnce(context.Background()); err != nil {
		t.Fatalf("valid poll after failed first contact: %v", err)
	}
	keyData, err := os.ReadFile(filepath.Join(storage.Path(), OperatorKeyFileName))
	if err != nil || string(keyData) != operator.EncodePublicKey(secondKey)+"\n" {
		t.Fatalf("pinned key = %q, %v", keyData, err)
	}

	handler.set(validPollHandler(indexData, torrentData, infoHash, firstKey, 300))
	if _, err := poller.PollOnce(context.Background()); err == nil {
		t.Fatal("different operator key was accepted after pinning")
	}
	afterData, err := os.ReadFile(filepath.Join(storage.Path(), OperatorKeyFileName))
	if err != nil || string(afterData) != string(keyData) {
		t.Fatalf("stored operator key changed after rejection: %q, %v", afterData, err)
	}
}

func TestConfiguredOperatorKeyReplacesStoredKey(t *testing.T) {
	torrentData, infoHash := validDatasetTorrent(t, "coll-000001", "content")
	indexData := []byte(infoHash + " coll-000001\n")
	oldKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate old key: %v", err)
	}
	newKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate new key: %v", err)
	}
	handler := &switchableHandler{current: validPollHandler(indexData, torrentData, infoHash, oldKey, 300)}
	serverURL, rootCAs := newTestTLSHandler(t, handler)
	storageDir := filepath.Join(t.TempDir(), "storage")
	server := ServerConfig{
		URL:                    serverURL,
		StorageDir:             storageDir,
		AllocatedBytes:         1 << 20,
		UploadBytesPerSecond:   100,
		DownloadBytesPerSecond: 200,
		ListenAddress:          "127.0.0.1:6881",
	}
	storage, err := OpenStorage(server)
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer storage.Close()
	if err := writeOperatorKey(storage.root, oldKey); err != nil {
		t.Fatalf("seed old key: %v", err)
	}
	server.PublicKey = newKey
	poller, err := NewPoller(server, storage, PollOptions{RootCAs: rootCAs})
	if err != nil {
		t.Fatalf("new poller: %v", err)
	}
	defer poller.Close()
	keyData, err := os.ReadFile(filepath.Join(storage.Path(), OperatorKeyFileName))
	if err != nil || string(keyData) != operator.EncodePublicKey(newKey)+"\n" {
		t.Fatalf("configured key did not replace stored key: %q, %v", keyData, err)
	}
	if _, err := poller.PollOnce(context.Background()); err == nil {
		t.Fatal("server using old key was accepted")
	}
	handler.set(validPollHandler(indexData, torrentData, infoHash, newKey, 300))
	if _, err := poller.PollOnce(context.Background()); err != nil {
		t.Fatalf("poll with configured key: %v", err)
	}
}

func TestPollOnceRejectsInvalidChangesAndPreservesState(t *testing.T) {
	type fixture struct {
		handler      *switchableHandler
		poller       *Poller
		storage      *Storage
		infoHash     string
		indexData    []byte
		torrentData  []byte
		publicKey    ed25519.PublicKey
		newTorrent   []byte
		newInfoHash  string
		newIndexData []byte
	}
	newFixture := func(t *testing.T) fixture {
		t.Helper()
		content := "original content"
		torrentData, infoHash := validDatasetTorrent(t, "coll-000001", content)
		indexData := []byte(infoHash + " coll-000001\n")
		publicKey, _, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatalf("generate key: %v", err)
		}
		newTorrent, newInfoHash := validDatasetTorrent(t, "coll-000002", "new content")
		ordered := []string{infoHash, newInfoHash}
		if ordered[0] > ordered[1] {
			ordered[0], ordered[1] = ordered[1], ordered[0]
		}
		names := map[string]string{infoHash: "coll-000001", newInfoHash: "coll-000002"}
		newIndexData := []byte(ordered[0] + " " + names[ordered[0]] + "\n" + ordered[1] + " " + names[ordered[1]] + "\n")
		handler := &switchableHandler{current: validPollHandler(indexData, torrentData, infoHash, publicKey, 300)}
		serverURL, rootCAs := newTestTLSHandler(t, handler)
		poller, storage := openTestPoller(t, serverURL, rootCAs, filepath.Join(t.TempDir(), "storage"), nil, PollOptions{})
		if _, err := poller.PollOnce(context.Background()); err != nil {
			t.Fatalf("initial poll: %v", err)
		}
		if err := os.Mkdir(filepath.Join(storage.Path(), infoHash), 0o755); err != nil {
			t.Fatalf("create dataset directory: %v", err)
		}
		if err := os.WriteFile(filepath.Join(storage.Path(), infoHash, "manifest"), []byte("provider data"), 0o644); err != nil {
			t.Fatalf("write dataset data: %v", err)
		}
		return fixture{
			handler:      handler,
			poller:       poller,
			storage:      storage,
			infoHash:     infoHash,
			indexData:    indexData,
			torrentData:  torrentData,
			publicKey:    publicKey,
			newTorrent:   newTorrent,
			newInfoHash:  newInfoHash,
			newIndexData: newIndexData,
		}
	}
	cases := []struct {
		name  string
		build func(t *testing.T, f fixture) http.Handler
	}{
		{
			name: "index hash mismatch",
			build: func(t *testing.T, f fixture) http.Handler {
				return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
					switch request.URL.Path {
					case "/poll":
						writePollResponse(writer, testPollResponse{
							Wanted:              []string{f.infoHash},
							PollIntervalSeconds: 300,
							PublicKey:           operator.EncodePublicKey(f.publicKey),
							IndexHash:           indexSHA256(f.newIndexData),
							DeletionOrders:      make([]testDeletionOrder, 0),
						})
					case "/index":
						writer.Write(f.indexData)
					default:
						http.NotFound(writer, request)
					}
				})
			},
		},
		{
			name: "wanted dataset absent from index",
			build: func(t *testing.T, f fixture) http.Handler {
				missingHash := strings.Repeat("0", 40)
				return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
					switch request.URL.Path {
					case "/poll":
						writePollResponse(writer, testPollResponse{
							Wanted:              []string{missingHash},
							PollIntervalSeconds: 300,
							PublicKey:           operator.EncodePublicKey(f.publicKey),
							IndexHash:           indexSHA256(f.indexData),
							DeletionOrders:      make([]testDeletionOrder, 0),
						})
					default:
						http.NotFound(writer, request)
					}
				})
			},
		},
		{
			name: "torrent info hash mismatch",
			build: func(t *testing.T, f fixture) http.Handler {
				return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
					switch {
					case request.URL.Path == "/poll":
						writePollResponse(writer, testPollResponse{
							Wanted:              []string{f.newInfoHash},
							PollIntervalSeconds: 300,
							PublicKey:           operator.EncodePublicKey(f.publicKey),
							IndexHash:           indexSHA256(f.newIndexData),
							DeletionOrders:      make([]testDeletionOrder, 0),
						})
					case request.URL.Path == "/index":
						writer.Write(f.newIndexData)
					case strings.HasPrefix(request.URL.Path, "/torrents/"):
						writer.Write(f.torrentData)
					default:
						http.NotFound(writer, request)
					}
				})
			},
		},
		{
			name: "unsafe torrent path",
			build: func(t *testing.T, f fixture) http.Handler {
				unsafeTorrent, unsafeHash := buildTestTorrent(t, "coll-000002", []testTorrentFile{
					{path: []string{"..", "escape"}, content: "bad"},
					{path: []string{"manifest"}, content: "bad\n"},
				}, nil, nil)
				ordered := []string{f.infoHash, unsafeHash}
				if ordered[0] > ordered[1] {
					ordered[0], ordered[1] = ordered[1], ordered[0]
				}
				names := map[string]string{f.infoHash: "coll-000001", unsafeHash: "coll-000002"}
				unsafeIndex := []byte(ordered[0] + " " + names[ordered[0]] + "\n" + ordered[1] + " " + names[ordered[1]] + "\n")
				return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
					switch {
					case request.URL.Path == "/poll":
						writePollResponse(writer, testPollResponse{
							Wanted:              []string{unsafeHash},
							PollIntervalSeconds: 300,
							PublicKey:           operator.EncodePublicKey(f.publicKey),
							IndexHash:           indexSHA256(unsafeIndex),
							DeletionOrders:      make([]testDeletionOrder, 0),
						})
					case request.URL.Path == "/index":
						writer.Write(unsafeIndex)
					case strings.HasPrefix(request.URL.Path, "/torrents/"):
						writer.Write(unsafeTorrent)
					default:
						http.NotFound(writer, request)
					}
				})
			},
		},
		{
			name: "operator key mismatch",
			build: func(t *testing.T, f fixture) http.Handler {
				otherKey, _, err := ed25519.GenerateKey(rand.Reader)
				if err != nil {
					t.Fatalf("generate other key: %v", err)
				}
				return validPollHandler(f.indexData, f.torrentData, f.infoHash, otherKey, 300)
			},
		},
		{
			name: "server outage",
			build: func(t *testing.T, f fixture) http.Handler {
				return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
					http.Error(writer, "unavailable", http.StatusServiceUnavailable)
				})
			},
		},
		{
			name: "malformed response",
			build: func(t *testing.T, f fixture) http.Handler {
				return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
					writer.Header().Set("Content-Type", "application/json")
					writer.Write([]byte(`{"wanted":null}`))
				})
			},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			f := newFixture(t)
			before := snapshotStorage(t, f.storage.Path())
			f.handler.set(testCase.build(t, f))
			if _, err := f.poller.PollOnce(context.Background()); err == nil {
				t.Fatal("invalid response succeeded")
			}
			after := snapshotStorage(t, f.storage.Path())
			if !reflect.DeepEqual(before, after) {
				t.Fatalf("storage changed after invalid response:\nbefore=%v\nafter=%v", before, after)
			}
		})
	}
}

func TestPollOnceRedirectsAreRejectedWithoutForwardingRequest(t *testing.T) {
	var targetRequests int
	var targetMutex sync.Mutex
	target := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		targetMutex.Lock()
		targetRequests++
		targetMutex.Unlock()
		writer.WriteHeader(http.StatusOK)
	}))
	defer target.Close()
	redirector := &switchableHandler{current: http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		http.Redirect(writer, request, target.URL+request.URL.Path, http.StatusTemporaryRedirect)
	})}
	serverURL, rootCAs := newTestTLSHandler(t, redirector)
	poller, _ := openTestPoller(t, serverURL, rootCAs, filepath.Join(t.TempDir(), "storage"), nil, PollOptions{})
	if _, err := poller.PollOnce(context.Background()); err == nil {
		t.Fatal("redirected poll succeeded")
	}
	targetMutex.Lock()
	defer targetMutex.Unlock()
	if targetRequests != 0 {
		t.Fatalf("redirect target received %d requests", targetRequests)
	}
}

func TestPollOnceDoesNotActOnDeletionOrders(t *testing.T) {
	torrentData, infoHash := validDatasetTorrent(t, "coll-000001", "content")
	indexData := []byte(infoHash + " coll-000001\n")
	publicKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	handler := &switchableHandler{current: validPollHandler(indexData, torrentData, infoHash, publicKey, 300)}
	serverURL, rootCAs := newTestTLSHandler(t, handler)
	storageDir := filepath.Join(t.TempDir(), "storage")
	poller, storage := openTestPoller(t, serverURL, rootCAs, storageDir, nil, PollOptions{})
	if _, err := poller.PollOnce(context.Background()); err != nil {
		t.Fatalf("initial poll: %v", err)
	}
	datasetDir := filepath.Join(storage.Path(), infoHash)
	if err := os.Mkdir(datasetDir, 0o755); err != nil {
		t.Fatalf("create dataset directory: %v", err)
	}
	dataPath := filepath.Join(datasetDir, "manifest")
	if err := os.WriteFile(dataPath, []byte("keep"), 0o644); err != nil {
		t.Fatalf("write dataset data: %v", err)
	}
	handler.set(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/poll":
			writePollResponse(writer, testPollResponse{
				Wanted:              []string{},
				PollIntervalSeconds: 300,
				PublicKey:           operator.EncodePublicKey(publicKey),
				IndexHash:           indexSHA256(indexData),
				DeletionOrders: []testDeletionOrder{{
					InfoHash:  infoHash,
					Signature: strings.Repeat("ab", ed25519.SignatureSize),
				}},
			})
		default:
			http.NotFound(writer, request)
		}
	}))
	if _, err := poller.PollOnce(context.Background()); err != nil {
		t.Fatalf("poll with deletion order: %v", err)
	}
	if content, err := os.ReadFile(dataPath); err != nil || string(content) != "keep" {
		t.Fatalf("dataset data changed after deletion order: %q, %v", content, err)
	}
}

func TestPollOncePreservesOwnedDataOnEmptyWantedAndEvictsOldestMarked(t *testing.T) {
	torrentA, hashA := validDatasetTorrent(t, "coll-000001", strings.Repeat("a", 100))
	torrentB, hashB := validDatasetTorrent(t, "coll-000002", strings.Repeat("b", 100))
	infoA, err := parseTorrentInfo(torrentA, hashA, "coll-000001")
	if err != nil {
		t.Fatalf("parse torrent A: %v", err)
	}
	sizeA := infoA.TotalLength()
	infoB, err := parseTorrentInfo(torrentB, hashB, "coll-000002")
	if err != nil {
		t.Fatalf("parse torrent B: %v", err)
	}
	sizeB := infoB.TotalLength()
	if sizeA != sizeB {
		t.Fatalf("test datasets differ in size: %d != %d", sizeA, sizeB)
	}
	ordered := []string{hashA, hashB}
	names := map[string]string{hashA: "coll-000001", hashB: "coll-000002"}
	if ordered[0] > ordered[1] {
		ordered[0], ordered[1] = ordered[1], ordered[0]
	}
	indexData := []byte(ordered[0] + " " + names[ordered[0]] + "\n" + ordered[1] + " " + names[ordered[1]] + "\n")
	publicKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	var wantedMutex sync.Mutex
	wanted := []string{hashA}
	readWanted := func() []string {
		wantedMutex.Lock()
		defer wantedMutex.Unlock()
		if len(wanted) == 0 {
			return make([]string, 0)
		}
		return append([]string(nil), wanted...)
	}
	handler := &switchableHandler{current: http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch {
		case request.Method == http.MethodPost && request.URL.Path == "/poll":
			writePollResponse(writer, testPollResponse{
				Wanted:              readWanted(),
				PollIntervalSeconds: 300,
				PublicKey:           operator.EncodePublicKey(publicKey),
				IndexHash:           indexSHA256(indexData),
				DeletionOrders:      make([]testDeletionOrder, 0),
			})
		case request.Method == http.MethodGet && request.URL.Path == "/index":
			writer.Write(indexData)
		case request.Method == http.MethodGet && request.URL.Path == "/torrents/"+hashA:
			writer.Write(torrentA)
		case request.Method == http.MethodGet && request.URL.Path == "/torrents/"+hashB:
			writer.Write(torrentB)
		default:
			http.NotFound(writer, request)
		}
	})}
	serverURL, rootCAs := newTestTLSHandler(t, handler)
	totalBytes := int64(4096) + sizeA + sizeB - 1
	serverConfig := ServerConfig{
		URL:                    serverURL,
		StorageDir:             filepath.Join(t.TempDir(), "storage"),
		AllocatedBytes:         totalBytes,
		UploadBytesPerSecond:   1 << 20,
		DownloadBytesPerSecond: 1 << 20,
		ListenAddress:          "127.0.0.1:6881",
	}
	storage, err := OpenStorage(serverConfig)
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer storage.Close()
	poller, err := NewPoller(serverConfig, storage, PollOptions{RootCAs: rootCAs})
	if err != nil {
		t.Fatalf("new poller: %v", err)
	}
	defer poller.Close()

	if _, err := poller.PollOnce(context.Background()); err != nil {
		t.Fatalf("first poll: %v", err)
	}
	datasetDirA := filepath.Join(storage.Path(), hashA)
	if err := os.Mkdir(datasetDirA, 0o755); err != nil {
		t.Fatalf("create dataset A dir: %v", err)
	}
	ownedFile := filepath.Join(datasetDirA, "manifest")
	if err := os.WriteFile(ownedFile, []byte("owned data"), 0o644); err != nil {
		t.Fatalf("write owned data: %v", err)
	}
	unrelatedPath := filepath.Join(storage.Path(), "unrelated.txt")
	if err := os.WriteFile(unrelatedPath, []byte("keep"), 0o644); err != nil {
		t.Fatalf("write unrelated file: %v", err)
	}

	wantedMutex.Lock()
	wanted = []string{}
	wantedMutex.Unlock()
	if _, err := poller.PollOnce(context.Background()); err != nil {
		t.Fatalf("empty wanted poll: %v", err)
	}
	if content, err := os.ReadFile(ownedFile); err != nil || string(content) != "owned data" {
		t.Fatalf("empty wanted list changed owned data: %q, %v", content, err)
	}
	if content, err := os.ReadFile(unrelatedPath); err != nil || string(content) != "keep" {
		t.Fatalf("empty wanted list changed unrelated file: %q, %v", content, err)
	}
	stateData, err := os.ReadFile(filepath.Join(storage.Path(), StateFileName))
	if err != nil {
		t.Fatalf("read state: %v", err)
	}
	state, err := decodePersistentState(stateData)
	if err != nil {
		t.Fatalf("decode state: %v", err)
	}
	if state.Datasets[hashA].UnwantedMark == 0 {
		t.Fatal("empty wanted list did not mark dataset A unwanted")
	}
	if _, err := os.Stat(torrentPath(storage.Path(), hashA)); err != nil {
		t.Fatalf("empty wanted list removed metadata for owned dataset: %v", err)
	}

	wantedMutex.Lock()
	wanted = []string{hashB}
	wantedMutex.Unlock()
	if _, err := poller.PollOnce(context.Background()); err != nil {
		t.Fatalf("new wanted poll: %v", err)
	}
	if _, err := os.Stat(datasetDirA); !os.IsNotExist(err) {
		t.Fatalf("marked dataset A was not evicted: %v", err)
	}
	if _, err := os.Stat(torrentPath(storage.Path(), hashA)); !os.IsNotExist(err) {
		t.Fatalf("evicted dataset A torrent metadata was not removed: %v", err)
	}
	if _, err := os.Stat(torrentPath(storage.Path(), hashB)); err != nil {
		t.Fatalf("new dataset B metadata missing: %v", err)
	}
	if content, err := os.ReadFile(unrelatedPath); err != nil || string(content) != "keep" {
		t.Fatalf("eviction changed unrelated file: %q, %v", content, err)
	}
	stateData, err = os.ReadFile(filepath.Join(storage.Path(), StateFileName))
	if err != nil {
		t.Fatalf("read state after eviction: %v", err)
	}
	state, err = decodePersistentState(stateData)
	if err != nil {
		t.Fatalf("decode state after eviction: %v", err)
	}
	if _, found := state.Datasets[hashA]; found {
		t.Fatal("evicted dataset A remained in state")
	}
	if entry, found := state.Datasets[hashB]; !found || entry.UnwantedMark != 0 {
		t.Fatalf("new wanted dataset B state = %+v, found=%v", entry, found)
	}
}

func TestPollOncePrunesStaleMetadataOnlyCache(t *testing.T) {
	torrentA, hashA := validDatasetTorrent(t, "coll-000001", "alpha")
	indexData := []byte(hashA + " coll-000001\n")
	publicKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	handler := &switchableHandler{current: validPollHandler(indexData, torrentA, hashA, publicKey, 300)}
	serverURL, rootCAs := newTestTLSHandler(t, handler)
	serverConfig := ServerConfig{
		URL:                    serverURL,
		StorageDir:             filepath.Join(t.TempDir(), "storage"),
		AllocatedBytes:         1 << 20,
		UploadBytesPerSecond:   1 << 20,
		DownloadBytesPerSecond: 1 << 20,
		ListenAddress:          "127.0.0.1:6881",
	}
	storage, err := OpenStorage(serverConfig)
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer storage.Close()
	poller, err := NewPoller(serverConfig, storage, PollOptions{RootCAs: rootCAs})
	if err != nil {
		t.Fatalf("new poller: %v", err)
	}
	defer poller.Close()
	if _, err := poller.PollOnce(context.Background()); err != nil {
		t.Fatalf("initial poll: %v", err)
	}
	if _, err := os.Stat(torrentPath(storage.Path(), hashA)); err != nil {
		t.Fatalf("initial torrent cache missing: %v", err)
	}
	emptyHash := indexSHA256(nil)
	handler.set(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/poll":
			writePollResponse(writer, testPollResponse{
				Wanted:              make([]string, 0),
				PollIntervalSeconds: 300,
				PublicKey:           operator.EncodePublicKey(publicKey),
				IndexHash:           emptyHash,
				DeletionOrders:      make([]testDeletionOrder, 0),
			})
		case "/index":
			writer.Write(make([]byte, 0))
		default:
			http.NotFound(writer, request)
		}
	}))
	if _, err := poller.PollOnce(context.Background()); err != nil {
		t.Fatalf("empty index poll: %v", err)
	}
	if _, err := os.Stat(torrentPath(storage.Path(), hashA)); !os.IsNotExist(err) {
		t.Fatalf("stale metadata-only torrent cache was not pruned: %v", err)
	}
	stateData, err := os.ReadFile(filepath.Join(storage.Path(), StateFileName))
	if err != nil {
		t.Fatalf("read state: %v", err)
	}
	state, err := decodePersistentState(stateData)
	if err != nil {
		t.Fatalf("decode state: %v", err)
	}
	if len(state.Datasets) != 0 {
		t.Fatalf("stale metadata-only dataset stayed in state: %+v", state.Datasets)
	}
}

func TestPollOnceRejectsOversizedMetadataBeforePersistence(t *testing.T) {
	files := []testTorrentFile{{path: []string{"manifest"}, content: "manifest\n"}}
	for index := 0; index < 150; index++ {
		sum := sha256.Sum256([]byte{byte(index), byte(index >> 8)})
		hash := hex.EncodeToString(sum[:])
		files = append(files, testTorrentFile{path: []string{hash[:2], hash}, content: ""})
	}
	torrentData, infoHash := buildTestTorrent(t, "coll-000001", files, nil, nil)
	if int64(len(torrentData)) <= metadataAllowance(12345) {
		t.Fatalf("test torrent size %d does not exceed metadata allowance %d", len(torrentData), metadataAllowance(12345))
	}
	indexData := []byte(infoHash + " coll-000001\n")
	publicKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	handler := &switchableHandler{current: validPollHandler(indexData, torrentData, infoHash, publicKey, 300)}
	serverURL, rootCAs := newTestTLSHandler(t, handler)
	storageDir := filepath.Join(t.TempDir(), "storage")
	poller, storage := openTestPoller(t, serverURL, rootCAs, storageDir, nil, PollOptions{})
	if _, err := poller.PollOnce(context.Background()); err == nil {
		t.Fatal("oversized torrent metadata accepted")
	}
	entries, err := os.ReadDir(storage.Path())
	if err != nil {
		t.Fatalf("read storage: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != MarkerFileName {
		t.Fatalf("metadata persisted despite budget failure: %+v", entries)
	}
}

func TestNodeAppliesValidatedPollAndReportsEngineState(t *testing.T) {
	torrentData, infoHash := validDatasetTorrent(t, "coll-000001", "content")
	indexData := []byte(infoHash + " coll-000001\n")
	publicKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	var requestMutex sync.Mutex
	var requests []pollRequest
	handler := &switchableHandler{current: http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch {
		case request.Method == http.MethodPost && request.URL.Path == "/poll":
			var decoded pollRequest
			if err := json.NewDecoder(request.Body).Decode(&decoded); err != nil {
				http.Error(writer, "bad request", http.StatusBadRequest)
				return
			}
			requestMutex.Lock()
			requests = append(requests, decoded)
			requestMutex.Unlock()
			writePollResponse(writer, testPollResponse{
				Wanted:              []string{infoHash},
				PollIntervalSeconds: 300,
				PublicKey:           operator.EncodePublicKey(publicKey),
				IndexHash:           indexSHA256(indexData),
				DeletionOrders:      make([]testDeletionOrder, 0),
			})
		case request.Method == http.MethodGet && request.URL.Path == "/index":
			writer.Write(indexData)
		case request.Method == http.MethodGet && request.URL.Path == "/torrents/"+infoHash:
			writer.Write(torrentData)
		default:
			http.NotFound(writer, request)
		}
	})}
	serverURL, rootCAs := newTestTLSHandler(t, handler)
	serverConfig := ServerConfig{
		URL:                    serverURL,
		StorageDir:             filepath.Join(t.TempDir(), "storage"),
		AllocatedBytes:         1 << 20,
		UploadBytesPerSecond:   1 << 20,
		DownloadBytesPerSecond: 1 << 20,
		ListenAddress:          "127.0.0.1:0",
	}
	storage, err := OpenStorage(serverConfig)
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer storage.Close()
	node, err := NewNode(serverConfig, storage, NodeOptions{
		Poll:                  PollOptions{RootCAs: rootCAs},
		DisableDHT:            true,
		DisableTrackers:       true,
		DisablePortForwarding: true,
	})
	if err != nil {
		t.Fatalf("new node: %v", err)
	}
	defer func() {
		if err := node.Close(); err != nil {
			t.Errorf("close node: %v", err)
		}
	}()
	if _, err := node.poller.PollOnce(context.Background()); err != nil {
		t.Fatalf("poll node: %v", err)
	}
	if node.engine.torrents[infoHash] == nil {
		t.Fatal("validated wanted dataset was not added to engine")
	}
	if _, err := node.poller.PollOnce(context.Background()); err != nil {
		t.Fatalf("second poll node: %v", err)
	}
	requestMutex.Lock()
	defer requestMutex.Unlock()
	if len(requests) != 2 {
		t.Fatalf("poll requests = %d, want 2", len(requests))
	}
	if requests[0].Port != node.engine.LocalPort() {
		t.Fatalf("poll port = %d, want actual engine port %d", requests[0].Port, node.engine.LocalPort())
	}
	if len(requests[1].Datasets) != 1 || requests[1].Datasets[0].InfoHash != infoHash ||
		!requests[1].Datasets[0].Wanted {
		t.Fatalf("second poll reported datasets = %+v", requests[1].Datasets)
	}
}

func TestPollerRunRetriesAndAddsJitter(t *testing.T) {
	torrentData, infoHash := validDatasetTorrent(t, "coll-000001", "content")
	indexData := []byte(infoHash + " coll-000001\n")
	publicKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	handler := &switchableHandler{current: validPollHandler(indexData, torrentData, infoHash, publicKey, 60)}
	serverURL, rootCAs := newTestTLSHandler(t, handler)

	cases := []struct {
		name        string
		status      int
		randomValue int
		wantDelay   time.Duration
	}{
		{name: "poll interval jitter", status: http.StatusOK, randomValue: 100, wantDelay: 66 * time.Second},
		{name: "retry delay jitter", status: http.StatusServiceUnavailable, randomValue: 250, wantDelay: 37500 * time.Millisecond},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if testCase.status != http.StatusOK {
				handler.set(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
					http.Error(writer, "unavailable", testCase.status)
				}))
			} else {
				handler.set(validPollHandler(indexData, torrentData, infoHash, publicKey, 60))
			}
			var delays []time.Duration
			ctx, cancel := context.WithCancel(context.Background())
			poller, _ := openTestPoller(t, serverURL, rootCAs, filepath.Join(t.TempDir(), "storage"), nil, PollOptions{
				RandomIntN: func(int) int { return testCase.randomValue },
				Sleep: func(_ context.Context, delay time.Duration) error {
					delays = append(delays, delay)
					cancel()
					return context.Canceled
				},
			})
			if err := poller.Run(ctx); err != nil {
				t.Fatalf("run poller: %v", err)
			}
			if len(delays) != 1 || delays[0] != testCase.wantDelay {
				t.Fatalf("delays = %v, want [%v]", delays, testCase.wantDelay)
			}
		})
	}
}
