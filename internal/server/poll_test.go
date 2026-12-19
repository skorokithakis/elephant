package server_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/skorokithakis/elephant/internal/catalogue"
	"github.com/skorokithakis/elephant/internal/operator"
)

type pollTestReport struct {
	InfoHash        string `json:"info_hash"`
	DownloadedBytes int64  `json:"downloaded_bytes"`
	Wanted          bool   `json:"wanted"`
}

type pollTestRequest struct {
	Token          string           `json:"token"`
	AllocatedBytes int64            `json:"allocated_bytes"`
	MetadataBytes  *int64           `json:"metadata_bytes,omitempty"`
	IndexHash      *string          `json:"index_hash,omitempty"`
	Port           int              `json:"port"`
	Datasets       []pollTestReport `json:"datasets"`
}

type pollTestResponse struct {
	Wanted              []string        `json:"wanted"`
	PollIntervalSeconds int64           `json:"poll_interval_seconds"`
	PublicKey           string          `json:"public_key"`
	IndexHash           string          `json:"index_hash"`
	DeletionOrders      json.RawMessage `json:"deletion_orders"`
}

func postPollRaw(t *testing.T, baseURL string, body []byte, contentType string) (int, http.Header, []byte) {
	t.Helper()
	request, err := http.NewRequest(http.MethodPost, baseURL+"/poll", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("create poll request: %v", err)
	}
	request.Header.Set("Content-Type", contentType)
	client := &http.Client{Timeout: 5 * time.Second}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("POST /poll: %v", err)
	}
	defer response.Body.Close()
	responseBody, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read poll response: %v", err)
	}
	return response.StatusCode, response.Header, responseBody
}

func pollPayload(t *testing.T, payload pollTestRequest) []byte {
	t.Helper()
	if payload.Datasets == nil {
		payload.Datasets = []pollTestReport{}
	}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal poll payload: %v", err)
	}
	return body
}

func postPoll(t *testing.T, baseURL string, payload pollTestRequest) (http.Header, pollTestResponse) {
	t.Helper()
	status, headers, body := postPollRaw(t, baseURL, pollPayload(t, payload), "application/json")
	if status != http.StatusOK {
		t.Fatalf("poll status = %d, want %d: %s", status, http.StatusOK, body)
	}
	var response pollTestResponse
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatalf("decode poll response: %v", err)
	}
	return headers, response
}

func expectedWantedHashes(datasets []catalogue.Dataset) []string {
	hashes := make([]string, 0, len(datasets))
	for _, dataset := range datasets {
		hashes = append(hashes, dataset.InfoHash)
	}
	sort.Strings(hashes)
	return hashes
}

func expectedPollIndexHash(datasets []catalogue.Dataset) string {
	ordered := append([]catalogue.Dataset(nil), datasets...)
	sort.Slice(ordered, func(left, right int) bool {
		return ordered[left].InfoHash < ordered[right].InfoHash
	})
	var index strings.Builder
	for _, dataset := range ordered {
		fmt.Fprintf(&index, "%s %s\n", dataset.InfoHash, dataset.Name)
	}
	sum := sha256.Sum256([]byte(index.String()))
	return hex.EncodeToString(sum[:])
}

func tokenHash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func TestPollRegistersProviderProtectsTokenAndReturnsState(t *testing.T) {
	options, result, _ := newIngestedServer(t, 1, "a.txt", "b.txt")
	options.PollInterval = 90 * time.Second
	datasets := result.Datasets
	if len(datasets) != 2 {
		t.Fatalf("datasets = %+v, want 2", datasets)
	}
	baseURL := startServer(t, options)
	token := "provider-secret-token"
	allocated := datasets[0].SizeBytes + datasets[1].SizeBytes + 10

	headers, response := postPoll(t, baseURL, pollTestRequest{
		Token:          token,
		AllocatedBytes: allocated,
		Port:           6881,
	})
	if headers.Get("Content-Type") != "application/json" {
		t.Fatalf("content type = %q, want application/json", headers.Get("Content-Type"))
	}
	if headers.Get("Cache-Control") != "no-store" {
		t.Fatalf("cache control = %q, want no-store", headers.Get("Cache-Control"))
	}
	expectedWanted := expectedWantedHashes(datasets)
	if len(response.Wanted) != len(expectedWanted) {
		t.Fatalf("wanted = %v, want %v", response.Wanted, expectedWanted)
	}
	for index := range expectedWanted {
		if response.Wanted[index] != expectedWanted[index] {
			t.Fatalf("wanted = %v, want %v", response.Wanted, expectedWanted)
		}
	}
	if response.PollIntervalSeconds != 90 {
		t.Fatalf("poll interval = %d, want 90", response.PollIntervalSeconds)
	}
	if response.PublicKey != operator.EncodePublicKey(options.PublicKey) {
		t.Fatalf("public key = %q, want %q", response.PublicKey, operator.EncodePublicKey(options.PublicKey))
	}
	if response.IndexHash != expectedPollIndexHash(datasets) {
		t.Fatalf("index hash = %q, want %q", response.IndexHash, expectedPollIndexHash(datasets))
	}
	if string(response.DeletionOrders) != "[]" {
		t.Fatalf("deletion orders = %s, want []", response.DeletionOrders)
	}

	secondPort := 7000
	secondAllocated := allocated - 1
	_, response = postPoll(t, baseURL, pollTestRequest{
		Token:          token,
		AllocatedBytes: secondAllocated,
		Port:           secondPort,
		Datasets: []pollTestReport{{
			InfoHash:        datasets[0].InfoHash,
			DownloadedBytes: 42,
			Wanted:          false,
		}},
	})
	if len(response.Wanted) != len(expectedWanted) {
		t.Fatalf("second wanted = %v, want %v", response.Wanted, expectedWanted)
	}

	db, err := sql.Open("sqlite", options.CataloguePath)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	defer db.Close()
	var providerCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM providers`).Scan(&providerCount); err != nil {
		t.Fatalf("count providers: %v", err)
	}
	if providerCount != 1 {
		t.Fatalf("provider count = %d, want 1", providerCount)
	}
	expectedHash := tokenHash(token)
	var storedHash, address string
	var port int
	var storedAllocated int64
	if err := db.QueryRow(`SELECT token_hash, address, port, allocated_bytes FROM providers`).
		Scan(&storedHash, &address, &port, &storedAllocated); err != nil {
		t.Fatalf("read provider: %v", err)
	}
	if storedHash != expectedHash {
		t.Fatalf("token hash = %q, want %q", storedHash, expectedHash)
	}
	if storedHash == token {
		t.Fatal("provider token stored without hashing")
	}
	var rawMatches int
	if err := db.QueryRow(`SELECT COUNT(*) FROM providers WHERE token_hash = ?`, token).Scan(&rawMatches); err != nil {
		t.Fatalf("query raw token: %v", err)
	}
	if rawMatches != 0 {
		t.Fatal("raw provider token found in database")
	}
	if address != "127.0.0.1" || port != secondPort || storedAllocated != secondAllocated {
		t.Fatalf("stored provider = address %q port %d allocated %d", address, port, storedAllocated)
	}
	var downloaded int64
	var storedWanted int
	if err := db.QueryRow(`SELECT downloaded_bytes, wanted FROM provider_datasets`).Scan(&downloaded, &storedWanted); err != nil {
		t.Fatalf("read provider report: %v", err)
	}
	if downloaded != 42 || storedWanted != 0 {
		t.Fatalf("stored report = downloaded %d wanted %d, want 42 and 0", downloaded, storedWanted)
	}
}

func TestPollRespectsReducedQuotaAndKeepsStickyAssignments(t *testing.T) {
	options, result, _ := newIngestedServer(t, 1, "a.txt", "b.txt", "c.txt")
	datasets := result.Datasets
	if len(datasets) != 3 {
		t.Fatalf("datasets = %+v, want 3", datasets)
	}
	if datasets[0].SizeBytes != datasets[1].SizeBytes || datasets[1].SizeBytes != datasets[2].SizeBytes {
		t.Fatalf("dataset sizes differ: %d %d %d", datasets[0].SizeBytes, datasets[1].SizeBytes, datasets[2].SizeBytes)
	}
	baseURL := startServer(t, options)
	token := "quota-token"
	datasetSize := datasets[0].SizeBytes

	_, response := postPoll(t, baseURL, pollTestRequest{
		Token:          token,
		AllocatedBytes: 3 * datasetSize,
		Port:           6881,
	})
	if len(response.Wanted) != 3 {
		t.Fatalf("initial wanted = %v, want 3 datasets", response.Wanted)
	}

	_, response = postPoll(t, baseURL, pollTestRequest{
		Token:          token,
		AllocatedBytes: datasetSize,
		Port:           6881,
	})
	if len(response.Wanted) != 1 || response.Wanted[0] != datasets[0].InfoHash {
		t.Fatalf("reduced wanted = %v, want [%s]", response.Wanted, datasets[0].InfoHash)
	}

	_, response = postPoll(t, baseURL, pollTestRequest{
		Token:          token,
		AllocatedBytes: datasetSize,
		Port:           6881,
	})
	if len(response.Wanted) != 1 || response.Wanted[0] != datasets[0].InfoHash {
		t.Fatalf("sticky wanted = %v, want [%s]", response.Wanted, datasets[0].InfoHash)
	}
}

func TestPollBudgetsMetadataForUsableSubsetRepeatedPollsAndLegacyClients(t *testing.T) {
	options, result, _ := newIngestedServer(t, 1, "a.txt", "b.txt", "c.txt", "d.txt", "e.txt", "f.txt")
	options.RandomIntN = skipAssignmentRandom
	datasets := result.Datasets
	if len(datasets) != 6 {
		t.Fatalf("datasets = %+v, want 6", datasets)
	}
	var totalData int64
	var maxTorrentSize int64
	for _, dataset := range datasets {
		totalData += dataset.SizeBytes
		info, err := os.Stat(filepath.Join(options.TorrentDir, dataset.Name+".torrent"))
		if err != nil {
			t.Fatalf("stat torrent %s: %v", dataset.Name, err)
		}
		if info.Size() > maxTorrentSize {
			maxTorrentSize = info.Size()
		}
	}
	baseURL := startServer(t, options)
	indexResponse, err := http.Get(baseURL + "/index")
	if err != nil {
		t.Fatalf("GET /index: %v", err)
	}
	indexData, err := io.ReadAll(indexResponse.Body)
	indexResponse.Body.Close()
	if err != nil {
		t.Fatalf("read index: %v", err)
	}
	indexBytes := int64(len(indexData))
	const fixedOverheadEstimate = int64(512 + 2*65)
	// Room for two datasets with the server's fixed and staged-index overhead, but not three.
	subsetBudget := fixedOverheadEstimate + 2*indexBytes + 2*(maxTorrentSize+250)
	tinyBudget := fixedOverheadEstimate + maxTorrentSize + 250

	_, response := postPoll(t, baseURL, pollTestRequest{
		Token:          "metadata-budget-token",
		AllocatedBytes: totalData,
		MetadataBytes:  &subsetBudget,
		Port:           6881,
	})
	if len(response.Wanted) == 0 || len(response.Wanted) >= len(datasets) {
		t.Fatalf("metadata-budget wanted = %v, want a nonempty proper subset", response.Wanted)
	}
	activeHashes := make(map[string]struct{}, len(datasets))
	for _, dataset := range datasets {
		activeHashes[dataset.InfoHash] = struct{}{}
	}
	reports := make([]pollTestReport, 0, len(response.Wanted))
	for _, infoHash := range response.Wanted {
		if _, active := activeHashes[infoHash]; !active {
			t.Fatalf("metadata-budget wanted unknown dataset %q", infoHash)
		}
		reports = append(reports, pollTestReport{InfoHash: infoHash, DownloadedBytes: 0, Wanted: true})
	}
	_, repeated := postPoll(t, baseURL, pollTestRequest{
		Token:          "metadata-budget-token",
		AllocatedBytes: totalData,
		MetadataBytes:  &subsetBudget,
		Port:           6881,
		Datasets:       reports,
	})
	if len(repeated.Wanted) != len(response.Wanted) {
		t.Fatalf("repeated metadata-budget wanted = %v, want %v", repeated.Wanted, response.Wanted)
	}
	for index := range response.Wanted {
		if repeated.Wanted[index] != response.Wanted[index] {
			t.Fatalf("repeated metadata-budget wanted = %v, want %v", repeated.Wanted, response.Wanted)
		}
	}

	_, empty := postPoll(t, baseURL, pollTestRequest{
		Token:          "tiny-metadata-token",
		AllocatedBytes: totalData,
		MetadataBytes:  &tinyBudget,
		Port:           6881,
	})
	if len(empty.Wanted) != 0 {
		t.Fatalf("tiny metadata budget wanted = %v, want empty because the full index does not fit", empty.Wanted)
	}

	_, legacy := postPoll(t, baseURL, pollTestRequest{
		Token:          "legacy-token",
		AllocatedBytes: totalData,
		Port:           6881,
	})
	if len(legacy.Wanted) != len(datasets) {
		t.Fatalf("legacy wanted = %v, want all %d datasets", legacy.Wanted, len(datasets))
	}
}

func TestPollAccountsCurrentIndexOnRepeatPoll(t *testing.T) {
	fileNames := make([]string, 40)
	for index := range fileNames {
		fileNames[index] = fmt.Sprintf("f%02d.txt", index)
	}
	options, result, _ := newIngestedServer(t, 1, fileNames...)
	options.RandomIntN = skipAssignmentRandom
	datasets := result.Datasets
	if len(datasets) != 40 {
		t.Fatalf("datasets = %d, want 40", len(datasets))
	}
	var totalData int64
	for _, dataset := range datasets {
		totalData += dataset.SizeBytes
	}
	baseURL := startServer(t, options)
	indexResponse, err := http.Get(baseURL + "/index")
	if err != nil {
		t.Fatalf("GET /index: %v", err)
	}
	indexData, err := io.ReadAll(indexResponse.Body)
	indexResponse.Body.Close()
	if err != nil {
		t.Fatalf("read index: %v", err)
	}
	if len(indexData) < 2000 || len(indexData) > 2300 {
		t.Fatalf("index = %d bytes, want about 2.1 KiB", len(indexData))
	}
	const metadataBudgetBytes int64 = 4096

	_, first := postPoll(t, baseURL, pollTestRequest{
		Token:          "repeat-index-token",
		AllocatedBytes: totalData,
		MetadataBytes:  metadataBudgetPtr(metadataBudgetBytes),
		Port:           6881,
	})
	if len(first.Wanted) != 0 {
		t.Fatalf("first wanted = %v, want empty until the client has the current index", first.Wanted)
	}
	_, repeated := postPoll(t, baseURL, pollTestRequest{
		Token:          "repeat-index-token",
		AllocatedBytes: totalData,
		MetadataBytes:  metadataBudgetPtr(metadataBudgetBytes),
		Port:           6881,
	})
	if len(repeated.Wanted) != 0 {
		t.Fatalf("omitted index hash wanted = %v, want empty with staging cost", repeated.Wanted)
	}

	_, reportedIndex := postPoll(t, baseURL, pollTestRequest{
		Token:          "reported-index-token",
		AllocatedBytes: totalData,
		MetadataBytes:  metadataBudgetPtr(metadataBudgetBytes),
		IndexHash:      &first.IndexHash,
		Port:           6881,
	})
	if len(reportedIndex.Wanted) == 0 || len(reportedIndex.Wanted) >= len(datasets) {
		t.Fatalf("reported-index wanted = %v, want a nonempty proper subset", reportedIndex.Wanted)
	}
}

func metadataBudgetPtr(value int64) *int64 {
	return &value
}

func TestPollIgnoresStaleProviderAssignmentsInFill(t *testing.T) {
	options, _, _ := newIngestedServer(t, 1, "a.txt", "b.txt")
	options.RandomIntN = func(limit int) int {
		if limit == 10 {
			return 1 // Skip the one-in-ten random pick so rarest-first is deterministic.
		}
		return 0
	}
	ctx := context.Background()
	store, err := catalogue.Open(options.CataloguePath)
	if err != nil {
		t.Fatalf("open catalogue: %v", err)
	}
	active, err := store.ActiveDatasets(ctx)
	if err != nil {
		store.Close()
		t.Fatalf("active datasets: %v", err)
	}
	if len(active) != 2 {
		store.Close()
		t.Fatalf("active datasets = %d, want 2", len(active))
	}
	now := time.Now().UTC().Unix()
	if _, err := store.ProcessPoll(ctx, catalogue.ProviderPollParams{
		TokenHash:      tokenHash("stale-provider"),
		Address:        "192.0.2.10",
		Port:           6881,
		AllocatedBytes: active[0].SizeBytes + active[1].SizeBytes,
		Now:            now - 86400 - 60,
		LiveSince:      now - 2*86400,
	}, func(catalogue.ProviderPollState) ([]int64, error) {
		return []int64{active[0].ID, active[1].ID}, nil
	}); err != nil {
		store.Close()
		t.Fatalf("create stale provider: %v", err)
	}
	if _, err := store.ProcessPoll(ctx, catalogue.ProviderPollParams{
		TokenHash:      tokenHash("live-provider"),
		Address:        "192.0.2.11",
		Port:           6881,
		AllocatedBytes: active[0].SizeBytes,
		Now:            now,
		LiveSince:      now - 86400,
	}, func(catalogue.ProviderPollState) ([]int64, error) {
		return []int64{active[0].ID}, nil
	}); err != nil {
		store.Close()
		t.Fatalf("create live provider: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close catalogue: %v", err)
	}

	baseURL := startServer(t, options)
	_, response := postPoll(t, baseURL, pollTestRequest{
		Token:          "new-provider",
		AllocatedBytes: active[0].SizeBytes,
		Port:           6881,
	})
	if len(response.Wanted) != 1 || response.Wanted[0] != active[1].InfoHash {
		t.Fatalf("wanted = %v, want [%s]", response.Wanted, active[1].InfoHash)
	}
}

func TestPollRejectsMissingOrNullFieldsWithoutMutation(t *testing.T) {
	options, result, _ := newIngestedServer(t, 10, "a.txt")
	dataset := result.Datasets[0]
	baseURL := startServer(t, options)
	token := "stateful-token"
	_, response := postPoll(t, baseURL, pollTestRequest{
		Token:          token,
		AllocatedBytes: dataset.SizeBytes,
		Port:           6881,
		Datasets: []pollTestReport{{
			InfoHash:        dataset.InfoHash,
			DownloadedBytes: 1,
			Wanted:          false,
		}},
	})
	if len(response.Wanted) != 1 {
		t.Fatalf("initial wanted = %v, want one dataset", response.Wanted)
	}

	db, err := sql.Open("sqlite", options.CataloguePath)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`UPDATE providers SET last_poll_at = 1, allocated_bytes = 12345, port = 9999, address = '192.0.2.99'`); err != nil {
		t.Fatalf("set provider sentinel: %v", err)
	}
	if _, err := db.Exec(`UPDATE provider_datasets SET downloaded_bytes = 7, wanted = 0, reported_at = 1`); err != nil {
		t.Fatalf("set report sentinel: %v", err)
	}

	datasetJSON := fmt.Sprintf(`{"info_hash":%q,"downloaded_bytes":2,"wanted":true}`, dataset.InfoHash)
	cases := []struct {
		name string
		body string
	}{
		{name: "omitted token", body: fmt.Sprintf(`{"allocated_bytes":999,"port":7777,"datasets":[%s]}`, datasetJSON)},
		{name: "null token", body: fmt.Sprintf(`{"token":null,"allocated_bytes":999,"port":7777,"datasets":[%s]}`, datasetJSON)},
		{name: "omitted allocation", body: fmt.Sprintf(`{"token":%q,"port":7777,"datasets":[%s]}`, token, datasetJSON)},
		{name: "null allocation", body: fmt.Sprintf(`{"token":%q,"allocated_bytes":null,"port":7777,"datasets":[%s]}`, token, datasetJSON)},
		{name: "omitted port", body: fmt.Sprintf(`{"token":%q,"allocated_bytes":999,"datasets":[%s]}`, token, datasetJSON)},
		{name: "null port", body: fmt.Sprintf(`{"token":%q,"allocated_bytes":999,"port":null,"datasets":[%s]}`, token, datasetJSON)},
		{name: "omitted datasets", body: fmt.Sprintf(`{"token":%q,"allocated_bytes":999,"port":7777}`, token)},
		{name: "null datasets", body: fmt.Sprintf(`{"token":%q,"allocated_bytes":999,"port":7777,"datasets":null}`, token)},
		{name: "null metadata bytes", body: fmt.Sprintf(`{"token":%q,"allocated_bytes":999,"metadata_bytes":null,"port":7777,"datasets":[%s]}`, token, datasetJSON)},
		{name: "negative metadata bytes", body: fmt.Sprintf(`{"token":%q,"allocated_bytes":999,"metadata_bytes":-1,"port":7777,"datasets":[%s]}`, token, datasetJSON)},
		{name: "null index hash", body: fmt.Sprintf(`{"token":%q,"allocated_bytes":999,"metadata_bytes":1000,"index_hash":null,"port":7777,"datasets":[%s]}`, token, datasetJSON)},
		{name: "invalid index hash", body: fmt.Sprintf(`{"token":%q,"allocated_bytes":999,"metadata_bytes":1000,"index_hash":"bad","port":7777,"datasets":[%s]}`, token, datasetJSON)},
		{name: "omitted info hash", body: fmt.Sprintf(`{"token":%q,"allocated_bytes":999,"port":7777,"datasets":[{"downloaded_bytes":2,"wanted":true}]}`, token)},
		{name: "null info hash", body: fmt.Sprintf(`{"token":%q,"allocated_bytes":999,"port":7777,"datasets":[{"info_hash":null,"downloaded_bytes":2,"wanted":true}]}`, token)},
		{name: "omitted downloaded bytes", body: fmt.Sprintf(`{"token":%q,"allocated_bytes":999,"port":7777,"datasets":[{"info_hash":%q,"wanted":true}]}`, token, dataset.InfoHash)},
		{name: "null downloaded bytes", body: fmt.Sprintf(`{"token":%q,"allocated_bytes":999,"port":7777,"datasets":[{"info_hash":%q,"downloaded_bytes":null,"wanted":true}]}`, token, dataset.InfoHash)},
		{name: "omitted wanted", body: fmt.Sprintf(`{"token":%q,"allocated_bytes":999,"port":7777,"datasets":[{"info_hash":%q,"downloaded_bytes":2}]}`, token, dataset.InfoHash)},
		{name: "null wanted", body: fmt.Sprintf(`{"token":%q,"allocated_bytes":999,"port":7777,"datasets":[{"info_hash":%q,"downloaded_bytes":2,"wanted":null}]}`, token, dataset.InfoHash)},
		{name: "null dataset entry", body: fmt.Sprintf(`{"token":%q,"allocated_bytes":999,"port":7777,"datasets":[null]}`, token)},
		{name: "new token missing allocation", body: fmt.Sprintf(`{"token":"new-invalid-token","port":7777,"datasets":[]}`)},
	}
	for _, testCase := range cases {
		status, _, body := postPollRaw(t, baseURL, []byte(testCase.body), "application/json")
		if status != http.StatusBadRequest {
			t.Fatalf("%s status = %d, want %d: %s", testCase.name, status, http.StatusBadRequest, body)
		}
	}

	var providerCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM providers`).Scan(&providerCount); err != nil {
		t.Fatalf("count providers: %v", err)
	}
	if providerCount != 1 {
		t.Fatalf("provider count = %d, want 1", providerCount)
	}
	var storedHash, address string
	var lastPoll, allocated int64
	var port int
	if err := db.QueryRow(`SELECT token_hash, address, port, allocated_bytes, last_poll_at FROM providers`).
		Scan(&storedHash, &address, &port, &allocated, &lastPoll); err != nil {
		t.Fatalf("read provider: %v", err)
	}
	if storedHash != tokenHash(token) || address != "192.0.2.99" || port != 9999 || allocated != 12345 || lastPoll != 1 {
		t.Fatalf("provider mutated: hash %q address %q port %d allocated %d last poll %d", storedHash, address, port, allocated, lastPoll)
	}
	var downloaded, reportedAt int64
	var wanted int
	if err := db.QueryRow(`SELECT downloaded_bytes, wanted, reported_at FROM provider_datasets`).
		Scan(&downloaded, &wanted, &reportedAt); err != nil {
		t.Fatalf("read report: %v", err)
	}
	if downloaded != 7 || wanted != 0 || reportedAt != 1 {
		t.Fatalf("report mutated: downloaded %d wanted %d reported %d", downloaded, wanted, reportedAt)
	}
}

func TestPollRejectsInvalidRequests(t *testing.T) {
	options, result, _ := newIngestedServer(t, 1, "a.txt")
	datasets := result.Datasets
	if len(datasets) != 1 {
		t.Fatalf("datasets = %+v, want 1", datasets)
	}
	baseURL := startServer(t, options)

	client := &http.Client{Timeout: 5 * time.Second}
	getResponse, err := client.Get(baseURL + "/poll")
	if err != nil {
		t.Fatalf("GET /poll: %v", err)
	}
	getResponse.Body.Close()
	if getResponse.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET /poll status = %d, want %d", getResponse.StatusCode, http.StatusMethodNotAllowed)
	}

	basePayload := pollTestRequest{
		Token:          "valid-token",
		AllocatedBytes: datasets[0].SizeBytes,
		Port:           6881,
	}
	cases := []struct {
		name        string
		body        []byte
		contentType string
		wantStatus  int
	}{
		{
			name:        "wrong content type",
			body:        pollPayload(t, basePayload),
			contentType: "text/plain",
			wantStatus:  http.StatusUnsupportedMediaType,
		},
		{name: "malformed JSON", body: []byte("{"), contentType: "application/json", wantStatus: http.StatusBadRequest},
		{
			name:        "unknown field",
			body:        []byte(`{"token":"t","allocated_bytes":1,"port":1,"datasets":[],"extra":1}`),
			contentType: "application/json",
			wantStatus:  http.StatusBadRequest,
		},
		{
			name:        "trailing JSON",
			body:        []byte(`{"token":"t","allocated_bytes":1,"port":1,"datasets":[]}{}`),
			contentType: "application/json",
			wantStatus:  http.StatusBadRequest,
		},
		{
			name:        "empty token",
			body:        pollPayload(t, pollTestRequest{Token: "", AllocatedBytes: 0, Port: 6881}),
			contentType: "application/json",
			wantStatus:  http.StatusBadRequest,
		},
		{
			name:        "long token",
			body:        pollPayload(t, pollTestRequest{Token: strings.Repeat("a", 513), AllocatedBytes: 0, Port: 6881}),
			contentType: "application/json",
			wantStatus:  http.StatusBadRequest,
		},
		{
			name:        "negative allocation",
			body:        pollPayload(t, pollTestRequest{Token: "t", AllocatedBytes: -1, Port: 6881}),
			contentType: "application/json",
			wantStatus:  http.StatusBadRequest,
		},
		{
			name:        "zero port",
			body:        pollPayload(t, pollTestRequest{Token: "t", AllocatedBytes: 0, Port: 0}),
			contentType: "application/json",
			wantStatus:  http.StatusBadRequest,
		},
		{
			name:        "large port",
			body:        pollPayload(t, pollTestRequest{Token: "t", AllocatedBytes: 0, Port: 65536}),
			contentType: "application/json",
			wantStatus:  http.StatusBadRequest,
		},
		{
			name: "invalid hash",
			body: pollPayload(t, pollTestRequest{Token: "t", AllocatedBytes: 0, Port: 6881, Datasets: []pollTestReport{{
				InfoHash: "not-a-hash",
			}}}),
			contentType: "application/json",
			wantStatus:  http.StatusBadRequest,
		},
		{
			name: "unknown hash",
			body: pollPayload(t, pollTestRequest{Token: "t", AllocatedBytes: 0, Port: 6881, Datasets: []pollTestReport{{
				InfoHash: strings.Repeat("0", 40),
			}}}),
			contentType: "application/json",
			wantStatus:  http.StatusBadRequest,
		},
		{
			name: "duplicate report",
			body: pollPayload(t, pollTestRequest{Token: "t", AllocatedBytes: 0, Port: 6881, Datasets: []pollTestReport{
				{InfoHash: datasets[0].InfoHash},
				{InfoHash: datasets[0].InfoHash},
			}}),
			contentType: "application/json",
			wantStatus:  http.StatusBadRequest,
		},
		{
			name: "negative progress",
			body: pollPayload(t, pollTestRequest{Token: "t", AllocatedBytes: 0, Port: 6881, Datasets: []pollTestReport{{
				InfoHash:        datasets[0].InfoHash,
				DownloadedBytes: -1,
			}}}),
			contentType: "application/json",
			wantStatus:  http.StatusBadRequest,
		},
		{
			name: "progress past size",
			body: pollPayload(t, pollTestRequest{Token: "t", AllocatedBytes: 0, Port: 6881, Datasets: []pollTestReport{{
				InfoHash:        datasets[0].InfoHash,
				DownloadedBytes: datasets[0].SizeBytes + 1,
			}}}),
			contentType: "application/json",
			wantStatus:  http.StatusBadRequest,
		},
		{
			name:        "oversized body",
			body:        []byte(`{"token":"` + strings.Repeat("a", 4<<20) + `"}`),
			contentType: "application/json",
			wantStatus:  http.StatusRequestEntityTooLarge,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			status, _, body := postPollRaw(t, baseURL, testCase.body, testCase.contentType)
			if status != testCase.wantStatus {
				t.Fatalf("status = %d, want %d: %s", status, testCase.wantStatus, body)
			}
		})
	}

	db, err := sql.Open("sqlite", options.CataloguePath)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	defer db.Close()
	var providerCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM providers`).Scan(&providerCount); err != nil {
		t.Fatalf("count providers: %v", err)
	}
	if providerCount != 0 {
		t.Fatalf("providers after invalid requests = %d, want 0", providerCount)
	}

	status, _, body := postPollRaw(t, baseURL, pollPayload(t, basePayload), "application/json; charset=utf-8")
	if status != http.StatusOK {
		t.Fatalf("valid poll with charset status = %d, want %d: %s", status, http.StatusOK, body)
	}
}
