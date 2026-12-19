package client

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	mathrand "math/rand/v2"
	"mime"
	"net"
	"net/http"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	"golang.org/x/sys/unix"

	"github.com/skorokithakis/elephant/internal/operator"
)

const (
	maxPollResponseBytes   = 4 << 20
	maxPollIntervalSeconds = 7 * 24 * 60 * 60
	defaultRequestTimeout  = 30 * time.Second
	retryDelay             = 30 * time.Second
	jitterPermille         = 250
)

// DatasetReport is one locally stored dataset included in a full-state poll.
type DatasetReport struct {
	InfoHash        string
	DownloadedBytes int64
	Wanted          bool
}

// PollResult is the validated state returned by one poll.
type PollResult struct {
	Wanted       []string
	PollInterval time.Duration
	IndexHash    string
}

// PollOptions controls polling, including test injection points.
type PollOptions struct {
	RootCAs *x509.CertPool
	// Port overrides the peer port taken from the server's listen_address.
	Port   int
	Report func() ([]DatasetReport, error)
	// HandleResult applies a validated poll result after metadata is persisted.
	HandleResult func(context.Context, PollResult) error
	Sleep        func(context.Context, time.Duration) error
	RandomIntN   func(int) int
	// RequestTimeout bounds each HTTP request; zero uses 30 seconds.
	RequestTimeout time.Duration

	store *datasetStore
	evict func(context.Context, []string) error
}

// Poller polls one server and validates its metadata before persisting it.
type Poller struct {
	server         ServerConfig
	storage        *Storage
	httpClient     *http.Client
	port           int
	report         func() ([]DatasetReport, error)
	handleResult   func(context.Context, PollResult) error
	sleep          func(context.Context, time.Duration) error
	randomIntN     func(int) int
	requestTimeout time.Duration
	store          *datasetStore
	evict          func(context.Context, []string) error
	mutex          sync.Mutex
	trustedKey     ed25519.PublicKey
	hasTrustedKey  bool
}

type pollRequest struct {
	Token          string                `json:"token"`
	AllocatedBytes int64                 `json:"allocated_bytes"`
	MetadataBytes  int64                 `json:"metadata_bytes"`
	IndexHash      string                `json:"index_hash"`
	Port           int                   `json:"port"`
	Datasets       []pollReportedDataset `json:"datasets"`
}

type pollReportedDataset struct {
	InfoHash        string `json:"info_hash"`
	DownloadedBytes int64  `json:"downloaded_bytes"`
	Wanted          bool   `json:"wanted"`
}

type rawPollResponse struct {
	Wanted              *[]string           `json:"wanted"`
	PollIntervalSeconds *int64              `json:"poll_interval_seconds"`
	PublicKey           *string             `json:"public_key"`
	IndexHash           *string             `json:"index_hash"`
	DeletionOrders      *[]rawDeletionOrder `json:"deletion_orders"`
}

type rawDeletionOrder struct {
	InfoHash  *string `json:"info_hash"`
	Signature *string `json:"signature"`
}

type validatedPollResponse struct {
	wanted         []string
	interval       time.Duration
	publicKey      ed25519.PublicKey
	indexHash      string
	deletionOrders int
}

// NewPoller creates a poller for one server using its opened storage directory.
func NewPoller(server ServerConfig, storage *Storage, options PollOptions) (*Poller, error) {
	if storage == nil {
		return nil, errors.New("storage is required")
	}
	serverURL, err := canonicalServerURL(server.URL)
	if err != nil {
		return nil, err
	}
	if storage.serverURL != serverURL {
		return nil, fmt.Errorf("storage directory %s belongs to server %s, not %s", storage.root, storage.serverURL, serverURL)
	}
	port, err := pollerPort(server, options.Port)
	if err != nil {
		return nil, err
	}
	requestTimeout := options.RequestTimeout
	if requestTimeout <= 0 {
		requestTimeout = defaultRequestTimeout
	}
	rootCAs := options.RootCAs
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    rootCAs,
	}
	httpClient := &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return errors.New("server redirects are not allowed")
		},
	}
	sleep := options.Sleep
	if sleep == nil {
		sleep = sleepContext
	}
	randomIntN := options.RandomIntN
	if randomIntN == nil {
		randomIntN = mathrand.IntN
	}
	report := options.Report
	if report == nil {
		report = func() ([]DatasetReport, error) { return nil, nil }
	}
	store := options.store
	if store == nil {
		store, err = newDatasetStoreWithStorage(storage, server.AllocatedBytes)
		if err != nil {
			transport.CloseIdleConnections()
			return nil, err
		}
	}
	if store.root != storage.root {
		transport.CloseIdleConnections()
		return nil, errors.New("dataset state belongs to a different storage directory")
	}
	evict := options.evict
	if evict == nil {
		evict = func(_ context.Context, infoHashes []string) error {
			var evictErrors []error
			for _, infoHash := range infoHashes {
				evictErrors = append(evictErrors, store.fs.removeOwnedDatasetDirectory(infoHash))
			}
			return errors.Join(evictErrors...)
		}
	}
	poller := &Poller{
		server:         server,
		storage:        storage,
		httpClient:     httpClient,
		port:           port,
		report:         report,
		handleResult:   options.HandleResult,
		sleep:          sleep,
		randomIntN:     randomIntN,
		requestTimeout: requestTimeout,
		store:          store,
		evict:          evict,
	}
	if server.PublicKey != nil {
		if len(server.PublicKey) != ed25519.PublicKeySize {
			transport.CloseIdleConnections()
			return nil, errors.New("operator public key is not an Ed25519 public key")
		}
		if err := store.fs.writeOperatorKey(server.PublicKey); err != nil {
			transport.CloseIdleConnections()
			return nil, err
		}
		poller.trustedKey = append(ed25519.PublicKey(nil), server.PublicKey...)
		poller.hasTrustedKey = true
	} else {
		publicKey, found, err := store.fs.readOperatorKey()
		if err != nil {
			transport.CloseIdleConnections()
			return nil, err
		}
		if found {
			poller.trustedKey = publicKey
			poller.hasTrustedKey = true
		}
	}
	return poller, nil
}

func pollerPort(server ServerConfig, override int) (int, error) {
	if override != 0 {
		if override < 1 || override > 65535 {
			return 0, errors.New("peer port is out of range")
		}
		return override, nil
	}
	_, portString, err := net.SplitHostPort(server.ListenAddress)
	if err != nil {
		return 0, fmt.Errorf("parse listen_address %q: %w", server.ListenAddress, err)
	}
	port, err := strconv.Atoi(portString)
	if err != nil || port < 1 || port > 65535 {
		return 0, fmt.Errorf("peer listen port %q is not available", portString)
	}
	return port, nil
}

// Close releases idle HTTP connections owned by the poller.
func (p *Poller) Close() {
	p.httpClient.CloseIdleConnections()
}

// PollOnce sends one full-state poll and validates its metadata before persisting anything.
func (p *Poller) PollOnce(ctx context.Context) (PollResult, error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	reports, err := p.buildReports()
	if err != nil {
		return PollResult{}, err
	}
	localIndex, localDatasets, localIndexHash, err := p.store.fs.readLocalIndex()
	if err != nil {
		return PollResult{}, fmt.Errorf("read local index: %w", err)
	}
	requestBody, err := json.Marshal(pollRequest{
		Token:          p.storage.Token(),
		AllocatedBytes: p.store.datasetBudget(),
		MetadataBytes:  p.store.allowance(),
		IndexHash:      localIndexHash,
		Port:           p.port,
		Datasets:       reports,
	})
	if err != nil {
		return PollResult{}, fmt.Errorf("encode poll request: %w", err)
	}
	responseBody, err := p.request(ctx, http.MethodPost, "/poll", "application/json", requestBody, maxPollResponseBytes)
	if err != nil {
		return PollResult{}, err
	}
	response, err := decodePollResponse(responseBody)
	if err != nil {
		return PollResult{}, err
	}
	if p.hasTrustedKey && !bytes.Equal(response.publicKey, p.trustedKey) {
		return PollResult{}, errors.New("server operator key does not match the trusted key")
	}

	indexData := localIndex
	datasets := localDatasets
	indexFetched := false
	if localIndexHash != response.indexHash {
		indexData, err = p.request(ctx, http.MethodGet, "/index", "", nil, maxIndexBytes)
		if err != nil {
			return PollResult{}, fmt.Errorf("fetch index: %w", err)
		}
		if indexSHA256(indexData) != response.indexHash {
			return PollResult{}, errors.New("index hash does not match the poll response")
		}
		datasets, err = parseIndex(indexData)
		if err != nil {
			return PollResult{}, fmt.Errorf("invalid index: %w", err)
		}
		indexFetched = true
	}
	if datasets == nil {
		return PollResult{}, errors.New("index is unavailable")
	}
	for _, infoHash := range response.wanted {
		if _, found := datasets[infoHash]; !found {
			return PollResult{}, fmt.Errorf("wanted dataset %s is not in the index", infoHash)
		}
	}

	newTorrents := make(map[string][]byte)
	newTorrentSizes := make(map[string]int64)
	wantedSizes := make(map[string]int64, len(response.wanted))
	wantedInfos := make(map[string]metainfo.Info, len(response.wanted))
	var pendingTorrentBytes int64
	allowance := p.store.allowance()
	for _, infoHash := range response.wanted {
		expectedName := datasets[infoHash]
		if data, found, err := p.store.fs.readRegularFileBounded(torrentRelativePath(infoHash), maxTorrentBytes); err == nil && found {
			if info, err := parseTorrentInfo(data, infoHash, expectedName); err == nil {
				wantedSizes[infoHash] = info.TotalLength()
				wantedInfos[infoHash] = info
				continue
			}
		}
		data, err := p.request(ctx, http.MethodGet, "/torrents/"+infoHash, "", nil, maxTorrentBytes)
		if err != nil {
			return PollResult{}, fmt.Errorf("fetch torrent %s: %w", infoHash, err)
		}
		info, err := parseTorrentInfo(data, infoHash, expectedName)
		if err != nil {
			return PollResult{}, fmt.Errorf("invalid torrent %s: %w", infoHash, err)
		}
		if pendingTorrentBytes > allowance-int64(len(data)) {
			return PollResult{}, errors.New("new torrent metadata exceeds metadata allowance")
		}
		pendingTorrentBytes += int64(len(data))
		wantedSizes[infoHash] = info.TotalLength()
		wantedInfos[infoHash] = info
		newTorrents[infoHash] = data
		newTorrentSizes[infoHash] = int64(len(data))
	}
	var staleTorrents map[string]struct{}
	if err := p.store.withDataLock(func() error {
		for _, infoHash := range response.wanted {
			info := wantedInfos[infoHash]
			var relativePaths []string
			for fileInfo := range info.UpvertedV1Files() {
				relativePath, err := validatedTorrentRelativePath(fileInfo.BestPath())
				if err != nil {
					return fmt.Errorf("invalid torrent file path for %s: %w", infoHash, err)
				}
				relativePaths = append(relativePaths, relativePath)
			}
			if err := validateDatasetNestedDestinations(p.store.fs, infoHash, relativePaths); err != nil {
				return err
			}
		}
		stale, err := p.store.fs.findStaleTorrents(response.wanted)
		if err != nil {
			return err
		}
		staleTorrents = stale
		staleHashes := make([]string, 0, len(staleTorrents))
		for infoHash := range staleTorrents {
			staleHashes = append(staleHashes, infoHash)
		}
		sort.Strings(staleHashes)
		for _, infoHash := range staleHashes {
			if _, err := p.store.fs.validateTorrentFileRemoval(infoHash); err != nil {
				return fmt.Errorf("validate stale torrent metadata %s: %w", infoHash, err)
			}
		}
		for _, infoHash := range staleHashes {
			if err := p.store.fs.removeTorrentFile(infoHash); err != nil {
				return fmt.Errorf("prune stale torrent metadata %s: %w", infoHash, err)
			}
		}
		return nil
	}); err != nil {
		return PollResult{}, err
	}
	var newKeyBytes int64
	if !p.hasTrustedKey {
		newKeyBytes = int64(len(operator.EncodePublicKey(response.publicKey)) + 1)
	}
	plan, err := p.store.PreparePoll(response.wanted, wantedSizes, pollMetadataChanges{
		indexData:       indexData,
		indexFetched:    indexFetched,
		newKeyBytes:     newKeyBytes,
		newTorrentSizes: newTorrentSizes,
		staleTorrents:   staleTorrents,
	})
	if err != nil {
		return PollResult{}, err
	}
	var stagedFiles []*stagedFile
	defer func() {
		for _, staged := range stagedFiles {
			staged.cleanup()
		}
	}()
	var stagedIndex *stagedFile
	if indexFetched {
		stagedIndex, err = p.store.fs.stageFileAtomic(IndexFileName, indexData, 0o644)
		if err != nil {
			return PollResult{}, fmt.Errorf("stage index: %w", err)
		}
		stagedFiles = append(stagedFiles, stagedIndex)
	}
	var stagedKey *stagedFile
	if !p.hasTrustedKey {
		stagedKey, err = p.store.fs.stageFileAtomic(
			OperatorKeyFileName,
			operatorKeyFileContent(response.publicKey),
			0o600,
		)
		if err != nil {
			return PollResult{}, fmt.Errorf("stage operator key: %w", err)
		}
		stagedFiles = append(stagedFiles, stagedKey)
	}
	var stagedState *stagedFile
	if plan.stateChanged {
		stagedState, err = p.store.stagePlan(plan)
		if err != nil {
			return PollResult{}, fmt.Errorf("stage state: %w", err)
		}
		if stagedState != nil {
			stagedFiles = append(stagedFiles, stagedState)
		}
	}
	var stagedTorrents []*stagedFile
	if len(newTorrents) > 0 {
		if err := p.store.fs.ensureDirectory(TorrentsDirName); err != nil {
			return PollResult{}, fmt.Errorf("create torrent metadata directory: %w", err)
		}
		hashes := make([]string, 0, len(newTorrents))
		for infoHash := range newTorrents {
			hashes = append(hashes, infoHash)
		}
		sort.Strings(hashes)
		for _, infoHash := range hashes {
			stagedTorrent, err := p.store.fs.stageFileAtomic(torrentRelativePath(infoHash), newTorrents[infoHash], 0o644)
			if err != nil {
				return PollResult{}, fmt.Errorf("stage torrent %s: %w", infoHash, err)
			}
			stagedTorrents = append(stagedTorrents, stagedTorrent)
			stagedFiles = append(stagedFiles, stagedTorrent)
		}
	}

	for infoHash := range plan.torrentDeletes {
		if _, err := p.store.fs.validateTorrentFileRemoval(infoHash); err != nil {
			return PollResult{}, fmt.Errorf("validate stale torrent metadata %s: %w", infoHash, err)
		}
	}
	if len(plan.evictions) > 0 {
		if err := p.evict(ctx, plan.evictions); err != nil {
			return PollResult{}, fmt.Errorf("evict marked datasets: %w", err)
		}
	}
	for infoHash := range plan.torrentDeletes {
		if err := p.store.fs.removeTorrentFile(infoHash); err != nil {
			return PollResult{}, fmt.Errorf("remove stale torrent metadata %s: %w", infoHash, err)
		}
	}
	if stagedKey != nil {
		if err := stagedKey.commit(); err != nil {
			return PollResult{}, fmt.Errorf("persist operator key: %w", err)
		}
		p.trustedKey = append(ed25519.PublicKey(nil), response.publicKey...)
		p.hasTrustedKey = true
	}
	for _, stagedTorrent := range stagedTorrents {
		if err := stagedTorrent.commit(); err != nil {
			return PollResult{}, fmt.Errorf("install torrent: %w", err)
		}
	}
	if stagedIndex != nil {
		if err := stagedIndex.commit(); err != nil {
			return PollResult{}, fmt.Errorf("persist index: %w", err)
		}
	}
	if stagedState != nil {
		if err := stagedState.commit(); err != nil {
			return PollResult{}, fmt.Errorf("persist state: %w", err)
		}
	}
	p.store.markPlanCommitted(plan)

	wanted := append([]string(nil), response.wanted...)
	result := PollResult{
		Wanted:       wanted,
		PollInterval: response.interval,
		IndexHash:    response.indexHash,
	}
	if p.handleResult != nil {
		if err := p.handleResult(ctx, result); err != nil {
			return PollResult{}, err
		}
	}
	return result, nil
}

func (p *Poller) buildReports() ([]pollReportedDataset, error) {
	reports, err := p.report()
	if err != nil {
		return nil, fmt.Errorf("collect local dataset state: %w", err)
	}
	encoded := make([]pollReportedDataset, 0, len(reports))
	seen := make(map[string]struct{}, len(reports))
	for _, report := range reports {
		if !validInfoHash(report.InfoHash) {
			return nil, fmt.Errorf("local dataset has invalid info hash %q", report.InfoHash)
		}
		if _, duplicate := seen[report.InfoHash]; duplicate {
			return nil, fmt.Errorf("local dataset %s is reported twice", report.InfoHash)
		}
		if report.DownloadedBytes < 0 {
			return nil, fmt.Errorf("local dataset %s has negative progress", report.InfoHash)
		}
		seen[report.InfoHash] = struct{}{}
		encoded = append(encoded, pollReportedDataset{
			InfoHash:        report.InfoHash,
			DownloadedBytes: report.DownloadedBytes,
			Wanted:          report.Wanted,
		})
	}
	return encoded, nil
}

func (r *rootFS) findStaleTorrents(wanted []string) (map[string]struct{}, error) {
	stale := make(map[string]struct{})
	torrentsFD, exists, err := r.openExistingDirectory(TorrentsDirName)
	if err != nil {
		return nil, fmt.Errorf("torrent metadata path %s is not a directory: %w", filepath.Join(r.root, TorrentsDirName), err)
	}
	if !exists {
		return stale, nil
	}
	defer unix.Close(torrentsFD)
	wantedSet := make(map[string]struct{}, len(wanted))
	for _, infoHash := range wanted {
		wantedSet[infoHash] = struct{}{}
	}
	names, err := readRootedDirectoryNames(torrentsFD)
	if err != nil {
		return nil, fmt.Errorf("read torrent metadata directory: %w", err)
	}
	sort.Strings(names)
	for _, name := range names {
		if !strings.HasSuffix(name, ".torrent") {
			continue
		}
		infoHash := strings.TrimSuffix(name, ".torrent")
		if !validInfoHash(infoHash) {
			continue
		}
		if _, wantedNow := wantedSet[infoHash]; wantedNow {
			continue
		}
		if r.ownedDatasetDirectoryExists(infoHash) {
			continue
		}
		entryStat, statErr := rootedFstatat(torrentsFD, name)
		if statErr != nil {
			return nil, fmt.Errorf("check torrent metadata %s: %w", name, statErr)
		}
		if !rootedIsRegular(entryStat) {
			return nil, fmt.Errorf("torrent metadata %s is not a regular file", name)
		}
		stale[infoHash] = struct{}{}
	}
	return stale, nil
}

func findStaleTorrents(root string, wanted []string) (map[string]struct{}, error) {
	fs := newRootFS(root, nil)
	defer fs.close()
	return fs.findStaleTorrents(wanted)
}

func decodePollResponse(data []byte) (validatedPollResponse, error) {
	var raw rawPollResponse
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&raw); err != nil {
		return validatedPollResponse{}, fmt.Errorf("decode poll response: %w", err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			return validatedPollResponse{}, errors.New("poll response has trailing JSON")
		}
		return validatedPollResponse{}, fmt.Errorf("decode poll response: %w", err)
	}
	if raw.Wanted == nil || raw.PollIntervalSeconds == nil || raw.PublicKey == nil ||
		raw.IndexHash == nil || raw.DeletionOrders == nil {
		return validatedPollResponse{}, errors.New("poll response is missing a required field")
	}
	if *raw.PollIntervalSeconds < 1 || *raw.PollIntervalSeconds > maxPollIntervalSeconds {
		return validatedPollResponse{}, errors.New("poll response has an invalid poll interval")
	}
	publicKey, err := operator.ParsePublicKey(*raw.PublicKey)
	if err != nil {
		return validatedPollResponse{}, fmt.Errorf("poll response operator key: %w", err)
	}
	if !validSHA256(*raw.IndexHash) {
		return validatedPollResponse{}, errors.New("poll response has an invalid index hash")
	}
	wanted := *raw.Wanted
	if len(wanted) > maxIndexDatasets {
		return validatedPollResponse{}, errors.New("poll response wanted list is too large")
	}
	previousHash := ""
	for _, infoHash := range wanted {
		if !validInfoHash(infoHash) {
			return validatedPollResponse{}, errors.New("poll response wanted list has an invalid info hash")
		}
		if previousHash != "" && infoHash <= previousHash {
			return validatedPollResponse{}, errors.New("poll response wanted list is not sorted by unique info hash")
		}
		previousHash = infoHash
	}
	orders := *raw.DeletionOrders
	for _, order := range orders {
		if order.InfoHash == nil || order.Signature == nil ||
			!validInfoHash(*order.InfoHash) || len(*order.Signature) != ed25519.SignatureSize*2 ||
			!validHexCaseInsensitive(*order.Signature) {
			return validatedPollResponse{}, errors.New("poll response has an invalid deletion order")
		}
	}
	return validatedPollResponse{
		wanted:         append([]string(nil), wanted...),
		interval:       time.Duration(*raw.PollIntervalSeconds) * time.Second,
		publicKey:      publicKey,
		indexHash:      *raw.IndexHash,
		deletionOrders: len(orders),
	}, nil
}

func validHexCaseInsensitive(value string) bool {
	for index := 0; index < len(value); index++ {
		character := value[index]
		if (character < '0' || character > '9') &&
			(character < 'a' || character > 'f') &&
			(character < 'A' || character > 'F') {
			return false
		}
	}
	return true
}

func (p *Poller) request(
	ctx context.Context,
	method string,
	endpoint string,
	contentType string,
	body []byte,
	maxResponseBytes int64,
) ([]byte, error) {
	requestContext, cancel := context.WithTimeout(ctx, p.requestTimeout)
	defer cancel()
	var bodyReader io.Reader
	if body != nil {
		bodyReader = bytes.NewReader(body)
	}
	request, err := http.NewRequestWithContext(requestContext, method, p.server.URL+endpoint, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	if contentType != "" {
		request.Header.Set("Content-Type", contentType)
	}
	response, err := p.httpClient.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("server returned status %d", response.StatusCode)
	}
	if endpoint == "/poll" {
		mediaType, _, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
		if err != nil || mediaType != "application/json" {
			return nil, errors.New("poll response content type is not application/json")
		}
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}
	if int64(len(data)) > maxResponseBytes {
		return nil, fmt.Errorf("response is larger than %d bytes", maxResponseBytes)
	}
	return data, nil
}

// Run polls the server forever, retrying failures with jitter until ctx is cancelled.
func (p *Poller) Run(ctx context.Context) error {
	for {
		if ctx.Err() != nil {
			return nil
		}
		result, err := p.PollOnce(ctx)
		if ctx.Err() != nil {
			return nil
		}
		delay := retryDelay
		if err != nil {
			log.Printf("poll %s: %v", p.server.URL, err)
		} else {
			delay = result.PollInterval
		}
		delay += time.Duration(int64(delay) * int64(p.randomIntN(jitterPermille+1)) / 1000)
		if err := p.sleep(ctx, delay); err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		}
	}
}

func sleepContext(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
