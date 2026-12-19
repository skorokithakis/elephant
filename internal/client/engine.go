package client

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/anacrolix/torrent"
	"golang.org/x/time/rate"

	"github.com/skorokithakis/elephant/internal/torrentmeta"
)

const (
	defaultVerifyInterval         = 30 * 24 * time.Hour
	defaultWriteRetryInitialDelay = time.Second
	defaultWriteRetryMaxDelay     = 30 * time.Second
)

type torrentEngineOptions struct {
	DisableDHT             bool
	DisableTrackers        bool
	DisablePortForwarding  bool
	VerifyInterval         time.Duration
	WriteRetryInitialDelay time.Duration
	WriteRetryMaxDelay     time.Duration
	stateStore             *datasetStore
}

type writeRetryState struct {
	timer         *time.Timer
	nextDelay     time.Duration
	lastCompleted int64
	disabled      bool
}

type torrentEngine struct {
	mutex             sync.Mutex
	client            *torrent.Client
	dataStorage       *privateStorage
	stateStore        *datasetStore
	torrents          map[string]*torrent.Torrent
	pendingRechecks   map[string]map[int]struct{}
	wanted            map[string]struct{}
	writeRetries      map[string]*writeRetryState
	writeRetryInitial time.Duration
	writeRetryMax     time.Duration
	closed            bool
	verifyInterval    time.Duration
	verifyCancel      context.CancelFunc
	verifyDone        chan struct{}
}

func newTorrentEngine(server ServerConfig, store *Storage, options torrentEngineOptions) (*torrentEngine, error) {
	if store == nil {
		return nil, errors.New("storage is required")
	}
	serverURL, err := canonicalServerURL(server.URL)
	if err != nil {
		return nil, err
	}
	if store.serverURL != serverURL {
		return nil, fmt.Errorf("storage directory %s belongs to server %s, not %s", store.root, store.serverURL, serverURL)
	}
	if server.UploadBytesPerSecond <= 0 || server.DownloadBytesPerSecond <= 0 {
		return nil, errors.New("bandwidth limits must be positive")
	}
	host, portString, err := net.SplitHostPort(server.ListenAddress)
	if err != nil {
		return nil, fmt.Errorf("invalid listen_address %q: %w", server.ListenAddress, err)
	}
	port, err := strconv.Atoi(portString)
	if err != nil || port < 0 || port > 65535 {
		return nil, fmt.Errorf("invalid listen_address port %q", portString)
	}
	config := torrent.NewDefaultClientConfig()
	config.ListenHost = func(string) string { return host }
	config.ListenPort = port
	if address := net.ParseIP(host); address != nil {
		if address.To4() != nil {
			config.DisableIPv6 = true
		} else {
			config.DisableIPv4 = true
		}
	}
	config.Seed = true
	config.NoDHT = options.DisableDHT
	config.DisableTrackers = options.DisableTrackers
	config.NoDefaultPortForwarding = options.DisablePortForwarding
	config.DisableWebseeds = true
	config.UploadRateLimiter = rate.NewLimiter(rate.Limit(server.UploadBytesPerSecond), 0)
	config.DownloadRateLimiter = rate.NewLimiter(rate.Limit(server.DownloadBytesPerSecond), 0)
	stateStore := options.stateStore
	if stateStore == nil {
		stateStore, err = newDatasetStoreWithStorage(store, server.AllocatedBytes)
		if err != nil {
			return nil, err
		}
	}
	if stateStore.root != store.root {
		return nil, errors.New("dataset state belongs to a different storage directory")
	}
	// Writes always go to private .part files inside the owned dataset directory. Final files are
	// only installed or hard-linked after all pieces and content hashes verify, so shared files are
	// never written through.
	dataStorage := newPrivateStorageWithLock(store.root, store.directory, stateStore.dataLock)
	config.DefaultStorage = dataStorage
	client, err := torrent.NewClient(config)
	if err != nil {
		dataStorage.Close()
		return nil, fmt.Errorf("start BitTorrent client: %w", err)
	}
	writeRetryInitial := options.WriteRetryInitialDelay
	if writeRetryInitial <= 0 {
		writeRetryInitial = defaultWriteRetryInitialDelay
	}
	writeRetryMax := options.WriteRetryMaxDelay
	if writeRetryMax <= 0 {
		writeRetryMax = defaultWriteRetryMaxDelay
	}
	if writeRetryMax < writeRetryInitial {
		writeRetryMax = writeRetryInitial
	}
	engine := &torrentEngine{
		client:            client,
		dataStorage:       dataStorage,
		stateStore:        stateStore,
		torrents:          make(map[string]*torrent.Torrent),
		pendingRechecks:   make(map[string]map[int]struct{}),
		wanted:            make(map[string]struct{}),
		writeRetries:      make(map[string]*writeRetryState),
		writeRetryInitial: writeRetryInitial,
		writeRetryMax:     writeRetryMax,
	}
	dataStorage.setFinalizedCallback(engine.handleFinalized)
	dataStorage.setRecheckCallback(engine.handleRecheckRequest)
	if err := engine.loadLocalDatasets(); err != nil {
		engine.Close()
		return nil, err
	}
	for infoHash := range stateStore.wantedHashes() {
		if _, found := engine.torrents[infoHash]; found {
			engine.wanted[infoHash] = struct{}{}
		}
	}
	verifyInterval := options.VerifyInterval
	if verifyInterval <= 0 {
		verifyInterval = defaultVerifyInterval
	}
	engine.verifyInterval = verifyInterval
	verifyContext, verifyCancel := context.WithCancel(context.Background())
	engine.verifyCancel = verifyCancel
	verifyDone := make(chan struct{})
	engine.verifyDone = verifyDone
	go engine.verifyLoop(verifyContext, verifyDone)
	return engine, nil
}

func (e *torrentEngine) verifyLoop(ctx context.Context, done chan struct{}) {
	defer close(done)
	ticker := time.NewTicker(e.verifyInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := e.verifyAll(ctx); err != nil && ctx.Err() == nil {
				log.Printf("verify datasets: %v", err)
			}
		}
	}
}

func (e *torrentEngine) verifyAll(ctx context.Context) error {
	e.mutex.Lock()
	if e.closed {
		e.mutex.Unlock()
		return nil
	}
	torrents := make([]*torrent.Torrent, 0, len(e.torrents))
	for _, torrentInstance := range e.torrents {
		torrents = append(torrents, torrentInstance)
	}
	e.mutex.Unlock()
	var verifyErrors []error
	for _, torrentInstance := range torrents {
		if err := ctx.Err(); err != nil {
			return err
		}
		if torrentInstance.Info() == nil {
			continue
		}
		length := torrentInstance.Length()
		if torrentInstance.BytesCompleted() < length {
			continue
		}
		privateTorrent := e.dataStorage.torrentFor(torrentInstance.InfoHash().HexString())
		var beforeMarks []uint64
		if privateTorrent != nil {
			beforeMarks = privateTorrent.snapshotPieceMarks()
		}
		if err := torrentInstance.VerifyDataContext(ctx); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			verifyErrors = append(verifyErrors, fmt.Errorf("verify %s: %w", torrentInstance.InfoHash(), err))
			continue
		}
		if privateTorrent != nil {
			if err := privateTorrent.waitForPieceMarks(ctx, beforeMarks); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				verifyErrors = append(verifyErrors, fmt.Errorf("verify %s: %w", torrentInstance.InfoHash(), err))
				continue
			}
		}
		for {
			marking := false
			for pieceIndex := 0; pieceIndex < int(torrentInstance.NumPieces()); pieceIndex++ {
				if torrentInstance.PieceState(pieceIndex).Marking {
					marking = true
					break
				}
			}
			if !marking {
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Millisecond):
			}
		}
		if torrentInstance.BytesCompleted() < length {
			torrentInstance.DownloadAll()
		}
	}
	return errors.Join(verifyErrors...)
}

func (e *torrentEngine) loadLocalDatasets() error {
	rootFD, err := e.dataStorage.fs.fd()
	if err != nil {
		return err
	}
	names, err := readRootedDirectoryNames(rootFD)
	if err != nil {
		return fmt.Errorf("read storage directory: %w", err)
	}
	sort.Strings(names)
	for _, infoHash := range names {
		if !validInfoHash(infoHash) || !e.dataStorage.fs.ownedDatasetDirectoryExists(infoHash) {
			continue
		}
		data, found, err := e.dataStorage.fs.readRegularFileBounded(torrentRelativePath(infoHash), maxTorrentBytes)
		if err != nil {
			log.Printf("load local dataset %s: %v", infoHash, err)
			continue
		}
		if !found {
			continue
		}
		torrentInstance, err := e.addTorrent(infoHash, data)
		if err != nil {
			log.Printf("load local dataset %s: %v", infoHash, err)
			continue
		}
		e.registerTorrent(infoHash, torrentInstance)
		e.syncUploadGate(infoHash, torrentInstance)
		torrentInstance.DownloadAll()
	}
	return nil
}

func (e *torrentEngine) registerTorrent(infoHash string, torrentInstance *torrent.Torrent) {
	e.mutex.Lock()
	if e.closed {
		e.mutex.Unlock()
		return
	}
	e.torrents[infoHash] = torrentInstance
	pending := e.pendingRechecks[infoHash]
	delete(e.pendingRechecks, infoHash)
	e.mutex.Unlock()
	e.dispatchRechecks(infoHash, torrentInstance, pending)
}

func (e *torrentEngine) dispatchRechecks(
	infoHash string, torrentInstance *torrent.Torrent, pending map[int]struct{},
) {
	if len(pending) == 0 || torrentInstance == nil {
		return
	}
	pieceIndexes := make([]int, 0, len(pending))
	for pieceIndex := range pending {
		pieceIndexes = append(pieceIndexes, pieceIndex)
	}
	sort.Ints(pieceIndexes)
	go e.recheckPieces(infoHash, torrentInstance, pieceIndexes)
}

func (e *torrentEngine) syncUploadGate(infoHash string, torrentInstance *torrent.Torrent) {
	if torrentInstance == nil {
		return
	}
	if e.dataStorage.isFinalized(infoHash) {
		torrentInstance.AllowDataUpload()
	} else {
		torrentInstance.DisallowDataUpload()
	}
}

func (e *torrentEngine) handleFinalized(infoHash string) {
	e.mutex.Lock()
	if e.closed {
		e.mutex.Unlock()
		return
	}
	torrentInstance := e.torrents[infoHash]
	e.mutex.Unlock()
	if torrentInstance != nil {
		e.syncUploadGate(infoHash, torrentInstance)
	}
}

func (e *torrentEngine) handleRecheckRequest(infoHash string, pieceIndexes []int) {
	if len(pieceIndexes) == 0 {
		return
	}
	e.mutex.Lock()
	if e.closed {
		e.mutex.Unlock()
		return
	}
	torrentInstance := e.torrents[infoHash]
	if torrentInstance == nil {
		pending := e.pendingRechecks[infoHash]
		if pending == nil {
			pending = make(map[int]struct{})
			e.pendingRechecks[infoHash] = pending
		}
		for _, pieceIndex := range pieceIndexes {
			pending[pieceIndex] = struct{}{}
		}
		e.mutex.Unlock()
		return
	}
	e.mutex.Unlock()
	go e.recheckPieces(infoHash, torrentInstance, pieceIndexes)
}

func (e *torrentEngine) recheckPieces(infoHash string, torrentInstance *torrent.Torrent, pieceIndexes []int) {
	for _, pieceIndex := range pieceIndexes {
		if pieceIndex < 0 || pieceIndex >= int(torrentInstance.NumPieces()) {
			continue
		}
		if err := torrentInstance.Piece(pieceIndex).VerifyDataContext(context.Background()); err != nil {
			return
		}
	}
	e.mutex.Lock()
	current := !e.closed && e.torrents[infoHash] == torrentInstance
	e.mutex.Unlock()
	if current && torrentInstance.BytesCompleted() < torrentInstance.Length() {
		torrentInstance.DownloadAll()
	}
}

func (e *torrentEngine) handleWriteError(infoHash string, torrentInstance *torrent.Torrent, err error) {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	if e.closed || e.torrents[infoHash] != torrentInstance {
		return
	}
	log.Printf("dataset %s write failed, retrying download: %v", infoHash, err)
	// anacrolix checks its piece request order while downloads are disallowed, so clear piece
	// priorities first while the request order bookkeeping is still in a valid state.
	torrentInstance.CancelPieces(0, torrentInstance.NumPieces())
	torrentInstance.DisallowDataDownload()
	completed := torrentInstance.BytesCompleted()
	state := e.writeRetries[infoHash]
	if state == nil {
		state = &writeRetryState{
			nextDelay:     e.writeRetryInitial,
			lastCompleted: completed,
		}
		e.writeRetries[infoHash] = state
	} else if completed > state.lastCompleted {
		state.lastCompleted = completed
		state.nextDelay = e.writeRetryInitial
	}
	state.disabled = true
	if state.timer != nil {
		return
	}
	e.scheduleWriteRetryLocked(infoHash, torrentInstance, state)
}

func (e *torrentEngine) scheduleWriteRetryLocked(infoHash string, torrentInstance *torrent.Torrent, state *writeRetryState) {
	delay := state.nextDelay
	state.nextDelay = nextWriteRetryDelay(delay, e.writeRetryMax)
	state.timer = time.AfterFunc(delay, func() {
		e.runWriteRetry(infoHash, torrentInstance, state)
	})
}

func (e *torrentEngine) runWriteRetry(infoHash string, torrentInstance *torrent.Torrent, state *writeRetryState) {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	if e.closed || e.writeRetries[infoHash] != state {
		return
	}
	state.timer = nil
	if e.torrents[infoHash] != torrentInstance {
		delete(e.writeRetries, infoHash)
		return
	}
	state.disabled = false
	torrentInstance.AllowDataDownload()
	torrentInstance.DownloadAll()
}

func (e *torrentEngine) resumeWantedDownloadLocked(infoHash string, torrentInstance *torrent.Torrent) {
	state := e.writeRetries[infoHash]
	if state != nil && state.disabled {
		if state.timer == nil {
			e.scheduleWriteRetryLocked(infoHash, torrentInstance, state)
		}
		return
	}
	torrentInstance.DownloadAll()
}

func (e *torrentEngine) cancelWriteRetryLocked(infoHash string) {
	state, found := e.writeRetries[infoHash]
	if !found {
		return
	}
	if state.timer != nil {
		state.timer.Stop()
	}
	delete(e.writeRetries, infoHash)
}

func nextWriteRetryDelay(delay, maximum time.Duration) time.Duration {
	if delay >= maximum {
		return maximum
	}
	doubled := delay * 2
	if doubled > maximum || doubled <= 0 {
		return maximum
	}
	return doubled
}

func (e *torrentEngine) addTorrent(infoHash string, data []byte) (*torrent.Torrent, error) {
	metaInfo, err := torrentmeta.DecodeMetaInfo(data)
	if err != nil {
		return nil, fmt.Errorf("parse torrent: %w", err)
	}
	if len(metaInfo.InfoBytes) == 0 || metaInfo.HashInfoBytes().HexString() != infoHash {
		return nil, errors.New("torrent info hash does not match the dataset")
	}
	info, err := torrentmeta.DecodeInfo(metaInfo)
	if err != nil {
		return nil, fmt.Errorf("decode torrent info: %w", err)
	}
	validatedInfo, err := parseTorrentInfo(data, infoHash, info.BestName())
	if err != nil {
		return nil, err
	}
	if err := e.dataStorage.prepareReusedFiles(infoHash, validatedInfo); err != nil {
		return nil, fmt.Errorf("prepare local reuse: %w", err)
	}
	spec, err := torrent.TorrentSpecFromMetaInfoErr(metaInfo)
	if err != nil {
		return nil, fmt.Errorf("build torrent spec: %w", err)
	}
	spec.DisallowDataDownload = false
	torrentInstance, _, err := e.client.AddTorrentSpec(spec)
	if err != nil {
		return nil, fmt.Errorf("add torrent: %w", err)
	}
	torrentInstance.DisallowDataUpload()
	torrentInstance.SetOnWriteChunkError(func(err error) {
		e.handleWriteError(infoHash, torrentInstance, err)
	})
	return torrentInstance, nil
}

func (e *torrentEngine) SyncWanted(ctx context.Context, wanted []string) error {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	if e.closed {
		return errors.New("torrent engine is closed")
	}
	nextWanted := make(map[string]struct{}, len(wanted))
	var syncErrors []error
	for _, infoHash := range wanted {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !validInfoHash(infoHash) {
			syncErrors = append(syncErrors, fmt.Errorf("invalid wanted info hash %q", infoHash))
			continue
		}
		nextWanted[infoHash] = struct{}{}
		if torrentInstance, found := e.torrents[infoHash]; found {
			e.syncUploadGate(infoHash, torrentInstance)
			e.resumeWantedDownloadLocked(infoHash, torrentInstance)
			continue
		}
		data, found, err := e.dataStorage.fs.readRegularFileBounded(torrentRelativePath(infoHash), maxTorrentBytes)
		if err != nil {
			syncErrors = append(syncErrors, fmt.Errorf("read torrent %s: %w", infoHash, err))
			continue
		}
		if !found {
			syncErrors = append(syncErrors, fmt.Errorf("torrent %s is missing", infoHash))
			continue
		}
		torrentInstance, err := e.addTorrent(infoHash, data)
		if err != nil {
			syncErrors = append(syncErrors, fmt.Errorf("add torrent %s: %w", infoHash, err))
			continue
		}
		e.torrents[infoHash] = torrentInstance
		pending := e.pendingRechecks[infoHash]
		delete(e.pendingRechecks, infoHash)
		e.syncUploadGate(infoHash, torrentInstance)
		e.resumeWantedDownloadLocked(infoHash, torrentInstance)
		e.dispatchRechecks(infoHash, torrentInstance, pending)
	}
	for infoHash, torrentInstance := range e.torrents {
		if _, stillWanted := nextWanted[infoHash]; stillWanted {
			continue
		}
		if e.dataStorage.fs.ownedDatasetDirectoryExists(infoHash) {
			continue
		}
		delete(e.torrents, infoHash)
		delete(e.pendingRechecks, infoHash)
		e.cancelWriteRetryLocked(infoHash)
		torrentInstance.Drop()
	}
	e.wanted = nextWanted
	return errors.Join(syncErrors...)
}

func (e *torrentEngine) Report() ([]DatasetReport, error) {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	if e.closed {
		return nil, nil
	}
	reports := make([]DatasetReport, 0, len(e.torrents))
	for infoHash, torrentInstance := range e.torrents {
		downloaded := torrentInstance.BytesCompleted()
		length := torrentInstance.Length()
		if downloaded > length {
			downloaded = length
		}
		if downloaded < 0 {
			downloaded = 0
		}
		if !e.dataStorage.isFinalized(infoHash) && length > 0 && downloaded >= length {
			downloaded = length - 1
		}
		_, wanted := e.wanted[infoHash]
		reports = append(reports, DatasetReport{
			InfoHash:        infoHash,
			DownloadedBytes: downloaded,
			Wanted:          wanted,
		})
	}
	sort.Slice(reports, func(left, right int) bool {
		return reports[left].InfoHash < reports[right].InfoHash
	})
	return reports, nil
}

func (e *torrentEngine) EvictDatasets(ctx context.Context, infoHashes []string) error {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	if e.closed {
		return errors.New("torrent engine is closed")
	}
	var evictErrors []error
	for _, infoHash := range infoHashes {
		if err := ctx.Err(); err != nil {
			evictErrors = append(evictErrors, err)
			break
		}
		if !validInfoHash(infoHash) {
			evictErrors = append(evictErrors, fmt.Errorf("invalid dataset info hash %q", infoHash))
			continue
		}
		e.cancelWriteRetryLocked(infoHash)
		delete(e.pendingRechecks, infoHash)
		if torrentInstance, found := e.torrents[infoHash]; found {
			delete(e.torrents, infoHash)
			delete(e.wanted, infoHash)
			torrentInstance.Drop()
		}
		if err := e.dataStorage.removeDatasetDirectory(infoHash); err != nil {
			evictErrors = append(evictErrors, err)
		}
	}
	return errors.Join(evictErrors...)
}

func (e *torrentEngine) LocalPort() int {
	return e.client.LocalPort()
}

func (e *torrentEngine) Close() error {
	e.mutex.Lock()
	if e.closed {
		e.mutex.Unlock()
		return nil
	}
	e.closed = true
	for infoHash := range e.writeRetries {
		e.cancelWriteRetryLocked(infoHash)
	}
	client := e.client
	dataStorage := e.dataStorage
	verifyCancel := e.verifyCancel
	verifyDone := e.verifyDone
	e.verifyCancel = nil
	e.verifyDone = nil
	e.client = nil
	e.mutex.Unlock()
	if verifyCancel != nil {
		verifyCancel()
	}
	if verifyDone != nil {
		<-verifyDone
	}
	var closeErrors []error
	if client != nil {
		closeErrors = append(closeErrors, client.Close()...)
	}
	if dataStorage != nil {
		closeErrors = append(closeErrors, dataStorage.Close())
	}
	return errors.Join(closeErrors...)
}
