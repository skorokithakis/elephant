package client

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"golang.org/x/sys/unix"
)

const stateVersion = 1

type persistentDatasetState struct {
	SizeBytes    int64  `json:"size_bytes"`
	UnwantedMark uint64 `json:"unwanted_mark,omitempty"`
	Wanted       bool   `json:"wanted,omitempty"`
}

type persistentState struct {
	Version  int                               `json:"version"`
	NextMark uint64                            `json:"next_mark,omitempty"`
	Datasets map[string]persistentDatasetState `json:"datasets"`
}

type datasetStore struct {
	root           string
	fs             *rootFS
	totalBytes     int64
	mutex          sync.Mutex
	dataLock       *sync.RWMutex
	state          persistentState
	persistedBytes []byte
}

type pollMetadataChanges struct {
	indexData       []byte
	indexFetched    bool
	newKeyBytes     int64
	newTorrentSizes map[string]int64
	staleTorrents   map[string]struct{}
}

type pollPlan struct {
	state          persistentState
	stateBytes     []byte
	stateChanged   bool
	evictions      []string
	torrentDeletes map[string]struct{}
}

func newDatasetStore(root string, totalBytes int64) (*datasetStore, error) {
	return newDatasetStoreWithDirectory(root, totalBytes, nil)
}

func newDatasetStoreWithDirectory(root string, totalBytes int64, directory *os.File) (*datasetStore, error) {
	return newDatasetStoreWithLock(root, totalBytes, directory, nil)
}

func newDatasetStoreWithStorage(storage *Storage, totalBytes int64) (*datasetStore, error) {
	return newDatasetStoreWithLock(storage.root, totalBytes, storage.directory, &storage.dataMutex)
}

func newDatasetStoreWithLock(
	root string,
	totalBytes int64,
	directory *os.File,
	dataLock *sync.RWMutex,
) (*datasetStore, error) {
	fs := newRootFS(root, directory)
	rootFD, err := fs.fd()
	if err != nil {
		fs.close()
		return nil, err
	}
	if err := reconcileAbandonedMetadataStaging(rootFD); err != nil {
		fs.close()
		return nil, fmt.Errorf("reconcile metadata staging: %w", err)
	}
	if dataLock == nil {
		dataLock = &sync.RWMutex{}
	}
	store := &datasetStore{
		root:       root,
		fs:         fs,
		totalBytes: totalBytes,
		dataLock:   dataLock,
		state: persistentState{
			Version:  stateVersion,
			Datasets: make(map[string]persistentDatasetState),
		},
	}
	if err := store.load(); err != nil {
		fs.close()
		return nil, err
	}
	return store, nil
}

func (s *datasetStore) withDataLock(fn func() error) error {
	s.dataLock.Lock()
	defer s.dataLock.Unlock()
	return fn()
}

func (s *datasetStore) load() error {
	statePath := filepath.Join(s.root, StateFileName)
	data, found, err := s.fs.readRegularFileBounded(StateFileName, maxStateBytes)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("read state: %w", err)
	}
	if found {
		decoded, err := decodePersistentState(data)
		if err != nil {
			return fmt.Errorf("invalid state %s: %w", statePath, err)
		}
		s.state = decoded
		s.persistedBytes = append([]byte(nil), data...)
	}
	for infoHash := range s.state.Datasets {
		if !s.fs.ownedDatasetDirectoryExists(infoHash) {
			delete(s.state.Datasets, infoHash)
		}
	}
	rootFD, err := s.fs.fd()
	if err != nil {
		return err
	}
	names, err := readRootedDirectoryNames(rootFD)
	if err != nil {
		return fmt.Errorf("read storage directory: %w", err)
	}
	sort.Strings(names)
	for _, infoHash := range names {
		if !validInfoHash(infoHash) || !s.fs.ownedDatasetDirectoryExists(infoHash) {
			continue
		}
		info, err := s.fs.localDatasetTorrentInfo(infoHash)
		if err != nil {
			continue
		}
		existing, exists := s.state.Datasets[infoHash]
		if !exists {
			existing = persistentDatasetState{}
		}
		existing.SizeBytes = info.TotalLength()
		s.state.Datasets[infoHash] = existing
	}
	if s.state.Datasets == nil {
		s.state.Datasets = make(map[string]persistentDatasetState)
	}
	return nil
}

func decodePersistentState(data []byte) (persistentState, error) {
	var state persistentState
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&state); err != nil {
		return persistentState{}, err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			return persistentState{}, errors.New("state has trailing JSON")
		}
		return persistentState{}, err
	}
	if state.Version != stateVersion {
		return persistentState{}, fmt.Errorf("unsupported state version %d", state.Version)
	}
	if state.Datasets == nil {
		return persistentState{}, errors.New("state is missing datasets")
	}
	for infoHash, dataset := range state.Datasets {
		if !validInfoHash(infoHash) {
			return persistentState{}, fmt.Errorf("state has invalid dataset hash %q", infoHash)
		}
		if dataset.SizeBytes < 0 {
			return persistentState{}, fmt.Errorf("state dataset %s has negative size", infoHash)
		}
		if dataset.UnwantedMark > state.NextMark {
			state.NextMark = dataset.UnwantedMark
		}
	}
	return state, nil
}

func encodePersistentState(state persistentState) ([]byte, error) {
	if state.Datasets == nil {
		state.Datasets = make(map[string]persistentDatasetState)
	}
	encoded, err := json.Marshal(state)
	if err != nil {
		return nil, err
	}
	return append(encoded, '\n'), nil
}

func clonePersistentState(state persistentState) persistentState {
	cloned := persistentState{
		Version:  state.Version,
		NextMark: state.NextMark,
		Datasets: make(map[string]persistentDatasetState, len(state.Datasets)),
	}
	for infoHash, dataset := range state.Datasets {
		cloned.Datasets[infoHash] = dataset
	}
	return cloned
}

func (s *datasetStore) allowance() int64 {
	return metadataAllowance(s.totalBytes)
}

func (s *datasetStore) datasetBudget() int64 {
	return datasetBudget(s.totalBytes)
}

func (s *datasetStore) PreparePoll(
	wanted []string,
	wantedSizes map[string]int64,
	changes pollMetadataChanges,
) (pollPlan, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.dataLock.Lock()
	defer s.dataLock.Unlock()

	next := clonePersistentState(s.state)
	wantedSet := make(map[string]struct{}, len(wanted))
	var wantedTotal int64
	for _, infoHash := range wanted {
		if !validInfoHash(infoHash) {
			return pollPlan{}, fmt.Errorf("invalid wanted info hash %q", infoHash)
		}
		if _, duplicate := wantedSet[infoHash]; duplicate {
			return pollPlan{}, fmt.Errorf("wanted info hash %q appears twice", infoHash)
		}
		sizeBytes, found := wantedSizes[infoHash]
		if !found || sizeBytes < 0 {
			return pollPlan{}, fmt.Errorf("missing logical size for wanted dataset %s", infoHash)
		}
		if wantedTotal > 1<<62-sizeBytes {
			return pollPlan{}, errors.New("wanted dataset sizes overflow")
		}
		wantedTotal += sizeBytes
		wantedSet[infoHash] = struct{}{}
		if err := s.fs.validateWantedDatasetDestination(infoHash); err != nil {
			return pollPlan{}, err
		}
		entry := next.Datasets[infoHash]
		entry.SizeBytes = sizeBytes
		next.Datasets[infoHash] = entry
	}
	budget := s.datasetBudget()
	if wantedTotal > budget {
		return pollPlan{}, fmt.Errorf("wanted list size %d exceeds dataset quota %d", wantedTotal, budget)
	}
	for infoHash := range next.Datasets {
		if _, wantedNow := wantedSet[infoHash]; wantedNow {
			continue
		}
		if !s.fs.ownedDatasetDirectoryExists(infoHash) {
			delete(next.Datasets, infoHash)
		}
	}
	var storedTotal int64
	for infoHash, dataset := range next.Datasets {
		if !s.fs.ownedDatasetDirectoryExists(infoHash) {
			if _, wantedNow := wantedSet[infoHash]; !wantedNow {
				delete(next.Datasets, infoHash)
				continue
			}
		}
		if storedTotal > 1<<62-dataset.SizeBytes {
			return pollPlan{}, errors.New("stored dataset sizes overflow")
		}
		storedTotal += dataset.SizeBytes
	}
	plan := pollPlan{torrentDeletes: make(map[string]struct{})}
	for infoHash := range changes.staleTorrents {
		plan.torrentDeletes[infoHash] = struct{}{}
	}
	var newlyUnwanted []string
	for infoHash, dataset := range next.Datasets {
		if _, wantedNow := wantedSet[infoHash]; wantedNow {
			dataset.UnwantedMark = 0
			dataset.Wanted = true
			next.Datasets[infoHash] = dataset
			continue
		}
		dataset.Wanted = false
		if dataset.UnwantedMark == 0 {
			newlyUnwanted = append(newlyUnwanted, infoHash)
		}
		next.Datasets[infoHash] = dataset
	}
	sort.Strings(newlyUnwanted)
	for _, infoHash := range newlyUnwanted {
		next.NextMark++
		dataset := next.Datasets[infoHash]
		dataset.UnwantedMark = next.NextMark
		next.Datasets[infoHash] = dataset
	}
	if len(wanted) > 0 {
		type evictionCandidate struct {
			infoHash string
			mark     uint64
			size     int64
		}
		var candidates []evictionCandidate
		for infoHash, dataset := range next.Datasets {
			if _, wantedNow := wantedSet[infoHash]; wantedNow || dataset.UnwantedMark == 0 {
				continue
			}
			if !s.fs.ownedDatasetDirectoryExists(infoHash) {
				continue
			}
			candidates = append(candidates, evictionCandidate{
				infoHash: infoHash,
				mark:     dataset.UnwantedMark,
				size:     dataset.SizeBytes,
			})
		}
		sort.Slice(candidates, func(left, right int) bool {
			if candidates[left].mark != candidates[right].mark {
				return candidates[left].mark < candidates[right].mark
			}
			return candidates[left].infoHash < candidates[right].infoHash
		})
		for _, candidate := range candidates {
			if storedTotal <= budget {
				break
			}
			plan.evictions = append(plan.evictions, candidate.infoHash)
			plan.torrentDeletes[candidate.infoHash] = struct{}{}
			delete(next.Datasets, candidate.infoHash)
			storedTotal -= candidate.size
		}
		if storedTotal > budget {
			return pollPlan{}, fmt.Errorf("stored dataset size %d exceeds dataset quota %d and evictable data is insufficient", storedTotal, budget)
		}
	}
	stateBytes, err := encodePersistentState(next)
	if err != nil {
		return pollPlan{}, fmt.Errorf("encode state: %w", err)
	}
	stateChanged := !bytes.Equal(stateBytes, s.persistedBytes)
	metadataChanges := changes
	metadataChanges.staleTorrents = make(map[string]struct{}, len(changes.staleTorrents)+len(plan.evictions))
	for infoHash := range changes.staleTorrents {
		metadataChanges.staleTorrents[infoHash] = struct{}{}
	}
	for _, infoHash := range plan.evictions {
		metadataChanges.staleTorrents[infoHash] = struct{}{}
	}
	metadataSize, err := s.projectedMetadataSize(metadataChanges, int64(len(stateBytes)), stateChanged)
	if err != nil {
		return pollPlan{}, err
	}
	if metadataSize > s.allowance() {
		return pollPlan{}, fmt.Errorf("metadata budget %d exceeds allowance %d", metadataSize, s.allowance())
	}
	plan.state = next
	plan.stateBytes = stateBytes
	plan.stateChanged = stateChanged
	return plan, nil
}

func (s *datasetStore) projectedMetadataSize(
	changes pollMetadataChanges,
	stateBytes int64,
	stateChanged bool,
) (int64, error) {
	var total int64
	var stagingTotal int64
	add := func(size int64) error {
		if size < 0 || total > 1<<62-size {
			return errors.New("metadata size overflow")
		}
		total += size
		return nil
	}
	addStaging := func(size int64) error {
		if size < 0 || stagingTotal > 1<<62-size {
			return errors.New("metadata staging size overflow")
		}
		stagingTotal += size
		return nil
	}
	regularSize := func(relative string) int64 {
		return s.fs.regularFileSize(relative)
	}
	if err := add(regularSize(MarkerFileName)); err != nil {
		return 0, err
	}
	existingKeySize := regularSize(OperatorKeyFileName)
	if changes.newKeyBytes > 0 {
		if err := addStaging(existingKeySize); err != nil {
			return 0, err
		}
		if err := add(changes.newKeyBytes); err != nil {
			return 0, err
		}
	} else if err := add(existingKeySize); err != nil {
		return 0, err
	}
	existingIndexSize := regularSize(IndexFileName)
	if changes.indexFetched {
		if err := addStaging(existingIndexSize); err != nil {
			return 0, err
		}
		if err := add(int64(len(changes.indexData))); err != nil {
			return 0, err
		}
	} else if err := add(existingIndexSize); err != nil {
		return 0, err
	}
	if stateChanged {
		if err := addStaging(regularSize(StateFileName)); err != nil {
			return 0, err
		}
	}
	if err := add(stateBytes); err != nil {
		return 0, err
	}
	rootFD, err := s.fs.fd()
	if err != nil {
		return 0, err
	}
	rootNames, err := readRootedDirectoryNames(rootFD)
	if err != nil {
		return 0, fmt.Errorf("read storage directory: %w", err)
	}
	sort.Strings(rootNames)
	for _, name := range rootNames {
		if !isAbandonedMetadataStagingName(name) {
			continue
		}
		stat, statErr := rootedFstatat(rootFD, name)
		if statErr != nil {
			return 0, fmt.Errorf("check metadata staging %s: %w", name, statErr)
		}
		if rootedIsRegular(stat) {
			if err := add(stat.Size); err != nil {
				return 0, err
			}
		}
	}
	torrentsFD, exists, err := s.fs.openExistingDirectory(TorrentsDirName)
	if err != nil {
		return 0, fmt.Errorf("torrent metadata path %s is not a directory: %w", filepath.Join(s.root, TorrentsDirName), err)
	}
	if exists {
		defer unix.Close(torrentsFD)
		names, err := readRootedDirectoryNames(torrentsFD)
		if err != nil {
			return 0, fmt.Errorf("read torrent metadata directory: %w", err)
		}
		sort.Strings(names)
		for _, name := range names {
			if isAbandonedMetadataStagingName(name) {
				stat, statErr := rootedFstatat(torrentsFD, name)
				if statErr != nil {
					return 0, fmt.Errorf("check torrent metadata staging %s: %w", name, statErr)
				}
				if rootedIsRegular(stat) {
					if err := add(stat.Size); err != nil {
						return 0, err
					}
				}
				continue
			}
			if !strings.HasSuffix(name, ".torrent") {
				continue
			}
			infoHash := strings.TrimSuffix(name, ".torrent")
			if !validInfoHash(infoHash) {
				continue
			}
			// Stale and evicted torrents remain on disk until after staging, so their bytes
			// still contribute to the metadata peak even though they are deleted later.
			entryStat, statErr := rootedFstatat(torrentsFD, name)
			if statErr != nil {
				return 0, fmt.Errorf("check torrent metadata %s: %w", name, statErr)
			}
			if !rootedIsRegular(entryStat) {
				return 0, fmt.Errorf("torrent metadata %s is not a regular file", name)
			}
			if _, replaced := changes.newTorrentSizes[infoHash]; replaced {
				if err := addStaging(entryStat.Size); err != nil {
					return 0, err
				}
				continue
			}
			if err := add(entryStat.Size); err != nil {
				return 0, err
			}
		}
	}
	for infoHash, size := range changes.newTorrentSizes {
		if !validInfoHash(infoHash) || size < 0 {
			return 0, fmt.Errorf("invalid new torrent metadata size for %q", infoHash)
		}
		if err := add(size); err != nil {
			return 0, err
		}
	}
	if err := add(stagingTotal); err != nil {
		return 0, err
	}
	return total, nil
}

func (s *datasetStore) stagePlan(plan pollPlan) (*stagedFile, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if !plan.stateChanged {
		return nil, nil
	}
	return s.fs.stageFileAtomic(StateFileName, plan.stateBytes, 0o644)
}

func (s *datasetStore) markPlanCommitted(plan pollPlan) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if plan.stateChanged {
		s.persistedBytes = append([]byte(nil), plan.stateBytes...)
	}
	s.state = clonePersistentState(plan.state)
}

func (s *datasetStore) CommitState(plan pollPlan) error {
	staged, err := s.stagePlan(plan)
	if err != nil {
		return fmt.Errorf("persist state: %w", err)
	}
	defer staged.cleanup()
	if err := staged.commit(); err != nil {
		return fmt.Errorf("persist state: %w", err)
	}
	s.markPlanCommitted(plan)
	return nil
}

func (s *datasetStore) wantedHashes() map[string]struct{} {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.dataLock.Lock()
	defer s.dataLock.Unlock()
	wanted := make(map[string]struct{})
	for infoHash, dataset := range s.state.Datasets {
		if dataset.Wanted && s.fs.ownedDatasetDirectoryExists(infoHash) {
			wanted[infoHash] = struct{}{}
		}
	}
	return wanted
}
