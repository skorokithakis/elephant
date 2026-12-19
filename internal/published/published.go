// Package published maintains a consistent snapshot of active datasets for serving clients and seeding.
package published

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/skorokithakis/elephant/internal/catalogue"
)

// Dataset is one active dataset in the published snapshot.
type Dataset struct {
	ID               int64
	InfoHash         string
	Name             string
	SizeBytes        int64
	TorrentSizeBytes int64
	TorrentAvailable bool
}

type torrentFile struct {
	size      int64
	available bool
}

// Snapshot is an immutable view of the active datasets and their index.
// Index lines are "<info hash> <torrent name>\n", sorted by info hash, and
// IndexHash is the lowercase hexadecimal SHA-256 of Index.
type Snapshot struct {
	datasets           []Dataset
	datasetsByInfoHash map[string]Dataset
	index              []byte
	indexHash          string
}

// Datasets returns the active datasets ordered by info hash.
func (s *Snapshot) Datasets() []Dataset {
	return s.datasets
}

// Dataset returns the active dataset with the given info hash.
func (s *Snapshot) Dataset(infoHash string) (Dataset, bool) {
	dataset, found := s.datasetsByInfoHash[infoHash]
	return dataset, found
}

// Index returns the deterministic index text.
func (s *Snapshot) Index() []byte {
	return s.index
}

// IndexHash returns the lowercase hexadecimal SHA-256 of Index.
func (s *Snapshot) IndexHash() string {
	return s.indexHash
}

// Store refreshes and shares the active dataset snapshot.
type Store struct {
	catalogue    *catalogue.Catalogue
	torrentDir   string
	refreshMutex sync.Mutex
	torrentCache map[int64]torrentCacheEntry
	current      atomic.Pointer[Snapshot]
}

// NewStore creates a store with an empty snapshot. Call Refresh to load datasets.
func NewStore(store *catalogue.Catalogue) *Store {
	return newStore(store, "")
}

// NewStoreWithTorrentDirectory creates a store that records the size of each dataset's
// stored torrent file for metadata budgeting.
func NewStoreWithTorrentDirectory(store *catalogue.Catalogue, torrentDir string) *Store {
	return newStore(store, torrentDir)
}

func newStore(store *catalogue.Catalogue, torrentDir string) *Store {
	publishedStore := &Store{
		catalogue:    store,
		torrentDir:   torrentDir,
		torrentCache: make(map[int64]torrentCacheEntry),
	}
	emptyHash := sha256.Sum256(nil)
	publishedStore.current.Store(&Snapshot{
		datasetsByInfoHash: make(map[string]Dataset),
		indexHash:          hex.EncodeToString(emptyHash[:]),
	})
	return publishedStore
}

// Snapshot returns the most recently refreshed snapshot.
func (s *Store) Snapshot() *Snapshot {
	return s.current.Load()
}

// Refresh loads the active datasets and replaces the snapshot atomically.
func (s *Store) Refresh(ctx context.Context) error {
	s.refreshMutex.Lock()
	defer s.refreshMutex.Unlock()

	datasets, err := s.catalogue.ActiveDatasets(ctx)
	if err != nil {
		return err
	}
	refs := make([]torrentRef, len(datasets))
	for index, dataset := range datasets {
		refs[index] = torrentRef{ID: dataset.ID, InfoHash: dataset.InfoHash, Name: dataset.Name}
	}
	torrentFiles := s.loadTorrentFiles(refs)
	snapshot, err := newSnapshot(datasets, torrentFiles)
	if err != nil {
		return err
	}
	s.current.Store(snapshot)
	return nil
}

func newSnapshot(catalogueDatasets []catalogue.Dataset, torrentFiles []torrentFile) (*Snapshot, error) {
	datasets := make([]Dataset, len(catalogueDatasets))
	for index, catalogueDataset := range catalogueDatasets {
		if !validInfoHash(catalogueDataset.InfoHash) {
			return nil, fmt.Errorf("dataset %q has invalid info hash %q", catalogueDataset.Name, catalogueDataset.InfoHash)
		}
		if !validDatasetName(catalogueDataset.Name) {
			return nil, fmt.Errorf("dataset %d has invalid name %q", catalogueDataset.ID, catalogueDataset.Name)
		}
		datasets[index] = Dataset{
			ID:        catalogueDataset.ID,
			InfoHash:  catalogueDataset.InfoHash,
			Name:      catalogueDataset.Name,
			SizeBytes: catalogueDataset.SizeBytes,
		}
		if torrentFiles != nil {
			datasets[index].TorrentSizeBytes = torrentFiles[index].size
			datasets[index].TorrentAvailable = torrentFiles[index].available
		}
	}
	sort.Slice(datasets, func(left, right int) bool {
		return datasets[left].InfoHash < datasets[right].InfoHash
	})

	datasetsByInfoHash := make(map[string]Dataset, len(datasets))
	var index bytes.Buffer
	for _, dataset := range datasets {
		if _, duplicate := datasetsByInfoHash[dataset.InfoHash]; duplicate {
			return nil, fmt.Errorf("dataset info hash %q appears twice", dataset.InfoHash)
		}
		datasetsByInfoHash[dataset.InfoHash] = dataset
		index.WriteString(dataset.InfoHash)
		index.WriteByte(' ')
		index.WriteString(dataset.Name)
		index.WriteByte('\n')
	}
	indexBytes := index.Bytes()
	sum := sha256.Sum256(indexBytes)
	return &Snapshot{
		datasets:           datasets,
		datasetsByInfoHash: datasetsByInfoHash,
		index:              indexBytes,
		indexHash:          hex.EncodeToString(sum[:]),
	}, nil
}

func validInfoHash(infoHash string) bool {
	if len(infoHash) != 40 {
		return false
	}
	for index := 0; index < len(infoHash); index++ {
		character := infoHash[index]
		if (character < '0' || character > '9') && (character < 'a' || character > 'f') {
			return false
		}
	}
	return true
}

func validDatasetName(name string) bool {
	if name == "" || name == "." || name == ".." {
		return false
	}
	return !strings.ContainsAny(name, `/\`)
}
