// Package seeder runs the BitTorrent client that seeds active datasets read-only from the seed directory.
package seeder

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"

	"github.com/skorokithakis/elephant/internal/published"
)

// Options describes how the seeder listens and finds seed data.
type Options struct {
	SeedDir         string
	TorrentDir      string
	ListenAddress   string
	DisableDHT      bool
	DisableTrackers bool
}

// Seeder owns the BitTorrent client and the set of added active datasets.
type Seeder struct {
	mutex      sync.Mutex
	client     *torrent.Client
	torrentDir string
	seeded     map[string]struct{}
	failed     map[string]struct{}
}

// New starts a BitTorrent client using read-only seed storage.
func New(options Options) (*Seeder, error) {
	if options.SeedDir == "" {
		return nil, errors.New("seed directory is required")
	}
	if options.TorrentDir == "" {
		return nil, errors.New("torrent directory is required")
	}
	if err := validateDirectory(options.SeedDir, "seed"); err != nil {
		return nil, err
	}
	if err := validateDirectory(options.TorrentDir, "torrent"); err != nil {
		return nil, err
	}
	host, portString, err := net.SplitHostPort(options.ListenAddress)
	if err != nil {
		return nil, fmt.Errorf("invalid BitTorrent listen address %q: %w", options.ListenAddress, err)
	}
	port, err := strconv.Atoi(portString)
	if err != nil || port < 0 || port > 65535 {
		return nil, fmt.Errorf("invalid BitTorrent port %q", portString)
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
	config.NoDefaultPortForwarding = true
	config.DefaultStorage = newReadOnlyStorage(options.SeedDir)
	client, err := torrent.NewClient(config)
	if err != nil {
		return nil, fmt.Errorf("start BitTorrent client: %w", err)
	}
	return &Seeder{
		client:     client,
		torrentDir: options.TorrentDir,
		seeded:     make(map[string]struct{}),
		failed:     make(map[string]struct{}),
	}, nil
}

func validateDirectory(path, description string) error {
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("check %s directory %s: %w", description, path, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("%s %s is not a directory", description, path)
	}
	return nil
}

// Sync adds active datasets from snapshot that the client is not seeding yet. Failed datasets
// are recorded and retried on later calls while healthy datasets still start.
func (s *Seeder) Sync(ctx context.Context, snapshot *published.Snapshot) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	var seedErrors []error
	for _, dataset := range snapshot.Datasets() {
		if err := ctx.Err(); err != nil {
			seedErrors = append(seedErrors, err)
			break
		}
		if _, found := s.seeded[dataset.InfoHash]; found {
			continue
		}
		if err := s.addDataset(dataset); err != nil {
			s.failed[dataset.InfoHash] = struct{}{}
			seedErrors = append(seedErrors, fmt.Errorf("seed %s: %w", dataset.Name, err))
			continue
		}
		delete(s.failed, dataset.InfoHash)
		s.seeded[dataset.InfoHash] = struct{}{}
	}
	return errors.Join(seedErrors...)
}

func (s *Seeder) addDataset(dataset published.Dataset) error {
	torrentPath := filepath.Join(s.torrentDir, dataset.Name+".torrent")
	torrentData, err := os.ReadFile(torrentPath)
	if err != nil {
		return fmt.Errorf("read torrent %s: %w", torrentPath, err)
	}
	metaInfo, err := metainfo.Load(bytes.NewReader(torrentData))
	if err != nil {
		return fmt.Errorf("parse torrent %s: %w", torrentPath, err)
	}
	if len(metaInfo.InfoBytes) == 0 {
		return fmt.Errorf("torrent %s has no info dictionary", torrentPath)
	}
	if metaInfo.HashInfoBytes().HexString() != dataset.InfoHash {
		return fmt.Errorf("torrent %s info hash does not match dataset %s", torrentPath, dataset.InfoHash)
	}
	spec, err := torrent.TorrentSpecFromMetaInfoErr(metaInfo)
	if err != nil {
		return fmt.Errorf("build torrent spec %s: %w", torrentPath, err)
	}
	if spec.DisplayName != dataset.Name {
		return fmt.Errorf("torrent %s name %q does not match dataset %q", torrentPath, spec.DisplayName, dataset.Name)
	}
	spec.DisallowDataDownload = true
	if _, _, err := s.client.AddTorrentSpec(spec); err != nil {
		return fmt.Errorf("add torrent %s: %w", torrentPath, err)
	}
	return nil
}

// LocalPort returns the BitTorrent client's listening port.
func (s *Seeder) LocalPort() int {
	return s.client.LocalPort()
}

// IsSeeding reports whether the dataset has been added to the client.
func (s *Seeder) IsSeeding(infoHash string) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	_, found := s.seeded[infoHash]
	return found
}

// FailedInfoHashes returns a copy of the active datasets that failed to start seeding.
func (s *Seeder) FailedInfoHashes() map[string]struct{} {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if len(s.failed) == 0 {
		return nil
	}
	failed := make(map[string]struct{}, len(s.failed))
	for infoHash := range s.failed {
		failed[infoHash] = struct{}{}
	}
	return failed
}

// Close stops the BitTorrent client and all seeding.
func (s *Seeder) Close() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return errors.Join(s.client.Close()...)
}
