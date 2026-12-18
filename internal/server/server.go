// Package server runs the Elephant server HTTP listener and database connection.
package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/anacrolix/torrent/metainfo"

	"github.com/skorokithakis/elephant/internal/catalogue"
	"github.com/skorokithakis/elephant/internal/published"
	"github.com/skorokithakis/elephant/internal/seeder"
)

const (
	shutdownTimeout          = 5 * time.Second
	readHeaderTimeout        = 10 * time.Second
	publishedRefreshInterval = time.Second
)

// Options describes the server's configuration.
type Options struct {
	CataloguePath           string
	SeedDir                 string
	TorrentDir              string
	HTTPListenAddress       string
	BitTorrentListenAddress string
	PublicKey               ed25519.PublicKey
	PollInterval            time.Duration
	DisableDHT              bool
	DisableTrackers         bool
	// RandomIntN overrides the assignment random source; nil uses math/rand/v2.
	RandomIntN func(int) int
}

// Server owns the catalogue connection and HTTP listener.
type Server struct {
	options    Options
	catalogue  *catalogue.Catalogue
	published  *published.Store
	seeder     *seeder.Seeder
	stateMutex sync.RWMutex
	httpServer *http.Server
	// beforePollTransaction pauses a poll in tests before it starts the catalogue transaction.
	beforePollTransaction func()
}

// New validates options, opens the catalogue, and prepares the HTTP server.
func New(options Options) (*Server, error) {
	if err := validateOptions(options); err != nil {
		return nil, err
	}
	store, err := catalogue.Open(options.CataloguePath)
	if err != nil {
		return nil, err
	}
	publishedStore := published.NewStore(store)
	if err := publishedStore.Refresh(context.Background()); err != nil {
		store.Close()
		return nil, err
	}
	seederInstance, err := seeder.New(seeder.Options{
		SeedDir:         options.SeedDir,
		TorrentDir:      options.TorrentDir,
		ListenAddress:   options.BitTorrentListenAddress,
		DisableDHT:      options.DisableDHT,
		DisableTrackers: options.DisableTrackers,
	})
	if err != nil {
		store.Close()
		return nil, err
	}
	instance := &Server{
		options:   options,
		catalogue: store,
		published: publishedStore,
		seeder:    seederInstance,
	}
	if err := instance.seeder.Sync(context.Background(), publishedStore.Snapshot()); err != nil {
		log.Printf("seed initial published datasets: %v", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /index", instance.handleIndex)
	mux.HandleFunc("GET /torrents/{infoHash}", instance.handleTorrent)
	mux.HandleFunc("POST /poll", instance.handlePoll)
	instance.httpServer = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: readHeaderTimeout,
	}
	return instance, nil
}

func validateOptions(options Options) error {
	if options.CataloguePath == "" {
		return errors.New("catalogue path is required")
	}
	if options.SeedDir == "" {
		return errors.New("seed directory is required")
	}
	if options.TorrentDir == "" {
		return errors.New("torrent directory is required")
	}
	if len(options.PublicKey) != ed25519.PublicKeySize {
		return errors.New("public key must be an Ed25519 public key")
	}
	if options.PollInterval <= 0 {
		return errors.New("poll interval must be positive")
	}
	if err := validateExistingFile(options.CataloguePath, "catalogue"); err != nil {
		return err
	}
	if err := validateExistingDirectory(options.SeedDir, "seed"); err != nil {
		return err
	}
	if err := validateExistingDirectory(options.TorrentDir, "torrent"); err != nil {
		return err
	}
	if err := validateListenAddress(options.HTTPListenAddress, "HTTP listen"); err != nil {
		return err
	}
	if err := validateListenAddress(options.BitTorrentListenAddress, "BitTorrent listen"); err != nil {
		return err
	}
	return nil
}

func validateExistingFile(path, description string) error {
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("check %s %s: %w", description, path, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s %s is not a regular file", description, path)
	}
	return nil
}

func validateExistingDirectory(path, description string) error {
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("check %s directory %s: %w", description, path, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("%s %s is not a directory", description, path)
	}
	return nil
}

func validateListenAddress(address, description string) error {
	if address == "" {
		return fmt.Errorf("%s address is required", description)
	}
	_, port, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("invalid %s address %q: %w", description, address, err)
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 0 || portNumber > 65535 {
		return fmt.Errorf("invalid %s port %q", description, port)
	}
	return nil
}

// Published returns the shared active dataset store.
func (s *Server) Published() *published.Store {
	return s.published
}

func (s *Server) refreshPublished(ctx context.Context) error {
	s.stateMutex.Lock()
	defer s.stateMutex.Unlock()
	if err := s.published.Refresh(ctx); err != nil {
		return err
	}
	return s.seeder.Sync(ctx, s.published.Snapshot())
}

// Close stops seeding and closes the catalogue connection.
func (s *Server) Close() error {
	return errors.Join(s.seeder.Close(), s.catalogue.Close())
}

func (s *Server) handleIndex(writer http.ResponseWriter, request *http.Request) {
	snapshot := s.published.Snapshot()
	writer.Header().Set("Cache-Control", "no-store")
	writer.Header().Set("Content-Type", "text/plain; charset=utf-8")
	writer.Header().Set("X-Elephant-Index-Hash", snapshot.IndexHash())
	writer.Write(snapshot.Index())
}

func (s *Server) handleTorrent(writer http.ResponseWriter, request *http.Request) {
	infoHash := request.PathValue("infoHash")
	dataset, found := s.published.Snapshot().Dataset(infoHash)
	if !found {
		http.NotFound(writer, request)
		return
	}
	torrent, err := s.validatedTorrent(dataset)
	if err != nil {
		http.Error(writer, "torrent unavailable", http.StatusInternalServerError)
		return
	}
	writer.Header().Set("Content-Type", "application/x-bittorrent")
	writer.Write(torrent)
}

func (s *Server) validatedTorrent(dataset published.Dataset) ([]byte, error) {
	torrentPath := filepath.Join(s.options.TorrentDir, dataset.Name+".torrent")
	torrent, err := os.ReadFile(torrentPath)
	if err != nil {
		return nil, fmt.Errorf("read torrent %s: %w", torrentPath, err)
	}
	metaInfo, err := metainfo.Load(bytes.NewReader(torrent))
	if err != nil {
		return nil, fmt.Errorf("parse torrent %s: %w", torrentPath, err)
	}
	if len(metaInfo.InfoBytes) == 0 {
		return nil, fmt.Errorf("torrent %s has no info dictionary", torrentPath)
	}
	if metaInfo.HashInfoBytes().HexString() != dataset.InfoHash {
		return nil, fmt.Errorf("torrent %s info hash does not match dataset %s", torrentPath, dataset.InfoHash)
	}
	return torrent, nil
}

// Serve serves HTTP on listener until ctx is cancelled or serving fails.
func (s *Server) Serve(ctx context.Context, listener net.Listener) error {
	refreshContext, stopRefresh := context.WithCancel(ctx)
	refreshDone := make(chan struct{})
	go func() {
		defer close(refreshDone)
		ticker := time.NewTicker(publishedRefreshInterval)
		defer ticker.Stop()
		for {
			select {
			case <-refreshContext.Done():
				return
			case <-ticker.C:
				if err := s.refreshPublished(refreshContext); err != nil && !errors.Is(err, context.Canceled) {
					log.Printf("refresh published state: %v", err)
				}
			}
		}
	}()
	defer func() {
		stopRefresh()
		<-refreshDone
	}()

	serveResult := make(chan error, 1)
	go func() {
		serveResult <- s.httpServer.Serve(listener)
	}()
	select {
	case err := <-serveResult:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("serve HTTP: %w", err)
	case <-ctx.Done():
		shutdownContext, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		shutdownErr := s.httpServer.Shutdown(shutdownContext)
		if shutdownErr != nil {
			shutdownErr = errors.Join(shutdownErr, s.httpServer.Close())
		}
		serveErr := <-serveResult
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			shutdownErr = errors.Join(shutdownErr, fmt.Errorf("serve HTTP: %w", serveErr))
		}
		return shutdownErr
	}
}

// Run opens the server, listens on the configured HTTP address, and serves until ctx is cancelled.
func Run(ctx context.Context, options Options) (err error) {
	instance, err := New(options)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, instance.Close())
	}()
	listener, err := net.Listen("tcp", options.HTTPListenAddress)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", options.HTTPListenAddress, err)
	}
	return instance.Serve(ctx, listener)
}
