package client

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
)

// MarkerFileName is the file that marks a provider storage directory and binds it to one server.
const MarkerFileName = ".elephant"

const (
	markerVersion     = 1
	maxMarkerBytes    = 8 << 10
	providerTokenSize = 32
)

type marker struct {
	Version   int    `json:"version"`
	ServerURL string `json:"server"`
	Token     string `json:"token"`
}

// Storage is an opened provider storage directory with its lock held.
type Storage struct {
	directory *os.File
	root      string
	serverURL string
	token     string
	dataMutex sync.RWMutex
}

// OpenStorage creates or verifies a server's storage directory and provider identity.
// The returned Storage holds an exclusive lock until Close is called.
func OpenStorage(config ServerConfig) (*Storage, error) {
	if config.URL == "" {
		return nil, errors.New("server URL is required")
	}
	serverURL, err := canonicalServerURL(config.URL)
	if err != nil {
		return nil, err
	}
	if config.StorageDir == "" {
		return nil, errors.New("storage directory is required")
	}
	root, err := canonicalPath(config.StorageDir)
	if err != nil {
		return nil, fmt.Errorf("resolve storage directory: %w", err)
	}
	if err := ensureStorageDirectory(root); err != nil {
		return nil, err
	}
	directory, err := os.OpenFile(root, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, fmt.Errorf("open storage directory %s: %w", root, err)
	}
	if err := syscall.Flock(int(directory.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		directory.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, fmt.Errorf("storage directory %s is already in use", root)
		}
		return nil, fmt.Errorf("lock storage directory %s: %w", root, err)
	}
	closeOnError := func(err error) (*Storage, error) {
		directory.Close()
		return nil, err
	}

	markerPath := filepath.Join(root, MarkerFileName)
	rootFD := int(directory.Fd())
	info, err := rootedFstatat(rootFD, MarkerFileName)
	if isNotExistError(err) {
		entries, readErr := directory.ReadDir(-1)
		if readErr != nil {
			return closeOnError(fmt.Errorf("read storage directory %s: %w", root, readErr))
		}
		if len(entries) != 0 {
			return closeOnError(fmt.Errorf("storage directory %s has content but no %s marker", root, MarkerFileName))
		}
		token, err := generateProviderToken()
		if err != nil {
			return closeOnError(err)
		}
		if err := writeMarker(rootFD, marker{Version: markerVersion, ServerURL: serverURL, Token: token}); err != nil {
			return closeOnError(err)
		}
		if err := unix.Fsync(rootFD); err != nil {
			_ = unix.Unlinkat(rootFD, MarkerFileName, 0)
			return closeOnError(fmt.Errorf("sync storage directory %s: %w", root, err))
		}
		return &Storage{directory: directory, root: root, serverURL: serverURL, token: token}, nil
	}
	if err != nil {
		return closeOnError(fmt.Errorf("check storage marker %s: %w", markerPath, err))
	}
	if !rootedIsRegular(info) {
		return closeOnError(fmt.Errorf("storage marker %s is not a regular file", markerPath))
	}
	markerFile, err := openRootedFileAt(rootFD, MarkerFileName, unix.O_RDONLY, 0)
	if err != nil {
		return closeOnError(fmt.Errorf("open storage marker %s: %w", markerPath, err))
	}
	fileInfo, statErr := rootedFstat(int(markerFile.Fd()))
	if statErr != nil {
		markerFile.Close()
		return closeOnError(fmt.Errorf("check storage marker %s: %w", markerPath, statErr))
	}
	if !rootedIsRegular(fileInfo) {
		markerFile.Close()
		return closeOnError(fmt.Errorf("storage marker %s is not a regular file", markerPath))
	}
	if uint32(fileInfo.Mode)&0o077 != 0 {
		markerFile.Close()
		return closeOnError(fmt.Errorf("storage marker %s must not be accessible by group or others", markerPath))
	}
	data, readErr := io.ReadAll(io.LimitReader(markerFile, maxMarkerBytes+1))
	closeErr := markerFile.Close()
	if readErr != nil {
		return closeOnError(fmt.Errorf("read storage marker %s: %w", markerPath, readErr))
	}
	if closeErr != nil {
		return closeOnError(fmt.Errorf("close storage marker %s: %w", markerPath, closeErr))
	}
	if len(data) > maxMarkerBytes {
		return closeOnError(fmt.Errorf("storage marker %s is too large", markerPath))
	}
	stored, err := decodeMarker(data)
	if err != nil {
		return closeOnError(fmt.Errorf("invalid storage marker %s: %w", markerPath, err))
	}
	if stored.ServerURL != serverURL {
		return closeOnError(fmt.Errorf("storage directory %s belongs to server %s, not %s", root, stored.ServerURL, serverURL))
	}
	if err := reconcileAbandonedMetadataStaging(rootFD); err != nil {
		return closeOnError(fmt.Errorf("reconcile metadata staging: %w", err))
	}
	return &Storage{directory: directory, root: root, serverURL: serverURL, token: stored.Token}, nil
}

func ensureStorageDirectory(root string) error {
	info, err := os.Stat(root)
	if err == nil {
		if !info.IsDir() {
			return fmt.Errorf("storage path %s is not a directory", root)
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("check storage directory %s: %w", root, err)
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return fmt.Errorf("create storage directory %s: %w", root, err)
	}
	parent := filepath.Dir(root)
	if err := syncDirectory(parent); err != nil {
		return fmt.Errorf("sync parent of storage directory %s: %w", root, err)
	}
	return nil
}

func syncDirectory(directoryPath string) error {
	directory, err := os.Open(directoryPath)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

func generateProviderToken() (string, error) {
	raw := make([]byte, providerTokenSize)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("generate provider token: %w", err)
	}
	return hex.EncodeToString(raw), nil
}

func writeMarker(rootFD int, value marker) error {
	encoded, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("encode storage marker: %w", err)
	}
	encoded = append(encoded, '\n')
	file, err := openRootedFileAt(rootFD, MarkerFileName, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("create storage marker %s: %w", MarkerFileName, err)
	}
	removeOnError := func() {
		file.Close()
		_ = unix.Unlinkat(rootFD, MarkerFileName, 0)
	}
	if _, err := file.Write(encoded); err != nil {
		removeOnError()
		return fmt.Errorf("write storage marker %s: %w", MarkerFileName, err)
	}
	if err := file.Sync(); err != nil {
		removeOnError()
		return fmt.Errorf("sync storage marker %s: %w", MarkerFileName, err)
	}
	if err := file.Close(); err != nil {
		_ = unix.Unlinkat(rootFD, MarkerFileName, 0)
		return fmt.Errorf("close storage marker %s: %w", MarkerFileName, err)
	}
	return nil
}

func decodeMarker(data []byte) (marker, error) {
	var stored marker
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&stored); err != nil {
		return marker{}, err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			return marker{}, errors.New("marker has trailing JSON")
		}
		return marker{}, err
	}
	if stored.Version != markerVersion {
		return marker{}, fmt.Errorf("unsupported marker version %d", stored.Version)
	}
	if stored.ServerURL == "" {
		return marker{}, errors.New("marker is missing a server URL")
	}
	if !validProviderToken(stored.Token) {
		return marker{}, errors.New("marker has an invalid provider token")
	}
	return stored, nil
}

func validProviderToken(token string) bool {
	if len(token) != providerTokenSize*2 {
		return false
	}
	_, err := hex.DecodeString(token)
	return err == nil
}

// Path returns the canonical storage directory path.
func (s *Storage) Path() string {
	return s.root
}

// Token returns the server-bound secret provider token.
func (s *Storage) Token() string {
	return s.token
}

// Close releases the storage directory lock.
func (s *Storage) Close() error {
	if s.directory == nil {
		return nil
	}
	directory := s.directory
	s.directory = nil
	unlockErr := syscall.Flock(int(directory.Fd()), syscall.LOCK_UN)
	return errors.Join(unlockErr, directory.Close())
}
