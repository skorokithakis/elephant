package seeder

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/segments"
	"github.com/anacrolix/torrent/storage"
)

var errReadOnlyStorage = errors.New("seed storage is read-only")

type readOnlyStorage struct {
	seedDir string
}

func newReadOnlyStorage(seedDir string) *readOnlyStorage {
	return &readOnlyStorage{seedDir: seedDir}
}

func (s *readOnlyStorage) OpenTorrent(
	_ context.Context,
	info *metainfo.Info,
	_ metainfo.Hash,
) (storage.TorrentImpl, error) {
	if !info.HasV1() || info.HasV2() {
		return storage.TorrentImpl{}, errors.New("seed storage only supports BitTorrent v1 torrents")
	}
	if len(info.Files) == 0 {
		return storage.TorrentImpl{}, errors.New("seed storage requires a multi-file torrent")
	}
	datasetName := info.BestName()
	if !validPathComponent(datasetName) {
		return storage.TorrentImpl{}, fmt.Errorf("unsafe dataset name %q", datasetName)
	}
	datasetDir := filepath.Join(s.seedDir, datasetName)

	torrent := &readOnlyTorrent{
		segments: info.FileSegmentsIndex(),
		files:    make([]readOnlyFile, 0, len(info.Files)),
	}
	for fileInfo := range info.UpvertedV1Files() {
		path, err := seedFilePath(datasetDir, fileInfo.BestPath())
		if err != nil {
			return storage.TorrentImpl{}, err
		}
		fileState, err := os.Lstat(path)
		if err != nil {
			return storage.TorrentImpl{}, fmt.Errorf("check seed file %s: %w", path, err)
		}
		if !fileState.Mode().IsRegular() {
			return storage.TorrentImpl{}, fmt.Errorf("seed file %s is not a regular file", path)
		}
		if fileState.Size() != fileInfo.Length {
			return storage.TorrentImpl{}, fmt.Errorf("seed file %s size %d, want %d", path, fileState.Size(), fileInfo.Length)
		}
		torrent.files = append(torrent.files, readOnlyFile{path: path})
	}
	return storage.TorrentImpl{Piece: torrent.piece}, nil
}

func seedFilePath(datasetDir string, pathParts []string) (string, error) {
	if len(pathParts) == 0 {
		return "", errors.New("seed file path is empty")
	}
	parts := make([]string, 0, len(pathParts)+1)
	parts = append(parts, datasetDir)
	for _, part := range pathParts {
		if !validPathComponent(part) {
			return "", fmt.Errorf("unsafe seed file path %q", strings.Join(pathParts, "/"))
		}
		parts = append(parts, part)
	}
	path := filepath.Join(parts...)
	relative, err := filepath.Rel(datasetDir, path)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("seed file path %q escapes dataset directory", strings.Join(pathParts, "/"))
	}
	return path, nil
}

func validPathComponent(component string) bool {
	if component == "" || component == "." || component == ".." {
		return false
	}
	return !strings.ContainsAny(component, `/\`)
}

type readOnlyTorrent struct {
	segments segments.Index
	files    []readOnlyFile
}

type readOnlyFile struct {
	path string
}

func (t *readOnlyTorrent) piece(piece metainfo.Piece) storage.PieceImpl {
	return &readOnlyPiece{
		torrent: t,
		offset:  piece.Offset(),
		length:  piece.Length(),
	}
}

type readOnlyPiece struct {
	torrent *readOnlyTorrent
	offset  int64
	length  int64
}

func (p *readOnlyPiece) ReadAt(buffer []byte, off int64) (int, error) {
	if off < 0 {
		return 0, os.ErrInvalid
	}
	if off >= p.length {
		return 0, io.EOF
	}
	remaining := p.length - off
	if int64(len(buffer)) > remaining {
		buffer = buffer[:remaining]
	}
	if len(buffer) == 0 {
		return 0, nil
	}
	total := 0
	for fileIndex, extent := range p.torrent.segments.LocateIter(segments.Extent{
		Start:  p.offset + off,
		Length: int64(len(buffer)),
	}) {
		if extent.Length <= 0 {
			continue
		}
		end := total + int(extent.Length)
		if end > len(buffer) || fileIndex < 0 || fileIndex >= len(p.torrent.files) {
			return total, io.ErrUnexpectedEOF
		}
		expected := end - total
		read, err := readSeedFileAt(p.torrent.files[fileIndex].path, buffer[total:end], extent.Start)
		total += read
		if err != nil {
			if errors.Is(err, io.EOF) {
				return total, io.ErrUnexpectedEOF
			}
			return total, err
		}
		if read != expected {
			return total, io.ErrUnexpectedEOF
		}
	}
	if total < len(buffer) {
		return total, io.ErrUnexpectedEOF
	}
	return total, nil
}

func readSeedFileAt(path string, buffer []byte, offset int64) (int, error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer file.Close()
	return file.ReadAt(buffer, offset)
}

func (p *readOnlyPiece) WriteAt([]byte, int64) (int, error) {
	return 0, errReadOnlyStorage
}

func (p *readOnlyPiece) MarkComplete() error {
	return nil
}

func (p *readOnlyPiece) MarkNotComplete() error {
	return nil
}

func (p *readOnlyPiece) Completion() storage.Completion {
	// Unknown completion makes the client hash pieces from this read-only storage at startup,
	// so corrupt seed data is never advertised as complete.
	return storage.Completion{}
}
