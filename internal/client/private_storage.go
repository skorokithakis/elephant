package client

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/segments"
	"github.com/anacrolix/torrent/storage"
	"golang.org/x/sys/unix"

	"github.com/skorokithakis/elephant/internal/torrentmeta"
)

type privateStorage struct {
	root              string
	fs                *rootFS
	mutex             *sync.RWMutex
	registryMutex     sync.Mutex
	torrents          map[string]*privateTorrent
	finalizedCallback func(infoHash string)
	recheckCallback   func(infoHash string, pieceIndexes []int)
	readAt            func(*os.File, []byte, int64) (int, error)
	copyReadAt        func(*os.File, []byte, int64) (int, error)
}

type contentCandidate struct {
	relativePath string
	length       int64
}

type privateFile struct {
	relativePath  string
	finalPath     string
	partPath      string
	finalRelative string
	partRelative  string
	length        int64
	contentHash   string
	torrentOffset int64
	pieceLength   int64
}

func (f privateFile) intersectingPieceIndexes(start, end int64) []int {
	if start < 0 {
		start = 0
	}
	if end > f.length {
		end = f.length
	}
	if start >= end || f.pieceLength <= 0 {
		return nil
	}
	first := int((f.torrentOffset + start) / f.pieceLength)
	last := int((f.torrentOffset + end - 1) / f.pieceLength)
	indexes := make([]int, 0, last-first+1)
	for index := first; index <= last; index++ {
		indexes = append(indexes, index)
	}
	return indexes
}

type privateTorrent struct {
	storage        *privateStorage
	info           metainfo.Info
	infoHash       string
	directory      string
	files          []privateFile
	segments       segments.Index
	mutex          sync.Mutex
	completePieces map[int]struct{}
	pieceMarks     []uint64
	finalized      bool
	evicted        atomic.Bool
}

type privatePiece struct {
	torrent *privateTorrent
	index   int
	offset  int64
	length  int64
}

func newPrivateStorage(root string) *privateStorage {
	return newPrivateStorageWithDirectory(root, nil)
}

func newPrivateStorageWithDirectory(root string, directory *os.File) *privateStorage {
	return newPrivateStorageWithLock(root, directory, nil)
}

func newPrivateStorageWithLock(root string, directory *os.File, mutex *sync.RWMutex) *privateStorage {
	if mutex == nil {
		mutex = &sync.RWMutex{}
	}
	return &privateStorage{
		root:     root,
		fs:       newRootFS(root, directory),
		mutex:    mutex,
		torrents: make(map[string]*privateTorrent),
	}
}

func (s *privateStorage) registerTorrent(torrent *privateTorrent) {
	s.registryMutex.Lock()
	s.torrents[torrent.infoHash] = torrent
	s.registryMutex.Unlock()
}

func (s *privateStorage) torrentFor(infoHash string) *privateTorrent {
	s.registryMutex.Lock()
	defer s.registryMutex.Unlock()
	return s.torrents[infoHash]
}

func (s *privateStorage) unregisterTorrent(infoHash string) {
	s.registryMutex.Lock()
	delete(s.torrents, infoHash)
	s.registryMutex.Unlock()
}

func (s *privateStorage) setFinalizedCallback(callback func(string)) {
	s.finalizedCallback = callback
}

func (s *privateStorage) notifyFinalized(infoHash string) {
	if s.finalizedCallback != nil {
		s.finalizedCallback(infoHash)
	}
}

func (s *privateStorage) setRecheckCallback(callback func(string, []int)) {
	s.recheckCallback = callback
}

func (s *privateStorage) notifyRecheck(infoHash string, pieceIndexes []int) {
	if s.recheckCallback != nil {
		s.recheckCallback(infoHash, pieceIndexes)
	}
}

func (s *privateStorage) isFinalized(infoHash string) bool {
	torrent := s.torrentFor(infoHash)
	if torrent == nil {
		return false
	}
	torrent.mutex.Lock()
	defer torrent.mutex.Unlock()
	return torrent.finalized
}

func (s *privateStorage) removeDatasetDirectory(infoHash string) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if torrent := s.torrentFor(infoHash); torrent != nil {
		torrent.evicted.Store(true)
	}
	s.unregisterTorrent(infoHash)
	return s.fs.removeOwnedDatasetDirectory(infoHash)
}

func (s *privateStorage) Close() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.fs.close()
}

func (s *privateStorage) OpenTorrent(
	_ context.Context,
	info *metainfo.Info,
	infoHash metainfo.Hash,
) (storage.TorrentImpl, error) {
	if !info.HasV1() || info.HasV2() {
		return storage.TorrentImpl{}, errors.New("provider storage only supports BitTorrent v1 torrents")
	}
	if len(info.Files) == 0 {
		return storage.TorrentImpl{}, errors.New("provider storage requires a multi-file torrent")
	}
	infoHashString := infoHash.HexString()
	if !validInfoHash(infoHashString) {
		return storage.TorrentImpl{}, fmt.Errorf("invalid dataset info hash %q", infoHashString)
	}
	s.mutex.Lock()
	defer s.mutex.Unlock()
	datasetDirectory := filepath.Join(s.root, infoHashString)
	rootFD, err := s.fs.fd()
	if err != nil {
		return storage.TorrentImpl{}, err
	}
	if directoryInfo, statErr := rootedFstatat(rootFD, infoHashString); statErr == nil {
		if !rootedIsDirectory(directoryInfo) {
			return storage.TorrentImpl{}, fmt.Errorf("dataset path %s is not a directory", datasetDirectory)
		}
	} else if isNotExistError(statErr) {
		if err := s.fs.ensureDirectory(infoHashString); err != nil {
			return storage.TorrentImpl{}, fmt.Errorf("create dataset directory %s: %w", datasetDirectory, err)
		}
	} else {
		return storage.TorrentImpl{}, statErr
	}
	files := make([]privateFile, 0, len(info.Files))
	for fileInfo := range info.UpvertedV1Files() {
		relativePath, err := validatedTorrentRelativePath(fileInfo.BestPath())
		if err != nil {
			return storage.TorrentImpl{}, fmt.Errorf("unsafe torrent file path %q", strings.Join(fileInfo.BestPath(), "/"))
		}
		contentHash := ""
		if relativePath != "manifest" {
			relativePathParts := strings.Split(relativePath, "/")
			contentHash = relativePathParts[1]
		}
		finalRelative := filepath.Join(infoHashString, filepath.FromSlash(relativePath))
		finalPath := filepath.Join(s.root, finalRelative)
		files = append(files, privateFile{
			relativePath:  relativePath,
			finalPath:     finalPath,
			partPath:      finalPath + ".part",
			finalRelative: finalRelative,
			partRelative:  finalRelative + ".part",
			length:        fileInfo.Length,
			contentHash:   contentHash,
			torrentOffset: fileInfo.TorrentOffset,
			pieceLength:   info.PieceLength,
		})
	}
	for _, file := range files {
		parentFD, exists, err := s.fs.openExistingDirectory(filepath.Dir(file.finalRelative))
		if err != nil {
			return storage.TorrentImpl{}, fmt.Errorf("check dataset path for %s: %w", file.relativePath, err)
		}
		if exists {
			_ = unix.Close(parentFD)
		}
	}
	torrent := &privateTorrent{
		storage:        s,
		info:           *info,
		infoHash:       infoHashString,
		directory:      datasetDirectory,
		files:          files,
		segments:       info.FileSegmentsIndex(),
		completePieces: make(map[int]struct{}),
		pieceMarks:     make([]uint64, int(info.NumPieces())),
	}
	if err := torrent.recoverStaging(); err != nil {
		return storage.TorrentImpl{}, err
	}
	s.registerTorrent(torrent)
	return storage.TorrentImpl{
		Piece: torrent.piece,
		Close: func() error { return nil },
	}, nil
}

func (t *privateTorrent) recoverStaging() error {
	directories := make(map[string]struct{})
	for _, file := range t.files {
		parentRelative := filepath.Dir(file.finalRelative)
		parentFD, exists, err := t.storage.fs.openExistingDirectory(parentRelative)
		if err != nil {
			return fmt.Errorf("check dataset path for %s: %w", file.relativePath, err)
		}
		if !exists {
			continue
		}
		directories[parentRelative] = struct{}{}
		base := filepath.Base(file.finalRelative)
		partBase := base + ".part"
		copyBase := partBase + ".copy"
		recoverErr := func() error {
			defer unix.Close(parentFD)
			copyInfo, copyErr := rootedFstatat(parentFD, copyBase)
			if copyErr == nil {
				if rootedIsRegular(copyInfo) {
					if err := unix.Unlinkat(parentFD, copyBase, 0); err != nil {
						return fmt.Errorf("remove interrupted private copy %s: %w", file.partPath+".copy", err)
					}
				}
			} else if !isNotExistError(copyErr) {
				return copyErr
			}
			partInfo, partErr := rootedFstatat(parentFD, partBase)
			if partErr != nil {
				if !isNotExistError(partErr) {
					return partErr
				}
				return nil
			}
			if !rootedIsRegular(partInfo) {
				return nil
			}
			finalInfo, finalErr := rootedFstatat(parentFD, base)
			finalExists := finalErr == nil && rootedIsRegular(finalInfo)
			if finalErr != nil && !isNotExistError(finalErr) {
				return finalErr
			}
			if partInfo.Nlink > 1 {
				if !finalExists {
					return nil
				}
				if err := unix.Unlinkat(parentFD, partBase, 0); err != nil {
					return fmt.Errorf("remove shared private staging file %s: %w", file.partPath, err)
				}
				return unix.Fsync(parentFD)
			}
			if finalExists && file.length > 0 {
				if partInfo.Size != file.length {
					if err := unix.Unlinkat(parentFD, partBase, 0); err != nil {
						return fmt.Errorf("remove incomplete private staging file %s: %w", file.partPath, err)
					}
					return nil
				}
				if err := unix.Unlinkat(parentFD, base, 0); err != nil {
					return fmt.Errorf("remove redundant final link %s: %w", file.finalPath, err)
				}
				if err := unix.Fsync(parentFD); err != nil {
					return err
				}
			}
			return restoreRootedPrivateStagingWritePermission(parentFD, partBase, file.partPath)
		}()
		if recoverErr != nil {
			return recoverErr
		}
	}
	for directory := range directories {
		parentFD, exists, err := t.storage.fs.openExistingDirectory(directory)
		if err != nil {
			return err
		}
		if !exists {
			continue
		}
		names, readErr := readRootedDirectoryNames(parentFD)
		if readErr != nil {
			_ = unix.Close(parentFD)
			return readErr
		}
		removed := false
		for _, name := range names {
			if !strings.HasPrefix(name, ".elephant-link-") {
				continue
			}
			entryInfo, statErr := rootedFstatat(parentFD, name)
			if statErr != nil {
				_ = unix.Close(parentFD)
				return statErr
			}
			if rootedIsRegular(entryInfo) {
				if err := unix.Unlinkat(parentFD, name, 0); err != nil && !isNotExistError(err) {
					_ = unix.Close(parentFD)
					return err
				}
				removed = true
			}
		}
		if removed {
			if err := unix.Fsync(parentFD); err != nil {
				_ = unix.Close(parentFD)
				return err
			}
		}
		_ = unix.Close(parentFD)
	}
	return nil
}

func (t *privateTorrent) piece(piece metainfo.Piece) storage.PieceImpl {
	return &privatePiece{
		torrent: t,
		index:   piece.Index(),
		offset:  piece.Offset(),
		length:  piece.Length(),
	}
}

func (p *privatePiece) ReadAt(buffer []byte, offset int64) (int, error) {
	p.torrent.storage.mutex.RLock()
	defer p.torrent.storage.mutex.RUnlock()
	if p.torrent.evicted.Load() {
		return 0, os.ErrNotExist
	}
	if offset < 0 {
		return 0, os.ErrInvalid
	}
	if offset >= p.length {
		return 0, io.EOF
	}
	remaining := p.length - offset
	if int64(len(buffer)) > remaining {
		buffer = buffer[:remaining]
	}
	if len(buffer) == 0 {
		return 0, nil
	}
	total := 0
	for fileIndex, extent := range p.torrent.segments.LocateIter(segments.Extent{
		Start:  p.offset + offset,
		Length: int64(len(buffer)),
	}) {
		if extent.Length <= 0 {
			continue
		}
		if fileIndex < 0 || fileIndex >= len(p.torrent.files) {
			return total, io.ErrUnexpectedEOF
		}
		expected := int(extent.Length)
		read, err := readPrivateFileAt(p.torrent.storage, p.torrent.files[fileIndex], buffer[total:total+expected], extent.Start)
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

func (p *privatePiece) WriteAt(buffer []byte, offset int64) (int, error) {
	p.torrent.storage.mutex.RLock()
	defer p.torrent.storage.mutex.RUnlock()
	if p.torrent.evicted.Load() {
		return 0, os.ErrNotExist
	}
	if offset < 0 {
		return 0, os.ErrInvalid
	}
	if offset+int64(len(buffer)) > p.length {
		return 0, os.ErrInvalid
	}
	total := 0
	for fileIndex, extent := range p.torrent.segments.LocateIter(segments.Extent{
		Start:  p.offset + offset,
		Length: int64(len(buffer)),
	}) {
		if extent.Length <= 0 {
			continue
		}
		if fileIndex < 0 || fileIndex >= len(p.torrent.files) {
			return total, io.ErrUnexpectedEOF
		}
		expected := int(extent.Length)
		written, err := p.torrent.storage.writePrivateFileAt(
			p.torrent.files[fileIndex],
			buffer[total:total+expected],
			extent.Start,
		)
		total += written
		if err != nil {
			return total, err
		}
		if written != expected {
			return total, io.ErrShortWrite
		}
	}
	if total != len(buffer) {
		return total, io.ErrShortWrite
	}
	return total, nil
}

func (p *privatePiece) MarkComplete() error {
	torrent := p.torrent
	if torrent.evicted.Load() {
		torrent.mutex.Lock()
		p.markHandled()
		torrent.mutex.Unlock()
		return nil
	}
	torrent.mutex.Lock()
	p.markHandled()
	torrent.completePieces[p.index] = struct{}{}
	becameFinalized := false
	if !torrent.finalized && len(torrent.completePieces) == int(torrent.info.NumPieces()) {
		if err := torrent.storage.finalize(torrent); err != nil {
			torrent.mutex.Unlock()
			return err
		}
		torrent.finalized = true
		becameFinalized = true
	}
	torrent.mutex.Unlock()
	if becameFinalized {
		torrent.storage.notifyFinalized(torrent.infoHash)
	}
	return nil
}

func (p *privatePiece) MarkNotComplete() error {
	torrent := p.torrent
	if torrent.evicted.Load() {
		torrent.mutex.Lock()
		p.markHandled()
		torrent.mutex.Unlock()
		return nil
	}
	torrent.mutex.Lock()
	p.markHandled()
	wasFinalized := torrent.finalized
	delete(torrent.completePieces, p.index)
	torrent.finalized = false
	fileIndexes := make(map[int]struct{})
	for fileIndex, extent := range torrent.segments.LocateIter(segments.Extent{
		Start:  p.offset,
		Length: p.length,
	}) {
		if extent.Length > 0 {
			fileIndexes[fileIndex] = struct{}{}
		}
	}
	torrent.storage.mutex.Lock()
	var errs []error
	recheckPieces := make(map[int]struct{})
	for fileIndex := range fileIndexes {
		if fileIndex < 0 || fileIndex >= len(torrent.files) {
			continue
		}
		file := torrent.files[fileIndex]
		holes, err := torrent.storage.makePrivateCopyIfNeeded(file)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		for _, hole := range holes {
			for _, pieceIndex := range file.intersectingPieceIndexes(hole.start, hole.end) {
				if pieceIndex >= 0 && pieceIndex < int(torrent.info.NumPieces()) {
					recheckPieces[pieceIndex] = struct{}{}
				}
			}
		}
	}
	for pieceIndex := range recheckPieces {
		delete(torrent.completePieces, pieceIndex)
	}
	torrent.storage.mutex.Unlock()
	torrent.mutex.Unlock()
	if len(recheckPieces) > 0 {
		pieceIndexes := make([]int, 0, len(recheckPieces))
		for pieceIndex := range recheckPieces {
			pieceIndexes = append(pieceIndexes, pieceIndex)
		}
		sort.Ints(pieceIndexes)
		torrent.storage.notifyRecheck(torrent.infoHash, pieceIndexes)
	}
	if wasFinalized {
		torrent.storage.notifyFinalized(torrent.infoHash)
	}
	return errors.Join(errs...)
}

func (p *privatePiece) Completion() storage.Completion {
	return storage.Completion{}
}

func (p *privatePiece) markHandled() {
	if p.index >= 0 && p.index < len(p.torrent.pieceMarks) {
		p.torrent.pieceMarks[p.index]++
	}
}

func (t *privateTorrent) snapshotPieceMarks() []uint64 {
	t.mutex.Lock()
	defer t.mutex.Unlock()
	return append([]uint64(nil), t.pieceMarks...)
}

func (t *privateTorrent) waitForPieceMarks(ctx context.Context, before []uint64) error {
	for {
		t.mutex.Lock()
		done := len(t.pieceMarks) >= len(before)
		if done {
			for index := range before {
				if t.pieceMarks[index] <= before[index] {
					done = false
					break
				}
			}
		}
		t.mutex.Unlock()
		if done {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
}

func openRootedRegularFileAt(parentFD int, name, displayPath string) (*os.File, error) {
	handle, err := openRootedFileAt(parentFD, name, unix.O_RDONLY, 0)
	if err != nil {
		return nil, err
	}
	stat, err := rootedFstat(int(handle.Fd()))
	if err != nil {
		handle.Close()
		return nil, err
	}
	if !rootedIsRegular(stat) {
		handle.Close()
		return nil, fmt.Errorf("%s is not a regular file", displayPath)
	}
	return handle, nil
}

func openPrivateReadFile(storage *privateStorage, file privateFile) (*os.File, error) {
	parentFD, exists, err := storage.fs.openExistingDirectory(filepath.Dir(file.finalRelative))
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, os.ErrNotExist
	}
	defer unix.Close(parentFD)
	base := filepath.Base(file.finalRelative)
	partBase := base + ".part"
	partStat, partErr := rootedFstatat(parentFD, partBase)
	if partErr == nil {
		if !rootedIsRegular(partStat) {
			return nil, fmt.Errorf("private staging path %s is not a regular file", file.partPath)
		}
		if file.length > 0 && partStat.Size != file.length {
			finalStat, finalErr := rootedFstatat(parentFD, base)
			if finalErr == nil && rootedIsRegular(finalStat) && finalStat.Size == file.length {
				return openRootedRegularFileAt(parentFD, base, file.finalPath)
			}
			if finalErr != nil && !isNotExistError(finalErr) {
				return nil, finalErr
			}
		}
		return openRootedRegularFileAt(parentFD, partBase, file.partPath)
	}
	if !isNotExistError(partErr) {
		return nil, partErr
	}
	finalStat, finalErr := rootedFstatat(parentFD, base)
	if finalErr != nil {
		return nil, finalErr
	}
	if !rootedIsRegular(finalStat) {
		return nil, fmt.Errorf("dataset file %s is not a regular file", file.finalPath)
	}
	return openRootedRegularFileAt(parentFD, base, file.finalPath)
}

func readPrivateFileAt(storage *privateStorage, file privateFile, buffer []byte, offset int64) (int, error) {
	handle, err := openPrivateReadFile(storage, file)
	if isNotExistError(err) {
		return 0, io.EOF
	}
	if err != nil {
		return 0, err
	}
	defer handle.Close()
	return storage.readFileAt(handle, buffer, offset)
}

func (s *privateStorage) readFileAt(file *os.File, buffer []byte, offset int64) (int, error) {
	if s.readAt != nil {
		return s.readAt(file, buffer, offset)
	}
	return file.ReadAt(buffer, offset)
}

func (s *privateStorage) readRepairSourceAt(file *os.File, buffer []byte, offset int64) (int, error) {
	if s.copyReadAt != nil {
		return s.copyReadAt(file, buffer, offset)
	}
	return s.readFileAt(file, buffer, offset)
}

func chmodRootedRegularFileAt(parentFD int, name string, mode os.FileMode) error {
	handle, err := openRootedFileAt(parentFD, name, unix.O_RDONLY, 0)
	if err != nil {
		return err
	}
	defer handle.Close()
	stat, err := rootedFstat(int(handle.Fd()))
	if err != nil {
		return err
	}
	if !rootedIsRegular(stat) {
		return fmt.Errorf("%s is not a regular file", name)
	}
	return unix.Fchmod(int(handle.Fd()), uint32(mode))
}

func (s *privateStorage) writePrivateFileAt(file privateFile, buffer []byte, offset int64) (int, error) {
	rootFD, err := s.fs.fd()
	if err != nil {
		return 0, err
	}
	parentFD, partBase, err := openRootedParentEnsureAt(rootFD, file.partRelative)
	if err != nil {
		return 0, err
	}
	defer unix.Close(parentFD)
	base := filepath.Base(file.finalRelative)
	partStat, partErr := rootedFstatat(parentFD, partBase)
	if partErr == nil {
		if !rootedIsRegular(partStat) {
			return 0, fmt.Errorf("private staging path %s is not a regular file", file.partPath)
		}
	} else if !isNotExistError(partErr) {
		return 0, partErr
	} else {
		finalStat, finalErr := rootedFstatat(parentFD, base)
		if finalErr == nil {
			if !rootedIsRegular(finalStat) {
				return 0, fmt.Errorf("dataset file %s is not a regular file", file.finalPath)
			}
			return 0, fmt.Errorf("refusing to write %s without private staging", file.finalPath)
		}
		if !isNotExistError(finalErr) {
			return 0, finalErr
		}
	}
	handle, err := openRootedFileAt(parentFD, partBase, unix.O_RDWR|unix.O_CREAT, 0o644)
	if err != nil {
		return 0, err
	}
	stat, statErr := rootedFstat(int(handle.Fd()))
	if statErr != nil {
		handle.Close()
		return 0, statErr
	}
	if !rootedIsRegular(stat) {
		handle.Close()
		return 0, fmt.Errorf("private staging path %s is not a regular file", file.partPath)
	}
	if stat.Nlink > 1 {
		handle.Close()
		return 0, fmt.Errorf("refusing to write shared private staging file %s", file.partPath)
	}
	written, writeErr := handle.WriteAt(buffer, offset)
	closeErr := handle.Close()
	if writeErr != nil {
		return written, writeErr
	}
	if closeErr != nil {
		return written, closeErr
	}
	return written, nil
}

type privateRepairHole struct {
	start int64
	end   int64
}

const (
	privateRepairCopyBlockSize    = 32 * 1024
	privateRepairCopyMinBlockSize = 4 * 1024
)

func appendPrivateRepairHole(holes *[]privateRepairHole, start, end int64) {
	if start >= end {
		return
	}
	if count := len(*holes); count > 0 && (*holes)[count-1].end == start {
		(*holes)[count-1].end = end
		return
	}
	*holes = append(*holes, privateRepairHole{start: start, end: end})
}

func isSourceReadFailure(err error) bool {
	return errors.Is(err, unix.EACCES) ||
		errors.Is(err, unix.EPERM) ||
		errors.Is(err, unix.EIO) ||
		errors.Is(err, unix.ENXIO) ||
		errors.Is(err, unix.ESTALE) ||
		errors.Is(err, unix.EOVERFLOW)
}

func writeFileAtFull(file *os.File, data []byte, offset int64) error {
	for len(data) > 0 {
		written, err := file.WriteAt(data, offset)
		if written > 0 {
			data = data[written:]
			offset += int64(written)
		}
		if err != nil {
			return err
		}
		if written == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

func (s *privateStorage) copyRepairSourceRange(
	part, source *os.File, file privateFile, start, end, blockSize int64, holes *[]privateRepairHole,
) error {
	buffer := make([]byte, blockSize)
	for offset := start; offset < end; {
		length := blockSize
		if remaining := end - offset; remaining < length {
			length = remaining
		}
		if file.pieceLength > 0 {
			torrentOffset := file.torrentOffset + offset
			if toBoundary := file.pieceLength - torrentOffset%file.pieceLength; toBoundary < length {
				length = toBoundary
			}
		}
		read, readErr := s.readRepairSourceAt(source, buffer[:length], offset)
		if read > 0 {
			if err := writeFileAtFull(part, buffer[:read], offset); err != nil {
				return err
			}
			offset += int64(read)
		}
		if readErr == nil {
			continue
		}
		if errors.Is(readErr, io.EOF) {
			appendPrivateRepairHole(holes, offset, end)
			return nil
		}
		if read > 0 {
			continue
		}
		if length > privateRepairCopyMinBlockSize {
			if err := s.copyRepairSourceRange(
				part, source, file, offset, offset+length, privateRepairCopyMinBlockSize, holes,
			); err != nil {
				return err
			}
		} else {
			appendPrivateRepairHole(holes, offset, offset+length)
		}
		offset += length
	}
	return nil
}

func (s *privateStorage) copyRepairSource(
	part, source *os.File, file privateFile, availableSize int64,
) ([]privateRepairHole, error) {
	var holes []privateRepairHole
	if availableSize > 0 {
		if err := s.copyRepairSourceRange(
			part, source, file, 0, availableSize, privateRepairCopyBlockSize, &holes,
		); err != nil {
			return nil, err
		}
	}
	if err := part.Truncate(availableSize); err != nil {
		return nil, err
	}
	return holes, nil
}

func (s *privateStorage) makePrivateCopyIfNeeded(file privateFile) ([]privateRepairHole, error) {
	if file.length == 0 {
		return nil, nil
	}
	parentFD, exists, err := s.fs.openExistingDirectory(filepath.Dir(file.finalRelative))
	if err != nil {
		return nil, fmt.Errorf("check dataset path for %s: %w", file.relativePath, err)
	}
	if !exists {
		return nil, nil
	}
	defer unix.Close(parentFD)
	base := filepath.Base(file.finalRelative)
	partBase := base + ".part"
	copyBase := partBase + ".copy"

	partStat, partErr := rootedFstatat(parentFD, partBase)
	partPresent := partErr == nil
	if partPresent {
		if !rootedIsRegular(partStat) {
			return nil, fmt.Errorf("private staging path %s is not a regular file", file.partPath)
		}
		if partStat.Nlink > 1 {
			if err := unix.Unlinkat(parentFD, partBase, 0); err != nil {
				return nil, fmt.Errorf("remove shared private staging file %s: %w", file.partPath, err)
			}
			partPresent = false
			if err := unix.Fsync(parentFD); err != nil {
				return nil, err
			}
		}
	} else if !isNotExistError(partErr) {
		return nil, partErr
	}
	if partPresent {
		if partStat.Size == file.length {
			finalStat, finalErr := rootedFstatat(parentFD, base)
			if finalErr == nil {
				if !rootedIsRegular(finalStat) {
					return nil, fmt.Errorf("dataset file %s is not a regular file", file.finalPath)
				}
				if err := unix.Unlinkat(parentFD, base, 0); err != nil {
					return nil, err
				}
				return nil, unix.Fsync(parentFD)
			}
			if !isNotExistError(finalErr) {
				return nil, finalErr
			}
			return nil, nil
		}
		finalStat, finalErr := rootedFstatat(parentFD, base)
		if isNotExistError(finalErr) {
			// Preserve partial download staging; complete pieces in it are still valid.
			return nil, nil
		}
		if finalErr != nil {
			return nil, finalErr
		}
		if !rootedIsRegular(finalStat) {
			return nil, fmt.Errorf("dataset file %s is not a regular file", file.finalPath)
		}
		if err := unix.Unlinkat(parentFD, partBase, 0); err != nil {
			return nil, err
		}
	}
	finalStat, finalErr := rootedFstatat(parentFD, base)
	if isNotExistError(finalErr) {
		return nil, nil
	}
	if finalErr != nil {
		return nil, finalErr
	}
	if !rootedIsRegular(finalStat) {
		return nil, fmt.Errorf("dataset file %s is not a regular file", file.finalPath)
	}
	if finalStat.Nlink <= 1 {
		if err := unix.Renameat(parentFD, base, parentFD, partBase); err != nil {
			return nil, fmt.Errorf("move private repair file %s: %w", file.finalPath, err)
		}
		if err := chmodRootedRegularFileAt(parentFD, partBase, 0o644); err != nil {
			return nil, err
		}
		return nil, unix.Fsync(parentFD)
	}
	copyStat, copyErr := rootedFstatat(parentFD, copyBase)
	if copyErr == nil {
		if !rootedIsRegular(copyStat) {
			return nil, fmt.Errorf("interrupted copy path %s is not a regular file", file.partPath+".copy")
		}
		if err := unix.Unlinkat(parentFD, copyBase, 0); err != nil {
			return nil, err
		}
	} else if !isNotExistError(copyErr) {
		return nil, copyErr
	}
	source, openErr := openRootedFileAt(parentFD, base, unix.O_RDONLY, 0)
	availableSize := finalStat.Size
	hasSource := openErr == nil
	if openErr != nil {
		if !isSourceReadFailure(openErr) {
			return nil, openErr
		}
		if availableSize > file.length {
			return nil, fmt.Errorf("dataset file %s size %d exceeds %d", file.finalPath, availableSize, file.length)
		}
	} else {
		sourceStat, err := rootedFstat(int(source.Fd()))
		if err != nil {
			source.Close()
			return nil, err
		}
		if !rootedIsRegular(sourceStat) {
			source.Close()
			return nil, fmt.Errorf("dataset file %s is not a regular file", file.finalPath)
		}
		if sourceStat.Size > file.length {
			source.Close()
			return nil, fmt.Errorf("dataset file %s size %d exceeds %d", file.finalPath, sourceStat.Size, file.length)
		}
		availableSize = sourceStat.Size
	}
	part, err := openRootedFileAt(parentFD, copyBase, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL, 0o644)
	if err != nil {
		if hasSource {
			source.Close()
		}
		return nil, err
	}
	removeOnError := func() {
		part.Close()
		_ = unix.Unlinkat(parentFD, copyBase, 0)
	}
	var holes []privateRepairHole
	if hasSource {
		var copyErr error
		holes, copyErr = s.copyRepairSource(part, source, file, availableSize)
		closeSourceErr := source.Close()
		if copyErr != nil {
			removeOnError()
			return nil, copyErr
		}
		if closeSourceErr != nil {
			removeOnError()
			return nil, closeSourceErr
		}
	} else {
		if err := part.Truncate(availableSize); err != nil {
			removeOnError()
			return nil, err
		}
		appendPrivateRepairHole(&holes, 0, file.length)
	}
	if err := part.Sync(); err != nil {
		removeOnError()
		return nil, err
	}
	if err := part.Close(); err != nil {
		_ = unix.Unlinkat(parentFD, copyBase, 0)
		return nil, err
	}
	if err := unix.Renameat(parentFD, copyBase, parentFD, partBase); err != nil {
		_ = unix.Unlinkat(parentFD, copyBase, 0)
		return nil, err
	}
	if err := unix.Fsync(parentFD); err != nil {
		return nil, err
	}
	if err := unix.Unlinkat(parentFD, base, 0); err != nil && !isNotExistError(err) {
		return nil, fmt.Errorf("release redundant final link %s: %w", file.finalPath, err)
	}
	if err := unix.Fsync(parentFD); err != nil {
		return nil, err
	}
	return holes, nil
}

func (s *privateStorage) prepareReusedFiles(infoHash string, info metainfo.Info) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	rootFD, err := s.fs.fd()
	if err != nil {
		return err
	}
	datasetDirectory := filepath.Join(s.root, infoHash)
	if directoryInfo, statErr := rootedFstatat(rootFD, infoHash); statErr == nil {
		if !rootedIsDirectory(directoryInfo) {
			return fmt.Errorf("dataset path %s is not a directory", datasetDirectory)
		}
	} else if !isNotExistError(statErr) {
		return statErr
	}
	needed := make(map[string]int64)
	type targetFile struct {
		relativePath  string
		contentHash   string
		finalRelative string
		partRelative  string
		length        int64
	}
	var targets []targetFile
	for fileInfo := range info.UpvertedV1Files() {
		relativePath, err := validatedTorrentRelativePath(fileInfo.BestPath())
		if err != nil {
			return err
		}
		if relativePath == "manifest" || fileInfo.Length == 0 {
			continue
		}
		relativeParts := strings.Split(relativePath, "/")
		contentHash := relativeParts[1]
		finalRelative := filepath.Join(infoHash, filepath.FromSlash(relativePath))
		partRelative := finalRelative + ".part"
		if rootedPathExists(rootFD, finalRelative) || rootedPathExists(rootFD, partRelative) {
			continue
		}
		needed[relativePath] = fileInfo.Length
		targets = append(targets, targetFile{
			relativePath:  relativePath,
			contentHash:   contentHash,
			finalRelative: finalRelative,
			partRelative:  partRelative,
			length:        fileInfo.Length,
		})
	}
	if len(targets) == 0 {
		return nil
	}
	candidates, err := s.buildContentCandidateIndex(infoHash, needed)
	if err != nil {
		return err
	}
	for _, target := range targets {
		for _, candidate := range candidates[target.relativePath] {
			if candidate.length != target.length {
				continue
			}
			if err := s.verifyRegularFileSHA256(candidate.relativePath, target.contentHash, target.length); err != nil {
				continue
			}
			if err := s.copyVerifiedFile(candidate.relativePath, target.partRelative, target.contentHash, target.length); err != nil {
				return fmt.Errorf("reuse local content for %s: %w", target.relativePath, err)
			}
			break
		}
	}
	return nil
}

func (s *privateStorage) buildContentCandidateIndex(
	excludeInfoHash string,
	needed map[string]int64,
) (map[string][]contentCandidate, error) {
	index := make(map[string][]contentCandidate)
	rootFD, err := s.fs.fd()
	if err != nil {
		return nil, err
	}
	names, err := readRootedDirectoryNames(rootFD)
	if err != nil {
		return nil, err
	}
	sort.Strings(names)
	for _, infoHash := range names {
		if infoHash == excludeInfoHash || !validInfoHash(infoHash) {
			continue
		}
		directoryStat, statErr := rootedFstatat(rootFD, infoHash)
		if statErr != nil || !rootedIsDirectory(directoryStat) {
			continue
		}
		info, complete, err := s.fs.datasetCompleteOnDisk(infoHash)
		if err != nil || !complete {
			continue
		}
		for fileInfo := range info.UpvertedV1Files() {
			relativePath, err := validatedTorrentRelativePath(fileInfo.BestPath())
			if err != nil || relativePath == "manifest" || fileInfo.Length == 0 {
				continue
			}
			if length, wanted := needed[relativePath]; !wanted || length != fileInfo.Length {
				continue
			}
			candidateRelative := filepath.Join(infoHash, filepath.FromSlash(relativePath))
			index[relativePath] = append(index[relativePath], contentCandidate{
				relativePath: candidateRelative,
				length:       fileInfo.Length,
			})
		}
	}
	return index, nil
}

func datasetTreeSafe(dirFD int) bool {
	names, err := readRootedDirectoryNames(dirFD)
	if err != nil {
		return false
	}
	for _, name := range names {
		stat, err := rootedFstatat(dirFD, name)
		if err != nil {
			return false
		}
		switch rootedModeType(stat) {
		case unix.S_IFLNK:
			return false
		case unix.S_IFDIR:
			subFD, err := unix.Openat(dirFD, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
			if err != nil {
				return false
			}
			safe := datasetTreeSafe(subFD)
			_ = unix.Close(subFD)
			if !safe {
				return false
			}
		default:
			if strings.HasSuffix(name, ".part") {
				return false
			}
		}
	}
	return true
}

func (r *rootFS) datasetCompleteOnDisk(infoHash string) (metainfo.Info, bool, error) {
	if !validInfoHash(infoHash) {
		return metainfo.Info{}, false, nil
	}
	rootFD, err := r.fd()
	if err != nil {
		return metainfo.Info{}, false, err
	}
	directoryStat, err := rootedFstatat(rootFD, infoHash)
	if err != nil {
		if isNotExistError(err) {
			return metainfo.Info{}, false, nil
		}
		return metainfo.Info{}, false, err
	}
	if !rootedIsDirectory(directoryStat) {
		return metainfo.Info{}, false, nil
	}
	info, err := r.localDatasetTorrentInfo(infoHash)
	if err != nil {
		return metainfo.Info{}, false, nil
	}
	directoryFD, err := openRootedDirectoryAt(rootFD, infoHash)
	if err != nil {
		return metainfo.Info{}, false, nil
	}
	safe := datasetTreeSafe(directoryFD)
	_ = unix.Close(directoryFD)
	if !safe {
		return metainfo.Info{}, false, nil
	}
	for fileInfo := range info.UpvertedV1Files() {
		relativePath, err := validatedTorrentRelativePath(fileInfo.BestPath())
		if err != nil {
			return metainfo.Info{}, false, nil
		}
		relative := filepath.Join(infoHash, filepath.FromSlash(relativePath))
		parentFD, base, err := openRootedParentAt(rootFD, relative)
		if err != nil {
			return metainfo.Info{}, false, nil
		}
		finalStat, statErr := rootedFstatat(parentFD, base)
		_ = unix.Close(parentFD)
		if statErr != nil || !rootedIsRegular(finalStat) || finalStat.Size != fileInfo.Length {
			return metainfo.Info{}, false, nil
		}
	}
	return info, true, nil
}

func datasetCompleteOnDisk(root, infoHash string) (metainfo.Info, bool, error) {
	fs := newRootFS(root, nil)
	defer fs.close()
	return fs.datasetCompleteOnDisk(infoHash)
}

func (s *privateStorage) copyVerifiedFile(
	sourceRelative, destinationRelative, expectedHash string,
	expectedLength int64,
) error {
	rootFD, err := s.fs.fd()
	if err != nil {
		return err
	}
	sourceParentFD, sourceBase, err := openRootedParentAt(rootFD, sourceRelative)
	if err != nil {
		return err
	}
	defer unix.Close(sourceParentFD)
	source, err := openRootedRegularFileAt(sourceParentFD, sourceBase, filepath.Join(s.root, sourceRelative))
	if err != nil {
		return err
	}
	defer source.Close()
	destinationParentFD, destinationBase, err := openRootedParentEnsureAt(rootFD, destinationRelative)
	if err != nil {
		return err
	}
	defer unix.Close(destinationParentFD)
	destination, err := openRootedFileAt(destinationParentFD, destinationBase, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	removeOnError := func() {
		destination.Close()
		_ = unix.Unlinkat(destinationParentFD, destinationBase, 0)
	}
	hasher := sha256.New()
	written, copyErr := io.Copy(io.MultiWriter(destination, hasher), source)
	if copyErr != nil {
		removeOnError()
		return copyErr
	}
	if written != expectedLength {
		removeOnError()
		return fmt.Errorf("reuse source %s size %d, want %d", filepath.Join(s.root, sourceRelative), written, expectedLength)
	}
	if hex.EncodeToString(hasher.Sum(nil)) != expectedHash {
		removeOnError()
		return fmt.Errorf("reuse source %s content hash mismatch", filepath.Join(s.root, sourceRelative))
	}
	// The copy is only staged for torrent verification; finalize fsyncs each staged file
	// before installing it, so syncing every reused file here would only add metadata latency.
	if err := destination.Close(); err != nil {
		_ = unix.Unlinkat(destinationParentFD, destinationBase, 0)
		return err
	}
	return nil
}

func verifyOpenFileSHA256(file *os.File, displayPath, expectedHash string, expectedLength int64) error {
	stat, err := rootedFstat(int(file.Fd()))
	if err != nil {
		return err
	}
	if !rootedIsRegular(stat) {
		return fmt.Errorf("%s is not a regular file", displayPath)
	}
	if stat.Size != expectedLength {
		return fmt.Errorf("%s size %d, want %d", displayPath, stat.Size, expectedLength)
	}
	hasher := sha256.New()
	written, err := io.Copy(hasher, file)
	if err != nil {
		return err
	}
	if written != expectedLength {
		return fmt.Errorf("%s read %d bytes, want %d", displayPath, written, expectedLength)
	}
	if hex.EncodeToString(hasher.Sum(nil)) != expectedHash {
		return fmt.Errorf("%s content hash mismatch", displayPath)
	}
	return nil
}

func (s *privateStorage) verifyRegularFileSHA256(relativePath, expectedHash string, expectedLength int64) error {
	rootFD, err := s.fs.fd()
	if err != nil {
		return err
	}
	parentFD, base, err := openRootedParentAt(rootFD, relativePath)
	if err != nil {
		return err
	}
	defer unix.Close(parentFD)
	displayPath := filepath.Join(s.root, relativePath)
	file, err := openRootedRegularFileAt(parentFD, base, displayPath)
	if err != nil {
		return err
	}
	defer file.Close()
	return verifyOpenFileSHA256(file, displayPath, expectedHash, expectedLength)
}

func verifyRegularFileSHA256(filePath, expectedHash string, expectedLength int64) error {
	file, err := os.OpenFile(filePath, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	defer file.Close()
	return verifyOpenFileSHA256(file, filePath, expectedHash, expectedLength)
}

func syncRootedRegularFileAt(parentFD int, name, displayPath string) error {
	file, err := openRootedRegularFileAt(parentFD, name, displayPath)
	if err != nil {
		return err
	}
	syncErr := file.Sync()
	closeErr := file.Close()
	return errors.Join(syncErr, closeErr)
}

func syncRootedDirectoryPath(rootFS *rootFS, relative string) error {
	rootFD, err := rootFS.fd()
	if err != nil {
		return err
	}
	directoryFD, err := openRootedDirectoryAt(rootFD, relative)
	if err != nil {
		return err
	}
	syncErr := unix.Fsync(directoryFD)
	closeErr := unix.Close(directoryFD)
	return errors.Join(syncErr, closeErr)
}

func (s *privateStorage) finalize(torrent *privateTorrent) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if torrent.evicted.Load() {
		return errors.New("dataset was evicted")
	}
	for _, file := range torrent.files {
		if file.contentHash == "" {
			if err := s.verifyPrivateFileLength(file, file.length); err != nil {
				return fmt.Errorf("verify manifest for %s: %w", torrent.infoHash, err)
			}
			continue
		}
		if file.length == 0 {
			emptySum := sha256.Sum256(nil)
			if hex.EncodeToString(emptySum[:]) != file.contentHash {
				return fmt.Errorf("empty content file %s has mismatched hash", file.relativePath)
			}
			continue
		}
		handle, err := openPrivateReadFile(s, file)
		if err != nil {
			return fmt.Errorf("verify %s: %w", file.relativePath, err)
		}
		verifyErr := verifyOpenFileSHA256(handle, file.finalPath, file.contentHash, file.length)
		closeErr := handle.Close()
		if verifyErr != nil {
			return fmt.Errorf("verify %s: %w", file.relativePath, verifyErr)
		}
		if closeErr != nil {
			return fmt.Errorf("verify %s: %w", file.relativePath, closeErr)
		}
	}
	needed := make(map[string]int64)
	for _, file := range torrent.files {
		if file.contentHash != "" && file.length > 0 {
			needed[file.relativePath] = file.length
		}
	}
	var linkCandidates map[string][]contentCandidate
	if len(needed) > 0 {
		var err error
		linkCandidates, err = s.buildContentCandidateIndex(torrent.infoHash, needed)
		if err != nil {
			return err
		}
	}
	rootFD, err := s.fs.fd()
	if err != nil {
		return err
	}
	touchedDirectories := make(map[string]struct{})
	for _, file := range torrent.files {
		parentRelative := filepath.Dir(file.finalRelative)
		touched, err := func() (bool, error) {
			parentFD, exists, err := s.fs.openExistingDirectory(parentRelative)
			if err != nil {
				return false, err
			}
			if !exists {
				if file.length != 0 {
					return false, fmt.Errorf("dataset %s is missing file %s", torrent.infoHash, file.relativePath)
				}
				if err := s.fs.ensureDirectory(parentRelative); err != nil {
					return false, err
				}
				parentFD, exists, err = s.fs.openExistingDirectory(parentRelative)
				if err != nil {
					return false, err
				}
				if !exists {
					return false, fmt.Errorf("dataset directory for %s is missing", file.relativePath)
				}
			}
			defer unix.Close(parentFD)
			base := filepath.Base(file.finalRelative)
			partBase := base + ".part"
			_, partExists, partErr := inspectRootedPrivateStagingFile(parentFD, partBase, file.partPath)
			if partErr != nil {
				return false, partErr
			}
			finalStat, finalErr := rootedFstatat(parentFD, base)
			finalExists := finalErr == nil
			if finalErr != nil && !isNotExistError(finalErr) {
				return false, finalErr
			}
			if finalExists && !rootedIsRegular(finalStat) {
				return false, fmt.Errorf("dataset path %s is not a regular file", file.finalPath)
			}
			switch {
			case partExists:
				if err := syncRootedRegularFileAt(parentFD, partBase, file.partPath); err != nil {
					return false, err
				}
				if file.contentHash != "" {
					linked := false
					for _, candidate := range linkCandidates[file.relativePath] {
						if candidate.length != file.length {
							continue
						}
						if err := s.verifyRegularFileSHA256(candidate.relativePath, file.contentHash, file.length); err != nil {
							continue
						}
						if err := replaceWithRootedHardLink(rootFD, candidate.relativePath, file.finalRelative, file.partRelative); err == nil {
							linked = true
							break
						}
					}
					if linked {
						return true, nil
					}
				}
				if err := unix.Renameat(parentFD, partBase, parentFD, base); err != nil {
					return false, fmt.Errorf("install %s: %w", file.relativePath, err)
				}
				if err := chmodRootedRegularFileAt(parentFD, base, 0o444); err != nil {
					return false, err
				}
				return true, nil
			case finalExists:
				if err := chmodRootedRegularFileAt(parentFD, base, 0o444); err != nil {
					return false, err
				}
				return false, nil
			case file.length == 0:
				empty, err := openRootedFileAt(parentFD, base, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL, 0o444)
				if err != nil {
					return false, err
				}
				closeErr := empty.Close()
				if closeErr != nil {
					return false, closeErr
				}
				return true, nil
			default:
				return false, fmt.Errorf("dataset %s is missing file %s", torrent.infoHash, file.relativePath)
			}
		}()
		if err != nil {
			return err
		}
		if touched {
			touchedDirectories[parentRelative] = struct{}{}
		}
	}
	for directory := range touchedDirectories {
		if err := syncRootedDirectoryPath(s.fs, directory); err != nil {
			return err
		}
	}
	return nil
}

func (s *privateStorage) verifyPrivateFileLength(file privateFile, expectedLength int64) error {
	handle, err := openPrivateReadFile(s, file)
	if err != nil {
		return err
	}
	defer handle.Close()
	stat, err := rootedFstat(int(handle.Fd()))
	if err != nil {
		return err
	}
	if !rootedIsRegular(stat) || stat.Size != expectedLength {
		return fmt.Errorf("%s has size %d, want %d", file.finalPath, stat.Size, expectedLength)
	}
	return nil
}

func replaceWithRootedHardLink(rootFD int, sourceRelative, finalRelative, partRelative string) error {
	sourceParentFD, sourceBase, err := openRootedParentAt(rootFD, sourceRelative)
	if err != nil {
		return err
	}
	defer unix.Close(sourceParentFD)
	sourceStat, err := rootedFstatat(sourceParentFD, sourceBase)
	if err != nil {
		return err
	}
	if !rootedIsRegular(sourceStat) {
		return fmt.Errorf("hard link source %s is not a regular file", sourceRelative)
	}
	finalParentFD, finalBase, err := openRootedParentAt(rootFD, finalRelative)
	if err != nil {
		return err
	}
	defer unix.Close(finalParentFD)
	tempFile, tempBase, err := openRootedTempFileAt(finalParentFD, ".elephant-link-")
	if err != nil {
		return err
	}
	if err := tempFile.Close(); err != nil {
		_ = unix.Unlinkat(finalParentFD, tempBase, 0)
		return err
	}
	if err := unix.Unlinkat(finalParentFD, tempBase, 0); err != nil {
		return err
	}
	if err := unix.Linkat(sourceParentFD, sourceBase, finalParentFD, tempBase, 0); err != nil {
		return err
	}
	if err := unix.Renameat(finalParentFD, tempBase, finalParentFD, finalBase); err != nil {
		_ = unix.Unlinkat(finalParentFD, tempBase, 0)
		return err
	}
	partBase := filepath.Base(partRelative)
	if err := unix.Unlinkat(finalParentFD, partBase, 0); err != nil && !isNotExistError(err) {
		return err
	}
	return nil
}

func ownedDatasetDirectoryExists(root, infoHash string) bool {
	fs := newRootFS(root, nil)
	defer fs.close()
	return fs.ownedDatasetDirectoryExists(infoHash)
}

func (r *rootFS) localDatasetTorrentInfo(infoHash string) (metainfo.Info, error) {
	data, found, err := r.readRegularFileBounded(torrentRelativePath(infoHash), maxTorrentBytes)
	if err != nil {
		return metainfo.Info{}, err
	}
	if !found {
		return metainfo.Info{}, os.ErrNotExist
	}
	metaInfo, err := torrentmeta.DecodeMetaInfo(data)
	if err != nil {
		return metainfo.Info{}, err
	}
	if len(metaInfo.InfoBytes) == 0 || metaInfo.HashInfoBytes().HexString() != infoHash {
		return metainfo.Info{}, errors.New("torrent info hash does not match dataset")
	}
	info, err := torrentmeta.DecodeInfo(metaInfo)
	if err != nil {
		return metainfo.Info{}, err
	}
	if _, err := parseTorrentInfo(data, infoHash, info.BestName()); err != nil {
		return metainfo.Info{}, err
	}
	return info, nil
}

func localDatasetTorrentInfo(root, infoHash string) (metainfo.Info, error) {
	fs := newRootFS(root, nil)
	defer fs.close()
	return fs.localDatasetTorrentInfo(infoHash)
}

func removeOwnedDatasetDirectory(root, infoHash string) error {
	fs := newRootFS(root, nil)
	defer fs.close()
	return fs.removeOwnedDatasetDirectory(infoHash)
}

func validateTorrentFileRemoval(root, infoHash string) (string, error) {
	fs := newRootFS(root, nil)
	defer fs.close()
	exists, err := fs.validateTorrentFileRemoval(infoHash)
	if err != nil || !exists {
		return "", err
	}
	return torrentPath(root, infoHash), nil
}

func removeTorrentFile(root, infoHash string) error {
	fs := newRootFS(root, nil)
	defer fs.close()
	return fs.removeTorrentFile(infoHash)
}
