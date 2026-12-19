package published

import (
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/anacrolix/torrent/metainfo"
	"golang.org/x/sys/unix"

	"github.com/skorokithakis/elephant/internal/torrentmeta"
)

type torrentRef struct {
	ID       int64
	InfoHash string
	Name     string
}

type torrentCacheEntry struct {
	infoHash string
	name     string
	info     os.FileInfo
	size     int64
}

// ReadTorrentFile reads and validates a dataset's torrent file without blocking on FIFOs or
// following symlinks.
func ReadTorrentFile(torrentDir string, dataset Dataset) ([]byte, *metainfo.MetaInfo, error) {
	torrentPath := filepath.Join(torrentDir, dataset.Name+".torrent")
	data, metaInfo, _, err := readTorrentFile(torrentPath, dataset.InfoHash, dataset.Name)
	return data, metaInfo, err
}

func readTorrentFile(torrentPath, infoHash, name string) ([]byte, *metainfo.MetaInfo, os.FileInfo, error) {
	fd, err := unix.Open(torrentPath, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("open torrent %s: %w", torrentPath, err)
	}
	file := os.NewFile(uintptr(fd), torrentPath)
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, nil, nil, fmt.Errorf("stat torrent %s: %w", torrentPath, err)
	}
	if !info.Mode().IsRegular() {
		file.Close()
		return nil, nil, nil, fmt.Errorf("torrent %s is not a regular file", torrentPath)
	}
	if info.Size() > torrentmeta.MaxTorrentBytes {
		file.Close()
		return nil, nil, nil, fmt.Errorf("torrent %s is larger than %d bytes", torrentPath, torrentmeta.MaxTorrentBytes)
	}
	data, err := io.ReadAll(io.LimitReader(file, torrentmeta.MaxTorrentBytes+1))
	closeErr := file.Close()
	if err != nil {
		return nil, nil, nil, fmt.Errorf("read torrent %s: %w", torrentPath, err)
	}
	if closeErr != nil {
		return nil, nil, nil, fmt.Errorf("close torrent %s: %w", torrentPath, closeErr)
	}
	if int64(len(data)) > torrentmeta.MaxTorrentBytes {
		return nil, nil, nil, fmt.Errorf("torrent %s is larger than %d bytes", torrentPath, torrentmeta.MaxTorrentBytes)
	}
	_, metaInfo, err := torrentmeta.ParseTorrent(data, infoHash, name)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("torrent %s: %w", torrentPath, err)
	}
	return data, metaInfo, info, nil
}

func (s *Store) loadTorrentFiles(refs []torrentRef) []torrentFile {
	if s.torrentDir == "" {
		return nil
	}
	if s.torrentCache == nil {
		s.torrentCache = make(map[int64]torrentCacheEntry)
	}
	files := make([]torrentFile, len(refs))
	nextCache := make(map[int64]torrentCacheEntry, len(refs))
	for index, ref := range refs {
		torrentPath := filepath.Join(s.torrentDir, ref.Name+".torrent")
		info, err := os.Lstat(torrentPath)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		if cached, found := s.torrentCache[ref.ID]; found &&
			cached.infoHash == ref.InfoHash && cached.name == ref.Name &&
			sameFileInfo(cached.info, info) {
			nextCache[ref.ID] = cached
			files[index] = torrentFile{size: cached.size, available: true}
			continue
		}
		data, _, openedInfo, err := readTorrentFile(torrentPath, ref.InfoHash, ref.Name)
		if err != nil {
			files[index] = torrentFile{size: info.Size(), available: false}
			continue
		}
		size := int64(len(data))
		cachedInfo := openedInfo
		if cachedInfo == nil {
			cachedInfo = info
		}
		cached := torrentCacheEntry{
			infoHash: ref.InfoHash,
			name:     ref.Name,
			info:     cachedInfo,
			size:     size,
		}
		nextCache[ref.ID] = cached
		files[index] = torrentFile{size: size, available: true}
	}
	s.torrentCache = nextCache
	return files
}

func sameFileInfo(left, right os.FileInfo) bool {
	if left == nil || right == nil {
		return false
	}
	return left.Mode() == right.Mode() &&
		left.Size() == right.Size() &&
		left.ModTime().Equal(right.ModTime()) &&
		os.SameFile(left, right) &&
		sameFileChangeTime(left, right)
}
