package client

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

type rootFS struct {
	root      string
	directory *os.File
	owned     bool
	openErr   error
}

func newRootFS(root string, directory *os.File) *rootFS {
	if directory != nil {
		return &rootFS{root: root, directory: directory}
	}
	opened, err := os.OpenFile(root, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return &rootFS{root: root, openErr: err}
	}
	return &rootFS{root: root, directory: opened, owned: true}
}

func (r *rootFS) fd() (int, error) {
	if r.openErr != nil {
		return 0, r.openErr
	}
	if r.directory == nil {
		return 0, errors.New("storage root directory is not open")
	}
	return int(r.directory.Fd()), nil
}

func (r *rootFS) close() error {
	if !r.owned || r.directory == nil {
		return nil
	}
	directory := r.directory
	r.directory = nil
	return directory.Close()
}

func rootedComponents(relative string) ([]string, error) {
	if relative == "" {
		return nil, errors.New("empty storage path")
	}
	if filepath.IsAbs(relative) {
		return nil, fmt.Errorf("storage path %s is absolute", relative)
	}
	parts := strings.Split(relative, string(filepath.Separator))
	components := make([]string, 0, len(parts))
	for _, part := range parts {
		if part == "" || part == "." {
			continue
		}
		if part == ".." {
			return nil, fmt.Errorf("storage path %s escapes storage root", relative)
		}
		components = append(components, part)
	}
	return components, nil
}

func openRootedDirectoryAt(rootFD int, relative string) (int, error) {
	components, err := rootedComponents(relative)
	if err != nil {
		return 0, err
	}
	flags := unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC
	current, err := unix.Openat(rootFD, ".", flags, 0)
	if err != nil {
		return 0, err
	}
	for _, component := range components {
		next, openErr := unix.Openat(current, component, flags, 0)
		unix.Close(current)
		if openErr != nil {
			return 0, openErr
		}
		current = next
	}
	return current, nil
}

func openRootedExistingDirectoryAt(rootFD int, relative string) (int, bool, error) {
	fd, err := openRootedDirectoryAt(rootFD, relative)
	if isNotExistError(err) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return fd, true, nil
}

func openRootedDirectoryEnsureAt(rootFD int, relative string) (int, error) {
	components, err := rootedComponents(relative)
	if err != nil {
		return 0, err
	}
	flags := unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC
	current, err := unix.Openat(rootFD, ".", flags, 0)
	if err != nil {
		return 0, err
	}
	for _, component := range components {
		next, openErr := unix.Openat(current, component, flags, 0)
		if openErr == nil {
			unix.Close(current)
			current = next
			continue
		}
		if !isNotExistError(openErr) {
			unix.Close(current)
			return 0, openErr
		}
		mkdirErr := unix.Mkdirat(current, component, 0o755)
		if mkdirErr != nil && !errors.Is(mkdirErr, unix.EEXIST) {
			unix.Close(current)
			return 0, mkdirErr
		}
		if mkdirErr == nil {
			if syncErr := unix.Fsync(current); syncErr != nil {
				unix.Close(current)
				return 0, syncErr
			}
		}
		next, openErr = unix.Openat(current, component, flags, 0)
		unix.Close(current)
		if openErr != nil {
			return 0, openErr
		}
		current = next
	}
	return current, nil
}

func openRootedParentAt(rootFD int, relativePath string) (int, string, error) {
	components, err := rootedComponents(relativePath)
	if err != nil {
		return 0, "", err
	}
	if len(components) == 0 {
		return 0, "", fmt.Errorf("storage path %s names the storage root", relativePath)
	}
	base := components[len(components)-1]
	parentRelative := "."
	if len(components) > 1 {
		parentRelative = filepath.Join(components[:len(components)-1]...)
	}
	parentFD, err := openRootedDirectoryAt(rootFD, parentRelative)
	if err != nil {
		return 0, "", err
	}
	return parentFD, base, nil
}

func openRootedParentEnsureAt(rootFD int, relativePath string) (int, string, error) {
	components, err := rootedComponents(relativePath)
	if err != nil {
		return 0, "", err
	}
	if len(components) == 0 {
		return 0, "", fmt.Errorf("storage path %s names the storage root", relativePath)
	}
	base := components[len(components)-1]
	parentRelative := "."
	if len(components) > 1 {
		parentRelative = filepath.Join(components[:len(components)-1]...)
	}
	parentFD, err := openRootedDirectoryEnsureAt(rootFD, parentRelative)
	if err != nil {
		return 0, "", err
	}
	return parentFD, base, nil
}

func isNotExistError(err error) bool {
	return errors.Is(err, unix.ENOENT) || errors.Is(err, os.ErrNotExist)
}

func rootedFstatat(dirFD int, name string) (unix.Stat_t, error) {
	var stat unix.Stat_t
	err := unix.Fstatat(dirFD, name, &stat, unix.AT_SYMLINK_NOFOLLOW)
	return stat, err
}

func rootedFstat(fd int) (unix.Stat_t, error) {
	var stat unix.Stat_t
	err := unix.Fstat(fd, &stat)
	return stat, err
}

func rootedModeType(stat unix.Stat_t) uint32 {
	return uint32(stat.Mode) & uint32(unix.S_IFMT)
}

func rootedIsRegular(stat unix.Stat_t) bool {
	return rootedModeType(stat) == unix.S_IFREG
}

func rootedIsDirectory(stat unix.Stat_t) bool {
	return rootedModeType(stat) == unix.S_IFDIR
}

func openRootedFileAt(dirFD int, name string, flags int, mode os.FileMode) (*os.File, error) {
	fd, err := unix.Openat(dirFD, name, flags|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, uint32(mode))
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), name), nil
}

const metadataStagingPrefix = ".elephant-metadata-"

func isGeneratedMetadataStagingSuffix(suffix string) bool {
	return len(suffix) == 24 && validLowerHex(suffix, 24)
}

func isLegacyStagingSuffix(suffix string) bool {
	if isGeneratedMetadataStagingSuffix(suffix) {
		return true
	}
	value, err := strconv.ParseUint(suffix, 10, 32)
	if err != nil {
		return false
	}
	return strconv.FormatUint(value, 10) == suffix
}

func isAbandonedMetadataStagingName(name string) bool {
	if strings.HasPrefix(name, metadataStagingPrefix) {
		return isGeneratedMetadataStagingSuffix(strings.TrimPrefix(name, metadataStagingPrefix))
	}
	// Recognize temporary files created by earlier staging implementations so upgrades
	// can reclaim them without deleting unrelated hidden files.
	if strings.HasPrefix(name, ".elephant-") {
		return isLegacyStagingSuffix(strings.TrimPrefix(name, ".elephant-"))
	}
	return false
}

func reconcileAbandonedMetadataStaging(rootFD int) error {
	names, err := readRootedDirectoryNames(rootFD)
	if err != nil {
		return err
	}
	removedRoot := false
	for _, name := range names {
		if !isAbandonedMetadataStagingName(name) {
			continue
		}
		stat, statErr := rootedFstatat(rootFD, name)
		if isNotExistError(statErr) {
			continue
		}
		if statErr != nil {
			return statErr
		}
		if !rootedIsRegular(stat) {
			continue
		}
		if err := unix.Unlinkat(rootFD, name, 0); err != nil && !isNotExistError(err) {
			return err
		}
		removedRoot = true
	}
	if removedRoot {
		if err := unix.Fsync(rootFD); err != nil {
			return err
		}
	}
	torrentsFD, exists, err := openRootedExistingDirectoryAt(rootFD, TorrentsDirName)
	if err != nil {
		return fmt.Errorf("reconcile torrent metadata directory: %w", err)
	}
	if !exists {
		return nil
	}
	defer unix.Close(torrentsFD)
	names, err = readRootedDirectoryNames(torrentsFD)
	if err != nil {
		return err
	}
	removedTorrents := false
	for _, name := range names {
		if !isAbandonedMetadataStagingName(name) {
			continue
		}
		stat, statErr := rootedFstatat(torrentsFD, name)
		if isNotExistError(statErr) {
			continue
		}
		if statErr != nil {
			return statErr
		}
		if !rootedIsRegular(stat) {
			continue
		}
		if err := unix.Unlinkat(torrentsFD, name, 0); err != nil && !isNotExistError(err) {
			return err
		}
		removedTorrents = true
	}
	if removedTorrents {
		return unix.Fsync(torrentsFD)
	}
	return nil
}

func inspectRootedPrivateStagingFile(parentFD int, name, displayPath string) (unix.Stat_t, bool, error) {
	file, err := openRootedFileAt(parentFD, name, unix.O_RDONLY, 0)
	if isNotExistError(err) {
		return unix.Stat_t{}, false, nil
	}
	if err != nil {
		return unix.Stat_t{}, true, fmt.Errorf("private staging path %s is not a regular file: %w", displayPath, err)
	}
	defer file.Close()
	stat, err := rootedFstat(int(file.Fd()))
	if err != nil {
		return unix.Stat_t{}, true, err
	}
	if !rootedIsRegular(stat) {
		return stat, true, fmt.Errorf("private staging path %s is not a regular file", displayPath)
	}
	if stat.Nlink > 1 {
		return stat, true, fmt.Errorf("private staging path %s is shared", displayPath)
	}
	return stat, true, nil
}

func restoreRootedPrivateStagingWritePermission(parentFD int, name, displayPath string) error {
	file, err := openRootedFileAt(parentFD, name, unix.O_RDONLY, 0)
	if err != nil {
		return err
	}
	defer file.Close()
	stat, err := rootedFstat(int(file.Fd()))
	if err != nil {
		return err
	}
	if !rootedIsRegular(stat) {
		return fmt.Errorf("private staging path %s is not a regular file", displayPath)
	}
	if stat.Nlink != 1 {
		return fmt.Errorf("private staging path %s is shared", displayPath)
	}
	mode := uint32(stat.Mode) & 0o7777
	if mode&uint32(unix.S_IWUSR) != 0 {
		return nil
	}
	return unix.Fchmod(int(file.Fd()), mode|uint32(unix.S_IWUSR))
}

func openRootedTempFileAt(dirFD int, prefix string) (*os.File, string, error) {
	for attempt := 0; attempt < 100; attempt++ {
		var random [12]byte
		if _, err := rand.Read(random[:]); err != nil {
			return nil, "", err
		}
		name := prefix + hex.EncodeToString(random[:])
		file, err := openRootedFileAt(dirFD, name, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL, 0o600)
		if errors.Is(err, unix.EEXIST) {
			continue
		}
		if err != nil {
			return nil, "", err
		}
		return file, name, nil
	}
	return nil, "", errors.New("could not create a unique temporary file")
}

func readRootedDirectoryNames(dirFD int) ([]string, error) {
	duplicate, err := unix.Openat(dirFD, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	directory := os.NewFile(uintptr(duplicate), ".")
	names, readErr := directory.Readdirnames(-1)
	closeErr := directory.Close()
	if readErr != nil {
		return nil, readErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	return names, nil
}

func rootedPathExists(rootFD int, relative string) bool {
	parentFD, base, err := openRootedParentAt(rootFD, relative)
	if err != nil {
		return false
	}
	defer unix.Close(parentFD)
	_, err = rootedFstatat(parentFD, base)
	return err == nil
}

func (r *rootFS) openExistingDirectory(relative string) (int, bool, error) {
	rootFD, err := r.fd()
	if err != nil {
		return 0, false, err
	}
	return openRootedExistingDirectoryAt(rootFD, relative)
}

func (r *rootFS) ensureDirectory(relative string) error {
	rootFD, err := r.fd()
	if err != nil {
		return err
	}
	fd, err := openRootedDirectoryEnsureAt(rootFD, relative)
	if err != nil {
		return err
	}
	return unix.Close(fd)
}

func (r *rootFS) regularFileSize(relative string) int64 {
	rootFD, err := r.fd()
	if err != nil {
		return 0
	}
	parentFD, base, err := openRootedParentAt(rootFD, relative)
	if err != nil {
		return 0
	}
	defer unix.Close(parentFD)
	stat, err := rootedFstatat(parentFD, base)
	if err != nil || !rootedIsRegular(stat) {
		return 0
	}
	return stat.Size
}

func (r *rootFS) readRegularFileBounded(relative string, maxBytes int64) ([]byte, bool, error) {
	rootFD, err := r.fd()
	if err != nil {
		return nil, false, err
	}
	parentFD, base, err := openRootedParentAt(rootFD, relative)
	if isNotExistError(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	defer unix.Close(parentFD)
	stat, err := rootedFstatat(parentFD, base)
	if isNotExistError(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if !rootedIsRegular(stat) {
		return nil, false, nil
	}
	file, err := openRootedFileAt(parentFD, base, unix.O_RDONLY, 0)
	if err != nil {
		if isNotExistError(err) || errors.Is(err, unix.ELOOP) {
			return nil, false, nil
		}
		return nil, false, err
	}
	defer file.Close()
	fileStat, err := rootedFstat(int(file.Fd()))
	if err != nil {
		return nil, false, err
	}
	if !rootedIsRegular(fileStat) {
		return nil, false, nil
	}
	data, err := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err != nil {
		return nil, false, err
	}
	if int64(len(data)) > maxBytes {
		return nil, true, fmt.Errorf("%s is larger than %d bytes", filepath.Join(r.root, relative), maxBytes)
	}
	return data, true, nil
}

func (r *rootFS) ownedDatasetDirectoryExists(infoHash string) bool {
	if !validInfoHash(infoHash) {
		return false
	}
	rootFD, err := r.fd()
	if err != nil {
		return false
	}
	stat, err := rootedFstatat(rootFD, infoHash)
	if err != nil {
		return false
	}
	return rootedIsDirectory(stat)
}

func (r *rootFS) validateWantedDatasetDestination(infoHash string) error {
	if !validInfoHash(infoHash) {
		return fmt.Errorf("invalid dataset info hash %q", infoHash)
	}
	rootFD, err := r.fd()
	if err != nil {
		return err
	}
	stat, err := rootedFstatat(rootFD, infoHash)
	if isNotExistError(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !rootedIsDirectory(stat) {
		return fmt.Errorf("wanted dataset path %s is obstructed", filepath.Join(r.root, infoHash))
	}
	return nil
}

func validateDatasetNestedDestinations(r *rootFS, infoHash string, relativePaths []string) error {
	rootFD, err := r.fd()
	if err != nil {
		return err
	}
	if err := r.validateWantedDatasetDestination(infoHash); err != nil {
		return err
	}
	for _, relativePath := range relativePaths {
		destinationRelative := filepath.Join(infoHash, filepath.FromSlash(relativePath))
		parentFD, base, err := openRootedParentAt(rootFD, destinationRelative)
		if err != nil {
			if isNotExistError(err) {
				continue
			}
			return fmt.Errorf("wanted dataset destination %s is obstructed: %w", filepath.Join(r.root, destinationRelative), err)
		}
		finalStat, finalErr := rootedFstatat(parentFD, base)
		if finalErr == nil && !rootedIsRegular(finalStat) {
			unix.Close(parentFD)
			return fmt.Errorf("wanted dataset destination %s is obstructed", filepath.Join(r.root, filepath.Dir(destinationRelative), base))
		}
		if finalErr != nil && !isNotExistError(finalErr) {
			unix.Close(parentFD)
			return fmt.Errorf("check wanted dataset destination %s: %w", filepath.Join(r.root, filepath.Dir(destinationRelative), base), finalErr)
		}
		if _, _, partErr := inspectRootedPrivateStagingFile(parentFD, base+".part", filepath.Join(r.root, filepath.Dir(destinationRelative), base+".part")); partErr != nil {
			unix.Close(parentFD)
			return fmt.Errorf("wanted dataset destination %s is obstructed: %w", filepath.Join(r.root, filepath.Dir(destinationRelative), base+".part"), partErr)
		}
		unix.Close(parentFD)
	}
	return nil
}

func removeRootedDirectoryTreeAt(parentFD int, name string) error {
	directoryFD, err := unix.Openat(parentFD, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	names, readErr := readRootedDirectoryNames(directoryFD)
	if readErr != nil {
		unix.Close(directoryFD)
		return readErr
	}
	for _, entry := range names {
		if entry == "." || entry == ".." {
			continue
		}
		stat, statErr := rootedFstatat(directoryFD, entry)
		if isNotExistError(statErr) {
			continue
		}
		if statErr != nil {
			unix.Close(directoryFD)
			return statErr
		}
		if rootedIsDirectory(stat) {
			if err := removeRootedDirectoryTreeAt(directoryFD, entry); err != nil {
				unix.Close(directoryFD)
				return err
			}
			continue
		}
		if err := unix.Unlinkat(directoryFD, entry, 0); err != nil && !isNotExistError(err) {
			unix.Close(directoryFD)
			return err
		}
	}
	closeErr := unix.Close(directoryFD)
	if closeErr != nil {
		return closeErr
	}
	return unix.Unlinkat(parentFD, name, unix.AT_REMOVEDIR)
}

func (r *rootFS) removeOwnedDatasetDirectory(infoHash string) error {
	if !validInfoHash(infoHash) {
		return fmt.Errorf("invalid dataset info hash %q", infoHash)
	}
	rootFD, err := r.fd()
	if err != nil {
		return err
	}
	stat, err := rootedFstatat(rootFD, infoHash)
	if isNotExistError(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !rootedIsDirectory(stat) {
		return fmt.Errorf("refusing to remove non-directory dataset path %s", filepath.Join(r.root, infoHash))
	}
	if err := removeRootedDirectoryTreeAt(rootFD, infoHash); err != nil {
		return fmt.Errorf("remove dataset directory %s: %w", filepath.Join(r.root, infoHash), err)
	}
	if err := unix.Fsync(rootFD); err != nil {
		return fmt.Errorf("sync storage directory after removing %s: %w", infoHash, err)
	}
	return nil
}

func (r *rootFS) validateTorrentFileRemoval(infoHash string) (bool, error) {
	if !validInfoHash(infoHash) {
		return false, fmt.Errorf("invalid dataset info hash %q", infoHash)
	}
	rootFD, err := r.fd()
	if err != nil {
		return false, err
	}
	torrentsFD, exists, err := openRootedExistingDirectoryAt(rootFD, TorrentsDirName)
	if err != nil {
		return false, fmt.Errorf("torrent metadata path %s is not a directory", filepath.Join(r.root, TorrentsDirName))
	}
	if !exists {
		return false, nil
	}
	defer unix.Close(torrentsFD)
	fileName := infoHash + ".torrent"
	stat, err := rootedFstatat(torrentsFD, fileName)
	if isNotExistError(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !rootedIsRegular(stat) {
		return false, fmt.Errorf("refusing to remove non-regular torrent metadata %s", filepath.Join(r.root, TorrentsDirName, fileName))
	}
	return true, nil
}

func (r *rootFS) removeTorrentFile(infoHash string) error {
	exists, err := r.validateTorrentFileRemoval(infoHash)
	if err != nil || !exists {
		return err
	}
	rootFD, err := r.fd()
	if err != nil {
		return err
	}
	torrentsFD, exists, err := openRootedExistingDirectoryAt(rootFD, TorrentsDirName)
	if err != nil || !exists {
		return err
	}
	defer unix.Close(torrentsFD)
	if err := unix.Unlinkat(torrentsFD, infoHash+".torrent", 0); err != nil && !isNotExistError(err) {
		return err
	}
	return nil
}
