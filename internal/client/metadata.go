package client

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/anacrolix/torrent/metainfo"
	"golang.org/x/sys/unix"

	"github.com/skorokithakis/elephant/internal/operator"
)

const (
	// IndexFileName is the client's persisted copy of the active dataset index.
	IndexFileName = "index"
	// OperatorKeyFileName is the pinned operator public key in a storage directory.
	OperatorKeyFileName = "operator-key"
	// TorrentsDirName holds validated .torrent files downloaded from the server.
	TorrentsDirName = "torrents"
	// StateFileName holds persistent per-dataset quota and unwanted marks.
	StateFileName = "state.json"

	maxIndexBytes           = 4 << 20
	maxIndexDatasets        = 100_000
	maxTorrentBytes         = 4 << 20
	maxTorrentFiles         = 100_000
	maxTorrentPieceLength   = 1 << 30
	maxDatasetNameBytes     = 255
	maxOperatorKeyFileBytes = 256
	maxStateBytes           = 16 << 20
	metadataFraction        = 10
	minMetadataAllowance    = 4 << 10
	maxMetadataAllowance    = 64 << 20
)

func metadataAllowance(totalBytes int64) int64 {
	if totalBytes <= 0 {
		return 0
	}
	allowance := totalBytes / metadataFraction
	if allowance < minMetadataAllowance {
		allowance = minMetadataAllowance
	}
	if allowance > maxMetadataAllowance {
		allowance = maxMetadataAllowance
	}
	if allowance > totalBytes {
		allowance = totalBytes
	}
	return allowance
}

func datasetBudget(totalBytes int64) int64 {
	return totalBytes - metadataAllowance(totalBytes)
}

func validInfoHash(infoHash string) bool {
	return validLowerHex(infoHash, 40)
}

func validSHA256(value string) bool {
	return validLowerHex(value, 64)
}

func validLowerHex(value string, expectedLength int) bool {
	if len(value) != expectedLength {
		return false
	}
	for index := 0; index < len(value); index++ {
		character := value[index]
		if (character < '0' || character > '9') && (character < 'a' || character > 'f') {
			return false
		}
	}
	return true
}

func validDatasetName(name string) bool {
	if name == "" || len(name) > maxDatasetNameBytes || name == "." || name == ".." {
		return false
	}
	if !isASCIIAlphanumeric(name[0]) {
		return false
	}
	for index := 1; index < len(name); index++ {
		character := name[index]
		if !isASCIIAlphanumeric(character) && character != '-' && character != '_' && character != '.' {
			return false
		}
	}
	return true
}

func isASCIIAlphanumeric(character byte) bool {
	return (character >= 'a' && character <= 'z') ||
		(character >= 'A' && character <= 'Z') ||
		(character >= '0' && character <= '9')
}

func indexSHA256(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func parseIndex(data []byte) (map[string]string, error) {
	if len(data) > maxIndexBytes {
		return nil, fmt.Errorf("index is larger than %d bytes", maxIndexBytes)
	}
	datasets := make(map[string]string)
	if len(data) == 0 {
		return datasets, nil
	}
	if data[len(data)-1] != '\n' {
		return nil, errors.New("index does not end with a newline")
	}
	lines := bytes.Split(data[:len(data)-1], []byte{'\n'})
	if len(lines) > maxIndexDatasets {
		return nil, fmt.Errorf("index has %d entries, more than %d", len(lines), maxIndexDatasets)
	}
	previousHash := ""
	for lineNumber, line := range lines {
		separator := bytes.IndexByte(line, ' ')
		if separator < 0 {
			return nil, fmt.Errorf("index line %d has no separator", lineNumber+1)
		}
		infoHash := string(line[:separator])
		name := string(line[separator+1:])
		if !validInfoHash(infoHash) {
			return nil, fmt.Errorf("index line %d has invalid info hash", lineNumber+1)
		}
		if !validDatasetName(name) {
			return nil, fmt.Errorf("index line %d has invalid dataset name", lineNumber+1)
		}
		if previousHash != "" && infoHash <= previousHash {
			return nil, fmt.Errorf("index is not sorted by unique info hash at line %d", lineNumber+1)
		}
		previousHash = infoHash
		datasets[infoHash] = name
	}
	return datasets, nil
}

func validateTorrent(data []byte, expectedInfoHash, expectedName string) error {
	_, err := parseTorrentInfo(data, expectedInfoHash, expectedName)
	return err
}

func parseTorrentInfo(data []byte, expectedInfoHash, expectedName string) (metainfo.Info, error) {
	metaInfo, err := metainfo.Load(bytes.NewReader(data))
	if err != nil {
		return metainfo.Info{}, fmt.Errorf("parse torrent: %w", err)
	}
	if len(metaInfo.InfoBytes) == 0 {
		return metainfo.Info{}, errors.New("torrent has no info dictionary")
	}
	if metaInfo.HashInfoBytes().HexString() != expectedInfoHash {
		return metainfo.Info{}, errors.New("torrent info hash does not match the dataset")
	}
	if len(metaInfo.UrlList) != 0 {
		return metainfo.Info{}, errors.New("torrent web seeds are not supported")
	}
	if len(metaInfo.Nodes) != 0 {
		return metainfo.Info{}, errors.New("torrent embedded DHT nodes are not supported")
	}
	if len(metaInfo.AnnounceList) != 0 {
		return metainfo.Info{}, errors.New("torrent tracker lists are not supported")
	}
	if err := validateTrackerURL(metaInfo.Announce); err != nil {
		return metainfo.Info{}, err
	}
	info, err := metaInfo.UnmarshalInfo()
	if err != nil {
		return metainfo.Info{}, fmt.Errorf("decode torrent info: %w", err)
	}
	if !info.HasV1() || info.HasV2() {
		return metainfo.Info{}, errors.New("torrent is not BitTorrent v1")
	}
	if len(info.Files) == 0 {
		return metainfo.Info{}, errors.New("torrent is not a multi-file dataset")
	}
	if info.BestName() != expectedName || !validDatasetName(info.BestName()) {
		return metainfo.Info{}, errors.New("torrent name does not match the index")
	}
	if info.PieceLength <= 0 || info.PieceLength > maxTorrentPieceLength {
		return metainfo.Info{}, errors.New("torrent has an invalid piece length")
	}
	if len(info.Files) > maxTorrentFiles {
		return metainfo.Info{}, fmt.Errorf("torrent has %d files, more than %d", len(info.Files), maxTorrentFiles)
	}
	if len(info.Pieces) == 0 || len(info.Pieces)%20 != 0 {
		return metainfo.Info{}, errors.New("torrent has invalid piece hashes")
	}
	paths := make(map[string]struct{}, len(info.Files))
	manifestFound := false
	var totalLength int64
	for fileIndex, fileInfo := range info.Files {
		if fileInfo.Length < 0 {
			return metainfo.Info{}, fmt.Errorf("torrent file %d has a negative length", fileIndex)
		}
		if totalLength > math.MaxInt64-fileInfo.Length {
			return metainfo.Info{}, errors.New("torrent total length overflows")
		}
		totalLength += fileInfo.Length
		relativePath, err := validatedTorrentRelativePath(fileInfo.BestPath())
		if err != nil {
			return metainfo.Info{}, fmt.Errorf("torrent file %d has an unsafe path", fileIndex)
		}
		if relativePath == "manifest" {
			if manifestFound {
				return metainfo.Info{}, errors.New("torrent has duplicate manifest")
			}
			manifestFound = true
		}
		if _, duplicate := paths[relativePath]; duplicate {
			return metainfo.Info{}, fmt.Errorf("torrent has duplicate path %s", relativePath)
		}
		paths[relativePath] = struct{}{}
	}
	if !manifestFound {
		return metainfo.Info{}, errors.New("torrent has no manifest")
	}
	expectedPieces := int64(0)
	if totalLength > 0 {
		expectedPieces = (totalLength-1)/info.PieceLength + 1
	}
	if expectedPieces > int64(maxTorrentBytes/20) {
		return metainfo.Info{}, errors.New("torrent has too many pieces")
	}
	if int64(len(info.Pieces)) != expectedPieces*20 {
		return metainfo.Info{}, errors.New("torrent piece hash count does not match its length")
	}
	return info, nil
}

func validatedTorrentRelativePath(pathParts []string) (string, error) {
	switch {
	case len(pathParts) == 1 && pathParts[0] == "manifest":
		return "manifest", nil
	case len(pathParts) == 2 && validSHA256(pathParts[1]) && pathParts[0] == pathParts[1][:2]:
		return pathParts[0] + "/" + pathParts[1], nil
	default:
		return "", errors.New("unsafe torrent path")
	}
}

func validateTrackerURL(raw string) error {
	if raw == "" {
		return errors.New("torrent has no tracker")
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" || parsed.User != nil {
		return errors.New("torrent has an invalid tracker URL")
	}
	switch strings.ToLower(parsed.Scheme) {
	case "http", "https", "udp":
		return nil
	default:
		return errors.New("torrent tracker URL uses an unsupported scheme")
	}
}

func readRegularFileBounded(filePath string, maxBytes int64) ([]byte, bool, error) {
	file, err := os.OpenFile(filePath, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ELOOP) || errors.Is(err, syscall.ENOTDIR) {
			return nil, false, nil
		}
		return nil, false, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, false, err
	}
	if !info.Mode().IsRegular() {
		return nil, false, nil
	}
	data, err := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err != nil {
		return nil, false, err
	}
	if int64(len(data)) > maxBytes {
		return nil, true, fmt.Errorf("%s is larger than %d bytes", filePath, maxBytes)
	}
	return data, true, nil
}

func (r *rootFS) readLocalIndex() ([]byte, map[string]string, string, error) {
	data, found, err := r.readRegularFileBounded(IndexFileName, maxIndexBytes)
	if err != nil || !found {
		return nil, nil, "", err
	}
	datasets, err := parseIndex(data)
	if err != nil {
		return nil, nil, "", nil
	}
	return data, datasets, indexSHA256(data), nil
}

func readLocalIndex(root string) ([]byte, map[string]string, string, error) {
	fs := newRootFS(root, nil)
	defer fs.close()
	return fs.readLocalIndex()
}

func torrentRelativePath(infoHash string) string {
	return filepath.Join(TorrentsDirName, infoHash+".torrent")
}

func torrentPath(root, infoHash string) string {
	return filepath.Join(root, torrentRelativePath(infoHash))
}

type stagedFile struct {
	fs                  *rootFS
	closeFSOnCompletion bool
	destinationRelative string
	destinationBase     string
	tempBase            string
	committed           bool
}

func (r *rootFS) stageFileAtomic(relativePath string, data []byte, mode os.FileMode) (*stagedFile, error) {
	rootFD, err := r.fd()
	if err != nil {
		return nil, err
	}
	parentFD, base, err := openRootedParentAt(rootFD, relativePath)
	if err != nil {
		return nil, fmt.Errorf("open destination directory for %s: %w", filepath.Join(r.root, relativePath), err)
	}
	defer unix.Close(parentFD)
	stat, statErr := rootedFstatat(parentFD, base)
	if statErr == nil {
		if !rootedIsRegular(stat) {
			return nil, fmt.Errorf("destination %s is not a regular file", filepath.Join(r.root, relativePath))
		}
	} else if !isNotExistError(statErr) {
		return nil, statErr
	}
	tempFile, tempBase, err := openRootedTempFileAt(parentFD, metadataStagingPrefix)
	if err != nil {
		return nil, fmt.Errorf("create temporary file for %s: %w", filepath.Join(r.root, relativePath), err)
	}
	removeOnError := func() {
		tempFile.Close()
		_ = unix.Unlinkat(parentFD, tempBase, 0)
	}
	if err := tempFile.Chmod(mode); err != nil {
		removeOnError()
		return nil, fmt.Errorf("set mode on temporary file for %s: %w", filepath.Join(r.root, relativePath), err)
	}
	if _, err := tempFile.Write(data); err != nil {
		removeOnError()
		return nil, fmt.Errorf("write temporary file for %s: %w", filepath.Join(r.root, relativePath), err)
	}
	if err := tempFile.Sync(); err != nil {
		removeOnError()
		return nil, fmt.Errorf("sync temporary file for %s: %w", filepath.Join(r.root, relativePath), err)
	}
	if err := tempFile.Close(); err != nil {
		_ = unix.Unlinkat(parentFD, tempBase, 0)
		return nil, fmt.Errorf("close temporary file for %s: %w", filepath.Join(r.root, relativePath), err)
	}
	return &stagedFile{
		fs:                  r,
		destinationRelative: relativePath,
		destinationBase:     base,
		tempBase:            tempBase,
	}, nil
}

func stageFileAtomic(filePath string, data []byte, mode os.FileMode) (*stagedFile, error) {
	directory := filepath.Dir(filePath)
	fs := newRootFS(directory, nil)
	staged, err := fs.stageFileAtomic(filepath.Base(filePath), data, mode)
	if err != nil {
		fs.close()
		return nil, err
	}
	staged.closeFSOnCompletion = true
	return staged, nil
}

func (f *stagedFile) closeFS() {
	if f != nil && f.closeFSOnCompletion {
		f.closeFSOnCompletion = false
		_ = f.fs.close()
	}
}

func (f *stagedFile) commit() error {
	if f == nil || f.committed {
		f.closeFS()
		return nil
	}
	rootFD, err := f.fs.fd()
	if err != nil {
		f.closeFS()
		return err
	}
	parentFD, base, err := openRootedParentAt(rootFD, f.destinationRelative)
	if err != nil {
		f.closeFS()
		return fmt.Errorf("open directory for %s: %w", filepath.Join(f.fs.root, f.destinationRelative), err)
	}
	destinationFull := filepath.Join(f.fs.root, f.destinationRelative)
	defer func() {
		_ = unix.Close(parentFD)
		f.closeFS()
	}()
	if base != f.destinationBase {
		return fmt.Errorf("destination %s changed during staging", destinationFull)
	}
	if err := unix.Renameat(parentFD, f.tempBase, parentFD, base); err != nil {
		return fmt.Errorf("replace %s: %w", destinationFull, err)
	}
	if err := unix.Fsync(parentFD); err != nil {
		return fmt.Errorf("sync directory for %s: %w", destinationFull, err)
	}
	f.committed = true
	return nil
}

func (f *stagedFile) cleanup() {
	if f == nil {
		return
	}
	if f.committed {
		f.closeFS()
		return
	}
	rootFD, err := f.fs.fd()
	if err == nil {
		parentFD, _, parentErr := openRootedParentAt(rootFD, f.destinationRelative)
		if parentErr == nil {
			_ = unix.Unlinkat(parentFD, f.tempBase, 0)
			_ = unix.Close(parentFD)
		}
	}
	f.closeFS()
}

func (r *rootFS) writeFileAtomic(relativePath string, data []byte, mode os.FileMode) error {
	staged, err := r.stageFileAtomic(relativePath, data, mode)
	if err != nil {
		return err
	}
	defer staged.cleanup()
	return staged.commit()
}

func writeFileAtomic(filePath string, data []byte, mode os.FileMode) error {
	directory := filepath.Dir(filePath)
	fs := newRootFS(directory, nil)
	defer fs.close()
	return fs.writeFileAtomic(filepath.Base(filePath), data, mode)
}

func (r *rootFS) readOperatorKey() (ed25519.PublicKey, bool, error) {
	rootFD, err := r.fd()
	if err != nil {
		return nil, false, err
	}
	filePath := filepath.Join(r.root, OperatorKeyFileName)
	stat, err := rootedFstatat(rootFD, OperatorKeyFileName)
	if isNotExistError(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("check operator key %s: %w", filePath, err)
	}
	if !rootedIsRegular(stat) {
		return nil, false, fmt.Errorf("operator key %s is not a regular file", filePath)
	}
	file, err := openRootedFileAt(rootFD, OperatorKeyFileName, unix.O_RDONLY, 0)
	if err != nil {
		return nil, false, fmt.Errorf("open operator key %s: %w", filePath, err)
	}
	fileStat, statErr := rootedFstat(int(file.Fd()))
	if statErr != nil {
		file.Close()
		return nil, false, fmt.Errorf("check operator key %s: %w", filePath, statErr)
	}
	if !rootedIsRegular(fileStat) {
		file.Close()
		return nil, false, fmt.Errorf("operator key %s is not a regular file", filePath)
	}
	if uint32(fileStat.Mode)&0o022 != 0 {
		file.Close()
		return nil, false, fmt.Errorf("operator key %s must not be writable by group or others", filePath)
	}
	data, readErr := io.ReadAll(io.LimitReader(file, maxOperatorKeyFileBytes+1))
	closeErr := file.Close()
	if readErr != nil {
		return nil, false, fmt.Errorf("read operator key %s: %w", filePath, readErr)
	}
	if closeErr != nil {
		return nil, false, fmt.Errorf("close operator key %s: %w", filePath, closeErr)
	}
	if len(data) > maxOperatorKeyFileBytes {
		return nil, false, fmt.Errorf("operator key %s is too large", filePath)
	}
	publicKey, err := operator.ParsePublicKey(strings.TrimSpace(string(data)))
	if err != nil {
		return nil, false, fmt.Errorf("parse operator key %s: %w", filePath, err)
	}
	return publicKey, true, nil
}

func readOperatorKey(root string) (ed25519.PublicKey, bool, error) {
	fs := newRootFS(root, nil)
	defer fs.close()
	return fs.readOperatorKey()
}

func operatorKeyFileContent(publicKey ed25519.PublicKey) []byte {
	return []byte(operator.EncodePublicKey(publicKey) + "\n")
}

func (r *rootFS) writeOperatorKey(publicKey ed25519.PublicKey) error {
	if len(publicKey) != ed25519.PublicKeySize {
		return errors.New("operator public key is not an Ed25519 public key")
	}
	if err := r.writeFileAtomic(OperatorKeyFileName, operatorKeyFileContent(publicKey), 0o600); err != nil {
		return fmt.Errorf("persist operator key: %w", err)
	}
	return nil
}

func writeOperatorKey(root string, publicKey ed25519.PublicKey) error {
	fs := newRootFS(root, nil)
	defer fs.close()
	return fs.writeOperatorKey(publicKey)
}

func ensureStorageSubdirectory(path string) error {
	parent := filepath.Dir(path)
	fs := newRootFS(parent, nil)
	defer fs.close()
	if err := fs.ensureDirectory(filepath.Base(path)); err != nil {
		return fmt.Errorf("create storage directory %s: %w", path, err)
	}
	return nil
}
