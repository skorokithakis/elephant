// Package ingest adds new collection files to the catalogue and seed directory.
package ingest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/skorokithakis/elephant/internal/catalogue"
	"github.com/skorokithakis/elephant/internal/manifest"
)

// Options describes one ingest run.
type Options struct {
	SourceDir  string
	SeedDir    string
	TorrentDir string
	Collection string
	TrackerURL string
	SizeCap    int64
	FileCap    int
}

// Result lists the collection and datasets created by a run.
type Result struct {
	Collection catalogue.Collection
	Datasets   []catalogue.Dataset
	Skipped    int
}

type sourceFile struct {
	path       string
	sourcePath string
	hash       string
	info       fs.FileInfo
}

type uniqueFile struct {
	file  sourceFile
	paths []string
}

// EnsureOutsideSource checks that an output path does not contain the source
// directory and is not inside it after resolving symlinks along each path,
// including any nonexistent suffix.
func EnsureOutsideSource(sourceDir, outputPath string) error {
	if sourceDir == "" || outputPath == "" {
		return errors.New("source and output paths must not be empty")
	}
	sourceRoot, err := realPath(sourceDir)
	if err != nil {
		return fmt.Errorf("resolve source directory: %w", err)
	}
	outputRoot, err := realPath(outputPath)
	if err != nil {
		return fmt.Errorf("resolve output path: %w", err)
	}
	if pathsOverlap(sourceRoot, outputRoot) {
		return fmt.Errorf("output %s must not overlap source directory %s", outputPath, sourceDir)
	}
	return nil
}

func realPath(path string) (string, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	return resolveRealPath(absolute, 0)
}

func resolveRealPath(path string, depth int) (string, error) {
	if depth > 255 {
		return "", errors.New("too many symlinks")
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err == nil {
		return resolved, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}
	info, lstatErr := os.Lstat(path)
	if lstatErr == nil && info.Mode()&os.ModeSymlink != 0 {
		target, readErr := os.Readlink(path)
		if readErr != nil {
			return "", readErr
		}
		if !filepath.IsAbs(target) {
			target = filepath.Join(filepath.Dir(path), target)
		}
		return resolveRealPath(target, depth+1)
	}
	if lstatErr != nil && !errors.Is(lstatErr, fs.ErrNotExist) {
		return "", lstatErr
	}
	parent := filepath.Dir(path)
	if parent == path {
		return filepath.Clean(path), nil
	}
	resolvedParent, err := resolveRealPath(parent, depth)
	if err != nil {
		return "", err
	}
	return filepath.Join(resolvedParent, filepath.Base(path)), nil
}

// Run ingests new files from a collection directory and publishes complete datasets.
func Run(ctx context.Context, store *catalogue.Catalogue, options Options) (Result, error) {
	if err := validateOptions(options); err != nil {
		return Result{}, err
	}
	if err := EnsureOutsideSource(options.SourceDir, options.SeedDir); err != nil {
		return Result{}, err
	}
	if err := EnsureOutsideSource(options.SourceDir, options.TorrentDir); err != nil {
		return Result{}, err
	}
	sourceRoot, err := filepath.Abs(options.SourceDir)
	if err != nil {
		return Result{}, fmt.Errorf("resolve source directory: %w", err)
	}
	seedRoot, err := filepath.Abs(options.SeedDir)
	if err != nil {
		return Result{}, fmt.Errorf("resolve seed directory: %w", err)
	}
	torrentRoot, err := filepath.Abs(options.TorrentDir)
	if err != nil {
		return Result{}, fmt.Errorf("resolve torrent directory: %w", err)
	}
	sourceInfo, err := os.Lstat(sourceRoot)
	if err != nil {
		return Result{}, fmt.Errorf("check source directory: %w", err)
	}
	if sourceInfo.Mode()&os.ModeSymlink != 0 || !sourceInfo.IsDir() {
		return Result{}, fmt.Errorf("source %s is not a directory", sourceRoot)
	}
	if err := ensureDirectory(seedRoot, "seed"); err != nil {
		return Result{}, err
	}
	if err := ensureDirectory(torrentRoot, "torrent"); err != nil {
		return Result{}, err
	}

	files, err := collectFiles(sourceRoot)
	if err != nil {
		return Result{}, err
	}
	collection, err := store.EnsureCollection(ctx, options.Collection)
	if err != nil {
		return Result{}, err
	}
	existingPaths, err := store.CollectionPaths(ctx, collection.ID)
	if err != nil {
		return Result{}, err
	}
	existing := make(map[string]string, len(existingPaths))
	existingDirectories := make(map[string]struct{})
	for _, recorded := range existingPaths {
		if previous, found := existing[recorded.Path]; found && previous != recorded.Hash {
			return Result{}, fmt.Errorf("collection path %q is recorded with conflicting hashes", recorded.Path)
		}
		existing[recorded.Path] = recorded.Hash
		for _, ancestor := range pathAncestors(recorded.Path) {
			existingDirectories[ancestor] = struct{}{}
		}
	}

	var newFiles []sourceFile
	skipped := 0
	for _, file := range files {
		for _, ancestor := range pathAncestors(file.path) {
			if _, found := existing[ancestor]; found {
				return Result{}, fmt.Errorf("path %q conflicts with existing path %q", file.path, ancestor)
			}
		}
		if _, found := existingDirectories[file.path]; found {
			return Result{}, fmt.Errorf("path %q conflicts with an existing subpath", file.path)
		}
		recordedHash, found := existing[file.path]
		if !found {
			newFiles = append(newFiles, file)
			continue
		}
		if recordedHash != file.hash {
			return Result{}, fmt.Errorf("path %q already has ingested content", file.path)
		}
		skipped++
	}
	if len(newFiles) == 0 {
		return Result{Collection: collection, Skipped: skipped}, nil
	}

	packed := pack(newFiles, options.SizeCap, options.FileCap)
	sequence, err := store.NextDatasetSequence(ctx, collection.ID)
	if err != nil {
		return Result{}, err
	}
	result := Result{Collection: collection, Skipped: skipped}
	reused := make(map[string]string)
	for _, datasetFiles := range packed {
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}
		dataset, err := publishDataset(ctx, store, collection, sequence, datasetFiles, seedRoot, torrentRoot, options.TrackerURL, reused)
		if err != nil {
			return Result{}, err
		}
		result.Datasets = append(result.Datasets, dataset)
		sequence++
	}
	return result, nil
}

func ensureDirectory(root, description string) error {
	clean := filepath.Clean(root)
	var missing []string
	current := clean
	for {
		info, err := os.Stat(current)
		if err == nil {
			if !info.IsDir() {
				return fmt.Errorf("%s %s is not a directory", description, current)
			}
			parent := filepath.Dir(current)
			if parent != current {
				if err := syncDirectory(parent); err != nil {
					return fmt.Errorf("sync parent of %s directory: %w", description, err)
				}
			}
			break
		}
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("check %s directory: %w", description, err)
		}
		parent := filepath.Dir(current)
		if parent == current {
			return fmt.Errorf("resolve %s directory: no existing parent for %s", description, clean)
		}
		missing = append(missing, current)
		current = parent
	}
	for index := len(missing) - 1; index >= 0; index-- {
		directory := missing[index]
		parent := filepath.Dir(directory)
		if err := os.Mkdir(directory, 0o755); err != nil {
			if errors.Is(err, os.ErrExist) {
				info, statErr := os.Stat(directory)
				if statErr != nil || !info.IsDir() {
					return fmt.Errorf("create %s directory: %w", description, err)
				}
				if err := syncDirectory(parent); err != nil {
					return fmt.Errorf("sync parent of %s directory: %w", description, err)
				}
				continue
			}
			return fmt.Errorf("create %s directory: %w", description, err)
		}
		if err := syncDirectory(parent); err != nil {
			return fmt.Errorf("sync parent of %s directory: %w", description, err)
		}
	}
	info, err := os.Lstat(clean)
	if err != nil {
		return fmt.Errorf("check %s directory: %w", description, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("%s %s is not a directory", description, root)
	}
	return nil
}

func validateOptions(options Options) error {
	if !validCollectionName(options.Collection) {
		return fmt.Errorf("invalid collection name %q", options.Collection)
	}
	if options.SourceDir == "" {
		return errors.New("source directory is empty")
	}
	if options.SeedDir == "" {
		return errors.New("seed directory is empty")
	}
	if options.TorrentDir == "" {
		return errors.New("torrent directory is empty")
	}
	if options.TrackerURL == "" {
		return errors.New("tracker URL is empty")
	}
	if options.SizeCap <= 0 {
		return errors.New("size cap must be positive")
	}
	if options.FileCap <= 0 {
		return errors.New("file cap must be positive")
	}
	return nil
}

func validCollectionName(name string) bool {
	if name == "" || strings.Contains(name, "..") {
		return false
	}
	for index := 0; index < len(name); index++ {
		character := name[index]
		alphanumeric := (character >= 'a' && character <= 'z') ||
			(character >= 'A' && character <= 'Z') ||
			(character >= '0' && character <= '9')
		if index == 0 {
			if !alphanumeric {
				return false
			}
			continue
		}
		if !alphanumeric && character != '-' && character != '_' && character != '.' {
			return false
		}
	}
	return true
}

func pathsOverlap(first, second string) bool {
	return pathContains(first, second) || pathContains(second, first)
}

func pathContains(parent, child string) bool {
	relative, err := filepath.Rel(parent, child)
	if err != nil {
		return false
	}
	return relative == "." || (relative != ".." &&
		!strings.HasPrefix(relative, ".."+string(filepath.Separator)))
}

func pathAncestors(path string) []string {
	var ancestors []string
	for index := 1; index < len(path); index++ {
		if path[index] == '/' {
			ancestors = append(ancestors, path[:index])
		}
	}
	return ancestors
}

func collectFiles(root string) ([]sourceFile, error) {
	var relativePaths []string
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == root {
			return nil
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		relative = filepath.ToSlash(relative)
		if entry.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("%s: symlinks are not allowed", relative)
		}
		if entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return fmt.Errorf("%s: %w", relative, err)
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%s: not a regular file", relative)
		}
		relativePaths = append(relativePaths, relative)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk collection: %w", err)
	}
	sort.Strings(relativePaths)

	files := make([]sourceFile, 0, len(relativePaths))
	for _, relative := range relativePaths {
		sourcePath := filepath.Join(root, filepath.FromSlash(relative))
		hash, info, err := hashFile(sourcePath)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", relative, err)
		}
		files = append(files, sourceFile{
			path:       relative,
			sourcePath: sourcePath,
			hash:       hash,
			info:       info,
		})
	}
	return files, nil
}

func hashFile(path string) (string, fs.FileInfo, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", nil, err
	}
	defer file.Close()

	before, err := file.Stat()
	if err != nil {
		return "", nil, err
	}
	if !before.Mode().IsRegular() {
		return "", nil, errors.New("not a regular file")
	}
	hasher := sha256.New()
	written, err := io.Copy(hasher, file)
	if err != nil {
		return "", nil, err
	}
	after, err := file.Stat()
	if err != nil {
		return "", nil, err
	}
	if written != before.Size() || after.Size() != before.Size() ||
		!after.ModTime().Equal(before.ModTime()) {
		return "", nil, errors.New("file changed while reading")
	}
	return hex.EncodeToString(hasher.Sum(nil)), before, nil
}

func pack(files []sourceFile, sizeCap int64, fileCap int) [][]sourceFile {
	var datasets [][]sourceFile
	var current []sourceFile
	var currentSize int64
	currentHashes := make(map[string]struct{})
	flush := func() {
		if len(current) == 0 {
			return
		}
		datasets = append(datasets, current)
		current = nil
		currentSize = 0
		currentHashes = make(map[string]struct{})
	}

	for _, file := range files {
		lineSize := int64(len(manifest.Line(file.hash, file.path)))
		singleSize := file.info.Size() + lineSize
		extra := file.info.Size()
		if _, found := currentHashes[file.hash]; found {
			extra = 0
		}
		extra += lineSize
		if len(current) == 0 {
			if file.info.Size() > sizeCap || singleSize > sizeCap {
				datasets = append(datasets, []sourceFile{file})
				continue
			}
			current = append(current, file)
			currentSize = singleSize
			currentHashes[file.hash] = struct{}{}
			continue
		}
		if len(current)+1 > fileCap || currentSize+extra > sizeCap {
			flush()
			if file.info.Size() > sizeCap || singleSize > sizeCap {
				datasets = append(datasets, []sourceFile{file})
				continue
			}
			current = append(current, file)
			currentSize = singleSize
			currentHashes[file.hash] = struct{}{}
			continue
		}
		current = append(current, file)
		currentSize += extra
		currentHashes[file.hash] = struct{}{}
	}
	flush()
	return datasets
}

func publishDataset(
	ctx context.Context,
	store *catalogue.Catalogue,
	collection catalogue.Collection,
	sequence int64,
	files []sourceFile,
	seedRoot string,
	torrentRoot string,
	trackerURL string,
	reused map[string]string,
) (catalogue.Dataset, error) {
	datasetName := catalogue.DatasetName(collection.Name, sequence)
	finalDir := filepath.Join(seedRoot, datasetName)
	if err := ensureAbsent(finalDir, "seed dataset directory"); err != nil {
		return catalogue.Dataset{}, err
	}
	finalTorrent := filepath.Join(torrentRoot, datasetName+".torrent")
	if err := ensureAbsent(finalTorrent, "torrent file"); err != nil {
		return catalogue.Dataset{}, err
	}

	tempDir, err := os.MkdirTemp(seedRoot, ".ingest-*")
	if err != nil {
		return catalogue.Dataset{}, fmt.Errorf("create staging directory: %w", err)
	}
	defer os.RemoveAll(tempDir)

	manifestBytes, datasetFiles, uniqueFiles := describeDataset(files)
	if err := writeSyncedFile(filepath.Join(tempDir, "manifest"), manifestBytes, 0o644); err != nil {
		return catalogue.Dataset{}, fmt.Errorf("write manifest: %w", err)
	}
	stagedDirectories := map[string]struct{}{tempDir: {}}
	for _, unique := range uniqueFiles {
		destination := filepath.Join(tempDir, filepath.FromSlash(hashPath(unique.file.hash)))
		if err := os.MkdirAll(filepath.Dir(destination), 0o755); err != nil {
			return catalogue.Dataset{}, fmt.Errorf("create seed file directory: %w", err)
		}
		size := unique.file.info.Size()
		target, found := reused[unique.file.hash]
		if found {
			if err := verifySeedFile(target, unique.file.hash, size); err != nil {
				target = ""
			}
		}
		if target == "" {
			existing, err := store.DatasetWithFile(ctx, unique.file.hash)
			switch {
			case err == nil:
				existingTarget := filepath.Join(seedRoot, existing.Name, filepath.FromSlash(hashPath(unique.file.hash)))
				if err := verifySeedFile(existingTarget, unique.file.hash, size); err == nil {
					target = existingTarget
				}
			case errors.Is(err, catalogue.ErrNotFound):
			default:
				return catalogue.Dataset{}, err
			}
		}
		if target == "" {
			if err := verifySourceFile(unique.file); err != nil {
				return catalogue.Dataset{}, err
			}
			if err := verifySeedFile(unique.file.sourcePath, unique.file.hash, size); err != nil {
				return catalogue.Dataset{}, fmt.Errorf("verify original for %s: %w", unique.file.path, err)
			}
			target = unique.file.sourcePath
		}
		if err := linkRegularFile(target, destination); err != nil {
			return catalogue.Dataset{}, fmt.Errorf("%s: %w", unique.file.path, err)
		}
		if err := syncFile(destination); err != nil {
			return catalogue.Dataset{}, fmt.Errorf("sync seed file %s: %w", unique.file.path, err)
		}
		stagedDirectories[filepath.Dir(destination)] = struct{}{}
	}
	for directory := range stagedDirectories {
		if err := syncDirectory(directory); err != nil {
			return catalogue.Dataset{}, fmt.Errorf("sync staged directory: %w", err)
		}
	}

	metaInfo, infoHash, err := buildMetaInfo(tempDir, datasetName, trackerURL)
	if err != nil {
		return catalogue.Dataset{}, err
	}
	tempTorrent, err := os.CreateTemp(torrentRoot, ".torrent-*")
	if err != nil {
		return catalogue.Dataset{}, fmt.Errorf("create torrent staging file: %w", err)
	}
	tempTorrentPath := tempTorrent.Name()
	defer os.Remove(tempTorrentPath)
	if err := metaInfo.Write(tempTorrent); err != nil {
		tempTorrent.Close()
		return catalogue.Dataset{}, fmt.Errorf("write torrent: %w", err)
	}
	if err := tempTorrent.Sync(); err != nil {
		tempTorrent.Close()
		return catalogue.Dataset{}, fmt.Errorf("sync torrent: %w", err)
	}
	if err := tempTorrent.Close(); err != nil {
		return catalogue.Dataset{}, fmt.Errorf("close torrent: %w", err)
	}

	if err := installStagedOutputs(tempDir, finalDir, seedRoot, tempTorrentPath, finalTorrent, torrentRoot); err != nil {
		return catalogue.Dataset{}, err
	}

	dataset, err := store.CreateDataset(ctx, catalogue.DatasetParams{
		CollectionID: collection.ID,
		Sequence:     sequence,
		InfoHash:     infoHash,
		Files:        datasetFiles,
	})
	if err != nil {
		return catalogue.Dataset{}, errors.Join(err, removeInstalledOutputs(finalDir, true, finalTorrent, true))
	}
	for _, unique := range uniqueFiles {
		reused[unique.file.hash] = filepath.Join(finalDir, filepath.FromSlash(hashPath(unique.file.hash)))
	}
	return dataset, nil
}

func ensureAbsent(path, description string) error {
	if _, err := os.Lstat(path); err == nil {
		return fmt.Errorf("%s %s already exists", description, path)
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("check %s: %w", description, err)
	}
	return nil
}

func verifySeedFile(path, expectedHash string, expectedSize int64) error {
	actualHash, info, err := hashFile(path)
	if err != nil {
		return err
	}
	if info.Size() != expectedSize {
		return fmt.Errorf("size %d, want %d", info.Size(), expectedSize)
	}
	if actualHash != expectedHash {
		return fmt.Errorf("hash %s, want %s", actualHash, expectedHash)
	}
	return nil
}

func writeSyncedFile(path string, data []byte, mode fs.FileMode) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	return file.Close()
}

func syncFile(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	return file.Close()
}

func syncDirectory(path string) error {
	return syncFile(path)
}

func installStagedOutputs(tempDir, finalDir, seedRoot, tempTorrentPath, finalTorrent, torrentRoot string) error {
	if err := os.Rename(tempDir, finalDir); err != nil {
		return fmt.Errorf("publish seed dataset: %w", err)
	}
	if err := os.Link(tempTorrentPath, finalTorrent); err != nil {
		cleanupErr := removeInstalledOutputs(finalDir, true, finalTorrent, false)
		return errors.Join(fmt.Errorf("publish torrent: %w", err), cleanupErr)
	}
	if err := syncDirectory(seedRoot); err != nil {
		cleanupErr := removeInstalledOutputs(finalDir, true, finalTorrent, true)
		return errors.Join(fmt.Errorf("sync seed directory: %w", err), cleanupErr)
	}
	if err := syncDirectory(torrentRoot); err != nil {
		cleanupErr := removeInstalledOutputs(finalDir, true, finalTorrent, true)
		return errors.Join(fmt.Errorf("sync torrent directory: %w", err), cleanupErr)
	}
	return nil
}

func removeInstalledOutputs(seedPath string, seedInstalled bool, torrentPath string, torrentInstalled bool) error {
	var cleanupErrors []error
	if seedInstalled {
		if err := os.RemoveAll(seedPath); err != nil {
			cleanupErrors = append(cleanupErrors, fmt.Errorf("remove seed dataset directory: %w", err))
		}
	}
	if torrentInstalled {
		if err := os.Remove(torrentPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			cleanupErrors = append(cleanupErrors, fmt.Errorf("remove torrent file: %w", err))
		}
	}
	return errors.Join(cleanupErrors...)
}

func describeDataset(files []sourceFile) ([]byte, []catalogue.DatasetFile, []uniqueFile) {
	var manifestBuilder strings.Builder
	byHash := make(map[string]int)
	var uniqueFiles []uniqueFile
	for _, file := range files {
		manifestBuilder.WriteString(manifest.Line(file.hash, file.path))
		index, found := byHash[file.hash]
		if !found {
			index = len(uniqueFiles)
			byHash[file.hash] = index
			uniqueFiles = append(uniqueFiles, uniqueFile{file: file})
		}
		uniqueFiles[index].paths = append(uniqueFiles[index].paths, file.path)
	}
	sort.Slice(uniqueFiles, func(left, right int) bool {
		return uniqueFiles[left].file.hash < uniqueFiles[right].file.hash
	})
	datasetFiles := make([]catalogue.DatasetFile, len(uniqueFiles))
	for index, unique := range uniqueFiles {
		datasetFiles[index] = catalogue.DatasetFile{
			Hash:  unique.file.hash,
			Size:  unique.file.info.Size(),
			Paths: unique.paths,
		}
	}
	return []byte(manifestBuilder.String()), datasetFiles, uniqueFiles
}

func verifySourceFile(file sourceFile) error {
	current, err := os.Lstat(file.sourcePath)
	if err != nil {
		return fmt.Errorf("check source file %s: %w", file.path, err)
	}
	if !current.Mode().IsRegular() || !os.SameFile(file.info, current) ||
		current.Size() != file.info.Size() || !current.ModTime().Equal(file.info.ModTime()) {
		return fmt.Errorf("source file %s changed during ingest", file.path)
	}
	return nil
}

func linkRegularFile(target, destination string) error {
	info, err := os.Lstat(target)
	if err != nil {
		return fmt.Errorf("check hard-link target: %w", err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("hard-link target %s is not a regular file", target)
	}
	if err := os.Link(target, destination); err != nil {
		return fmt.Errorf("link seed file: %w", err)
	}
	return nil
}

func hashPath(hash string) string {
	return hash[:2] + "/" + hash
}
