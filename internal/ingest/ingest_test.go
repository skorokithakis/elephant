package ingest_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/skorokithakis/elephant/internal/catalogue"
	"github.com/skorokithakis/elephant/internal/ingest"
	"github.com/skorokithakis/elephant/internal/manifest"
)

const testTracker = "https://tracker.example/announce"

func testOptions(sourceRoot, seedRoot, torrentRoot, collection string) ingest.Options {
	return ingest.Options{
		SourceDir:  sourceRoot,
		SeedDir:    seedRoot,
		TorrentDir: torrentRoot,
		Collection: collection,
		TrackerURL: testTracker,
		SizeCap:    100,
		FileCap:    10,
	}
}

func readTorrentInfo(t *testing.T, torrentPath string) (metainfo.MetaInfo, metainfo.Info) {
	t.Helper()
	metaInfo, err := metainfo.LoadFromFile(torrentPath)
	if err != nil {
		t.Fatalf("load torrent %s: %v", torrentPath, err)
	}
	var info metainfo.Info
	if err := bencode.Unmarshal(metaInfo.InfoBytes, &info); err != nil {
		t.Fatalf("decode torrent info %s: %v", torrentPath, err)
	}
	return *metaInfo, info
}

func writeFile(t *testing.T, root, relative, content string) string {
	t.Helper()
	path := filepath.Join(root, filepath.FromSlash(relative))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("create parent for %s: %v", relative, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", relative, err)
	}
	return path
}

func contentHash(content string) string {
	sum := sha256.Sum256([]byte(content))
	return hex.EncodeToString(sum[:])
}

func seedFilePath(seedRoot, datasetName, hash string) string {
	return filepath.Join(seedRoot, datasetName, hash[:2], hash)
}

func requireSameInode(t *testing.T, first, second string) {
	t.Helper()
	firstInfo, err := os.Stat(first)
	if err != nil {
		t.Fatalf("stat %s: %v", first, err)
	}
	secondInfo, err := os.Stat(second)
	if err != nil {
		t.Fatalf("stat %s: %v", second, err)
	}
	if !os.SameFile(firstInfo, secondInfo) {
		t.Fatalf("%s and %s are not hard links to the same inode", first, second)
	}
}

func openStore(t *testing.T) *catalogue.Catalogue {
	t.Helper()
	store, err := catalogue.Open(filepath.Join(t.TempDir(), "catalogue.db"))
	if err != nil {
		t.Fatalf("open catalogue: %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Fatalf("close catalogue: %v", err)
		}
	})
	return store
}

func TestRunPacksAndPublishesSeedData(t *testing.T) {
	ctx := context.Background()
	sourceRoot := t.TempDir()
	seedRoot := filepath.Join(t.TempDir(), "seed")
	torrentRoot := filepath.Join(t.TempDir(), "torrents")
	store := openStore(t)

	aContent := strings.Repeat("a", 200)
	contents := map[string]string{
		"a.txt":   aContent,
		"b.txt":   strings.Repeat("b", 200),
		"big.bin": strings.Repeat("x", 1000),
		"c.txt":   strings.Repeat("c", 400),
		"d.txt":   strings.Repeat("d", 100),
	}
	sourcePaths := make(map[string]string, len(contents))
	for path, content := range contents {
		sourcePaths[path] = writeFile(t, sourceRoot, path, content)
	}

	options := testOptions(sourceRoot, seedRoot, torrentRoot, "gutenberg")
	options.SizeCap = 800
	options.FileCap = 2
	result, err := ingest.Run(ctx, store, options)
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	if result.Collection.Name != "gutenberg" {
		t.Fatalf("collection = %+v", result.Collection)
	}
	if result.Skipped != 0 {
		t.Fatalf("skipped = %d, want 0", result.Skipped)
	}

	expectedDatasets := []struct {
		name  string
		size  int64
		paths []string
	}{
		{name: "gutenberg-000001", size: 544, paths: []string{"a.txt", "b.txt"}},
		{name: "gutenberg-000002", size: 1074, paths: []string{"big.bin"}},
		{name: "gutenberg-000003", size: 644, paths: []string{"c.txt", "d.txt"}},
	}
	if len(result.Datasets) != len(expectedDatasets) {
		t.Fatalf("datasets = %+v, want %d", result.Datasets, len(expectedDatasets))
	}
	for index, expected := range expectedDatasets {
		dataset := result.Datasets[index]
		if dataset.Name != expected.name || dataset.SizeBytes != expected.size {
			t.Fatalf("dataset %d = %+v, want name %s size %d", index, dataset, expected.name, expected.size)
		}
		if dataset.Sequence != int64(index+1) || len(dataset.InfoHash) != 40 {
			t.Fatalf("dataset %d sequence/info hash = %+v", index, dataset)
		}
		manifestPath := filepath.Join(seedRoot, dataset.Name, "manifest")
		manifest, err := os.ReadFile(manifestPath)
		if err != nil {
			t.Fatalf("read manifest %s: %v", manifestPath, err)
		}
		var expectedManifest strings.Builder
		expectedTorrentFiles := make(map[string]int64)
		for _, path := range expected.paths {
			fmt.Fprintf(&expectedManifest, "%s  %s\n", contentHash(contents[path]), path)
			seedPath := seedFilePath(seedRoot, dataset.Name, contentHash(contents[path]))
			if _, err := os.Stat(seedPath); err != nil {
				t.Fatalf("stat seed file %s: %v", seedPath, err)
			}
			requireSameInode(t, sourcePaths[path], seedPath)
			hash := contentHash(contents[path])
			expectedTorrentFiles[hash[:2]+"/"+hash] = int64(len(contents[path]))
		}
		if string(manifest) != expectedManifest.String() {
			t.Fatalf("manifest for %s = %q, want %q", dataset.Name, manifest, expectedManifest.String())
		}
		expectedTorrentFiles["manifest"] = int64(len(expectedManifest.String()))

		torrentPath := filepath.Join(torrentRoot, dataset.Name+".torrent")
		metaInfo, info := readTorrentInfo(t, torrentPath)
		if metaInfo.Announce != testTracker {
			t.Fatalf("announce = %q, want %q", metaInfo.Announce, testTracker)
		}
		if metaInfo.HashInfoBytes().HexString() != dataset.InfoHash {
			t.Fatalf("torrent info hash = %s, want %s", metaInfo.HashInfoBytes().HexString(), dataset.InfoHash)
		}
		if info.PieceLength != 4<<20 || info.Name != dataset.Name || !info.HasV1() || info.HasV2() || info.Private != nil {
			t.Fatalf("torrent info for %s = %+v", dataset.Name, info)
		}
		if info.TotalLength() != dataset.SizeBytes {
			t.Fatalf("torrent %s total length = %d, want %d", dataset.Name, info.TotalLength(), dataset.SizeBytes)
		}
		if len(info.Files) != len(expectedTorrentFiles) {
			t.Fatalf("torrent files = %+v, want %d files", info.Files, len(expectedTorrentFiles))
		}
		for _, torrentFile := range info.Files {
			path := strings.Join(torrentFile.Path, "/")
			if expectedTorrentFiles[path] != torrentFile.Length {
				t.Fatalf("torrent file %q length = %d, want %d", path, torrentFile.Length, expectedTorrentFiles[path])
			}
		}
		recovered := recoverDataset(t, torrentPath, filepath.Join(seedRoot, dataset.Name))
		if len(recovered) != len(expected.paths) {
			t.Fatalf("recovered %d files for %s, want %d", len(recovered), dataset.Name, len(expected.paths))
		}
		for _, path := range expected.paths {
			if string(recovered[path]) != contents[path] {
				t.Fatalf("recovered %s = %q, want %q", path, recovered[path], contents[path])
			}
		}
	}

	entries, err := os.ReadDir(seedRoot)
	if err != nil {
		t.Fatalf("read seed root: %v", err)
	}
	if len(entries) != len(expectedDatasets) {
		t.Fatalf("seed root has %d entries, want %d", len(entries), len(expectedDatasets))
	}
	torrentEntries, err := os.ReadDir(torrentRoot)
	if err != nil {
		t.Fatalf("read torrent root: %v", err)
	}
	if len(torrentEntries) != len(expectedDatasets) {
		t.Fatalf("torrent root has %d entries, want %d", len(torrentEntries), len(expectedDatasets))
	}

	repeat, err := ingest.Run(ctx, store, options)
	if err != nil {
		t.Fatalf("repeat ingest: %v", err)
	}
	if len(repeat.Datasets) != 0 || repeat.Skipped != len(contents) {
		t.Fatalf("repeat result = %+v, want no datasets and %d skipped", repeat, len(contents))
	}
	recordedPaths, err := store.CollectionPaths(ctx, result.Collection.ID)
	if err != nil {
		t.Fatalf("list recorded paths: %v", err)
	}
	if len(recordedPaths) != len(contents) {
		t.Fatalf("recorded paths = %d, want %d", len(recordedPaths), len(contents))
	}
	torrentEntries, err = os.ReadDir(torrentRoot)
	if err != nil {
		t.Fatalf("read torrent root after repeat: %v", err)
	}
	if len(torrentEntries) != len(expectedDatasets) {
		t.Fatalf("torrent root after repeat has %d entries, want %d", len(torrentEntries), len(expectedDatasets))
	}

	duplicateContent := aContent
	duplicateSource := writeFile(t, sourceRoot, "e.txt", duplicateContent)
	newSource := writeFile(t, sourceRoot, "f.txt", "ffff")
	incremental, err := ingest.Run(ctx, store, options)
	if err != nil {
		t.Fatalf("incremental ingest: %v", err)
	}
	if len(incremental.Datasets) != 1 || incremental.Skipped != len(contents) {
		t.Fatalf("incremental result = %+v", incremental)
	}
	dataset := incremental.Datasets[0]
	if dataset.Name != "gutenberg-000004" || dataset.Sequence != 4 || dataset.SizeBytes != 348 || len(dataset.InfoHash) != 40 {
		t.Fatalf("incremental dataset = %+v", dataset)
	}
	if _, err := os.Stat(filepath.Join(torrentRoot, dataset.Name+".torrent")); err != nil {
		t.Fatalf("stat incremental torrent: %v", err)
	}
	manifest, err := os.ReadFile(filepath.Join(seedRoot, dataset.Name, "manifest"))
	if err != nil {
		t.Fatalf("read incremental manifest: %v", err)
	}
	expectedManifest := fmt.Sprintf("%s  e.txt\n%s  f.txt\n",
		contentHash(duplicateContent), contentHash("ffff"))
	if string(manifest) != expectedManifest {
		t.Fatalf("incremental manifest = %q, want %q", manifest, expectedManifest)
	}
	incrementalRecovered := recoverDataset(t, filepath.Join(torrentRoot, dataset.Name+".torrent"), filepath.Join(seedRoot, dataset.Name))
	if len(incrementalRecovered) != 2 ||
		string(incrementalRecovered["e.txt"]) != duplicateContent ||
		string(incrementalRecovered["f.txt"]) != "ffff" {
		t.Fatalf("incremental recovered files = %+v", incrementalRecovered)
	}
	reusedSeed := seedFilePath(seedRoot, dataset.Name, contentHash(duplicateContent))
	originalSeed := seedFilePath(seedRoot, "gutenberg-000001", contentHash(duplicateContent))
	requireSameInode(t, originalSeed, reusedSeed)
	if reusedInfo, err := os.Stat(reusedSeed); err != nil {
		t.Fatalf("stat reused seed: %v", err)
	} else if duplicateInfo, err := os.Stat(duplicateSource); err != nil {
		t.Fatalf("stat duplicate source: %v", err)
	} else if os.SameFile(reusedInfo, duplicateInfo) {
		t.Fatal("new dataset linked the duplicate source instead of the existing seed file")
	}
	newSeed := seedFilePath(seedRoot, dataset.Name, contentHash("ffff"))
	requireSameInode(t, newSource, newSeed)
}

func TestRunDeduplicatesWithinDataset(t *testing.T) {
	ctx := context.Background()
	sourceRoot := t.TempDir()
	seedRoot := filepath.Join(t.TempDir(), "seed")
	torrentRoot := filepath.Join(t.TempDir(), "torrents")
	store := openStore(t)

	firstSource := writeFile(t, sourceRoot, "one.txt", "same")
	writeFile(t, sourceRoot, "two.txt", "same")
	options := testOptions(sourceRoot, seedRoot, torrentRoot, "duplicates")
	options.SizeCap = 200
	result, err := ingest.Run(ctx, store, options)
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	if len(result.Datasets) != 1 || result.Datasets[0].SizeBytes != 152 {
		t.Fatalf("datasets = %+v, want one dataset of size 152", result.Datasets)
	}
	recordedPaths, err := store.CollectionPaths(ctx, result.Collection.ID)
	if err != nil {
		t.Fatalf("collection paths: %v", err)
	}
	hash := contentHash("same")
	if len(recordedPaths) != 2 ||
		recordedPaths[0].Path != "one.txt" || recordedPaths[0].Hash != hash ||
		recordedPaths[1].Path != "two.txt" || recordedPaths[1].Hash != hash {
		t.Fatalf("collection paths = %+v, want two paths with the same hash", recordedPaths)
	}
	manifest, err := os.ReadFile(filepath.Join(seedRoot, result.Datasets[0].Name, "manifest"))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	expectedManifest := fmt.Sprintf("%s  one.txt\n%s  two.txt\n", hash, hash)
	if string(manifest) != expectedManifest {
		t.Fatalf("manifest = %q, want %q", manifest, expectedManifest)
	}
	seedPath := seedFilePath(seedRoot, result.Datasets[0].Name, hash)
	requireSameInode(t, firstSource, seedPath)
	entries, err := os.ReadDir(filepath.Join(seedRoot, result.Datasets[0].Name, hash[:2]))
	if err != nil {
		t.Fatalf("read seed hash directory: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("seed hash directory has %d files, want 1", len(entries))
	}
}

func TestRunReusesContentAcrossDatasetsInOneRun(t *testing.T) {
	ctx := context.Background()
	sourceRoot := t.TempDir()
	seedRoot := filepath.Join(t.TempDir(), "seed")
	torrentRoot := filepath.Join(t.TempDir(), "torrents")
	store := openStore(t)

	writeFile(t, sourceRoot, "one.txt", "same")
	writeFile(t, sourceRoot, "two.txt", "same")
	options := testOptions(sourceRoot, seedRoot, torrentRoot, "split")
	options.FileCap = 1
	result, err := ingest.Run(ctx, store, options)
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	if len(result.Datasets) != 2 {
		t.Fatalf("datasets = %+v, want 2", result.Datasets)
	}
	firstSeed := seedFilePath(seedRoot, result.Datasets[0].Name, contentHash("same"))
	secondSeed := seedFilePath(seedRoot, result.Datasets[1].Name, contentHash("same"))
	requireSameInode(t, firstSeed, secondSeed)

	firstRecovered := recoverDataset(t, filepath.Join(torrentRoot, result.Datasets[0].Name+".torrent"), filepath.Join(seedRoot, result.Datasets[0].Name))
	if len(firstRecovered) != 1 || string(firstRecovered["one.txt"]) != "same" {
		t.Fatalf("first dataset recovery = %+v", firstRecovered)
	}
	secondRecovered := recoverDataset(t, filepath.Join(torrentRoot, result.Datasets[1].Name+".torrent"), filepath.Join(seedRoot, result.Datasets[1].Name))
	if len(secondRecovered) != 1 || string(secondRecovered["two.txt"]) != "same" {
		t.Fatalf("second dataset recovery = %+v", secondRecovered)
	}

	if err := os.RemoveAll(filepath.Join(seedRoot, result.Datasets[0].Name)); err != nil {
		t.Fatalf("remove other dataset seed directory: %v", err)
	}
	if err := os.Remove(filepath.Join(torrentRoot, result.Datasets[0].Name+".torrent")); err != nil {
		t.Fatalf("remove other dataset torrent: %v", err)
	}
	afterRemoval := recoverDataset(t, filepath.Join(torrentRoot, result.Datasets[1].Name+".torrent"), filepath.Join(seedRoot, result.Datasets[1].Name))
	if len(afterRemoval) != 1 || string(afterRemoval["two.txt"]) != "same" {
		t.Fatalf("recovery after removing other dataset = %+v", afterRemoval)
	}
}

func TestManifestEscapesSpecialPaths(t *testing.T) {
	ctx := context.Background()
	sourceRoot := t.TempDir()
	seedRoot := filepath.Join(t.TempDir(), "seed")
	torrentRoot := filepath.Join(t.TempDir(), "torrents")
	store := openStore(t)

	entries := []struct {
		path    string
		content string
	}{
		{path: "plain.txt", content: "plain"},
		{path: "space name.txt", content: "space"},
		{path: `back\slash.txt`, content: "backslash"},
		{"line\nbreak.txt", "newline"},
		{"carriage\rreturn.txt", "carriage"},
	}
	for _, entry := range entries {
		writeFile(t, sourceRoot, entry.path, entry.content)
	}
	options := testOptions(sourceRoot, seedRoot, torrentRoot, "special")
	options.SizeCap = 1000
	options.FileCap = 100
	result, err := ingest.Run(ctx, store, options)
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	if len(result.Datasets) != 1 {
		t.Fatalf("datasets = %+v, want 1", result.Datasets)
	}

	type manifestEntry struct {
		path string
		line string
	}
	expected := []manifestEntry{
		{path: "plain.txt", line: contentHash("plain") + "  plain.txt\n"},
		{path: "space name.txt", line: contentHash("space") + "  space name.txt\n"},
		{path: `back\slash.txt`, line: `\` + contentHash("backslash") + `  back\\slash.txt` + "\n"},
		{path: "line\nbreak.txt", line: `\` + contentHash("newline") + `  line\nbreak.txt` + "\n"},
		{path: "carriage\rreturn.txt", line: `\` + contentHash("carriage") + `  carriage\rreturn.txt` + "\n"},
	}
	sort.Slice(expected, func(left, right int) bool {
		return expected[left].path < expected[right].path
	})
	var want strings.Builder
	for _, entry := range expected {
		want.WriteString(entry.line)
	}
	manifest, err := os.ReadFile(filepath.Join(seedRoot, result.Datasets[0].Name, "manifest"))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	if string(manifest) != want.String() {
		t.Fatalf("manifest = %q, want %q", manifest, want.String())
	}
	recovered := recoverDataset(t, filepath.Join(torrentRoot, result.Datasets[0].Name+".torrent"), filepath.Join(seedRoot, result.Datasets[0].Name))
	if len(recovered) != len(entries) {
		t.Fatalf("recovered %d files, want %d", len(recovered), len(entries))
	}
	for _, entry := range entries {
		if string(recovered[entry.path]) != entry.content {
			t.Fatalf("recovered %q = %q, want %q", entry.path, recovered[entry.path], entry.content)
		}
	}
}

func TestRunRejectsUnsafeInputs(t *testing.T) {
	ctx := context.Background()

	t.Run("invalid collection names", func(t *testing.T) {
		store := openStore(t)
		sourceRoot := t.TempDir()
		writeFile(t, sourceRoot, "a.txt", "content")
		seedRoot := filepath.Join(t.TempDir(), "seed")
		torrentRoot := filepath.Join(t.TempDir(), "torrents")
		for _, name := range []string{"", "../escape", "a/b", ".hidden", "has space", "a..b"} {
			options := testOptions(sourceRoot, seedRoot, torrentRoot, name)
			if _, err := ingest.Run(ctx, store, options); err == nil {
				t.Fatalf("collection name %q was accepted", name)
			}
		}
	})

	t.Run("symlink source root", func(t *testing.T) {
		store := openStore(t)
		realRoot := t.TempDir()
		writeFile(t, realRoot, "a.txt", "content")
		sourceLink := filepath.Join(t.TempDir(), "link")
		if err := os.Symlink(realRoot, sourceLink); err != nil {
			t.Fatalf("create source symlink: %v", err)
		}
		options := testOptions(sourceLink, filepath.Join(t.TempDir(), "seed"), filepath.Join(t.TempDir(), "torrents"), "coll")
		if _, err := ingest.Run(ctx, store, options); err == nil {
			t.Fatal("symlink source root accepted")
		}
	})

	t.Run("symlink inside source", func(t *testing.T) {
		store := openStore(t)
		sourceRoot := t.TempDir()
		writeFile(t, sourceRoot, "a.txt", "content")
		if err := os.Symlink("a.txt", filepath.Join(sourceRoot, "link.txt")); err != nil {
			t.Fatalf("create file symlink: %v", err)
		}
		seedRoot := filepath.Join(t.TempDir(), "seed")
		torrentRoot := filepath.Join(t.TempDir(), "torrents")
		options := testOptions(sourceRoot, seedRoot, torrentRoot, "coll")
		if _, err := ingest.Run(ctx, store, options); err == nil {
			t.Fatal("symlink inside source accepted")
		}
		entries, err := os.ReadDir(seedRoot)
		if err != nil {
			t.Fatalf("read seed root: %v", err)
		}
		if len(entries) != 0 {
			t.Fatalf("seed root contains %+v after failed ingest", entries)
		}
	})

	t.Run("overlapping directories", func(t *testing.T) {
		store := openStore(t)
		sourceRoot := t.TempDir()
		writeFile(t, sourceRoot, "a.txt", "content")
		seedParent := t.TempDir()
		nestedSource := filepath.Join(seedParent, "source")
		writeFile(t, nestedSource, "b.txt", "content")
		cases := []struct {
			source string
			seed   string
		}{
			{source: sourceRoot, seed: filepath.Join(sourceRoot, "seed")},
			{source: sourceRoot, seed: sourceRoot},
			{source: nestedSource, seed: seedParent},
		}
		torrentRoot := filepath.Join(t.TempDir(), "torrents")
		for _, testCase := range cases {
			options := testOptions(testCase.source, testCase.seed, torrentRoot, "coll")
			if _, err := ingest.Run(ctx, store, options); err == nil {
				t.Fatalf("overlapping directories %s and %s accepted", testCase.source, testCase.seed)
			}
		}
	})

	t.Run("changed existing path", func(t *testing.T) {
		store := openStore(t)
		sourceRoot := t.TempDir()
		path := writeFile(t, sourceRoot, "a.txt", "old!")
		seedRoot := filepath.Join(t.TempDir(), "seed")
		torrentRoot := filepath.Join(t.TempDir(), "torrents")
		options := testOptions(sourceRoot, seedRoot, torrentRoot, "coll")
		first, err := ingest.Run(ctx, store, options)
		if err != nil {
			t.Fatalf("first ingest: %v", err)
		}
		if err := os.WriteFile(path, []byte("new!"), 0o644); err != nil {
			t.Fatalf("change source file: %v", err)
		}
		if _, err := ingest.Run(ctx, store, options); err == nil {
			t.Fatal("changed path content accepted")
		}
		paths, err := store.CollectionPaths(ctx, first.Collection.ID)
		if err != nil {
			t.Fatalf("list recorded paths: %v", err)
		}
		if len(paths) != 1 {
			t.Fatalf("recorded paths = %+v, want only first dataset", paths)
		}
		if content, err := os.ReadFile(path); err != nil || string(content) != "new!" {
			t.Fatalf("failed ingest modified source: %q, %v", content, err)
		}
		entries, err := os.ReadDir(seedRoot)
		if err != nil {
			t.Fatalf("read seed root: %v", err)
		}
		if len(entries) != 1 {
			t.Fatalf("seed root entries = %+v, want only first dataset", entries)
		}
		torrentEntries, err := os.ReadDir(torrentRoot)
		if err != nil {
			t.Fatalf("read torrent root: %v", err)
		}
		if len(torrentEntries) != 1 {
			t.Fatalf("torrent root entries = %+v, want only first torrent", torrentEntries)
		}
	})

	t.Run("incomplete dataset is not published", func(t *testing.T) {
		store := openStore(t)
		sourceRoot := t.TempDir()
		writeFile(t, sourceRoot, "a.txt", "content")
		seedRoot := filepath.Join(t.TempDir(), "seed")
		torrentRoot := filepath.Join(t.TempDir(), "torrents")
		conflictDir := filepath.Join(seedRoot, "coll-000001")
		if err := os.MkdirAll(conflictDir, 0o755); err != nil {
			t.Fatalf("create conflicting seed directory: %v", err)
		}
		sentinel := filepath.Join(conflictDir, "keep")
		if err := os.WriteFile(sentinel, []byte("keep"), 0o644); err != nil {
			t.Fatalf("write sentinel: %v", err)
		}
		options := testOptions(sourceRoot, seedRoot, torrentRoot, "coll")
		if _, err := ingest.Run(ctx, store, options); err == nil {
			t.Fatal("conflicting seed directory accepted")
		}
		collection, err := store.EnsureCollection(ctx, "coll")
		if err != nil {
			t.Fatalf("collection not available: %v", err)
		}
		paths, err := store.CollectionPaths(ctx, collection.ID)
		if err != nil {
			t.Fatalf("list recorded paths: %v", err)
		}
		if len(paths) != 0 {
			t.Fatalf("incomplete dataset published: %+v", paths)
		}
		if content, err := os.ReadFile(sentinel); err != nil || string(content) != "keep" {
			t.Fatalf("existing seed directory changed: %q, %v", content, err)
		}
		entries, err := os.ReadDir(seedRoot)
		if err != nil {
			t.Fatalf("read seed root: %v", err)
		}
		if len(entries) != 1 || entries[0].Name() != "coll-000001" {
			t.Fatalf("seed root entries = %+v, want only conflicting directory", entries)
		}
		torrentEntries, err := os.ReadDir(torrentRoot)
		if err != nil {
			t.Fatalf("read torrent root: %v", err)
		}
		if len(torrentEntries) != 0 {
			t.Fatalf("torrent root entries = %+v, want none", torrentEntries)
		}
	})

	t.Run("conflicting torrent file is not published", func(t *testing.T) {
		store := openStore(t)
		sourceRoot := t.TempDir()
		writeFile(t, sourceRoot, "a.txt", "content")
		seedRoot := filepath.Join(t.TempDir(), "seed")
		torrentRoot := filepath.Join(t.TempDir(), "torrents")
		if err := os.MkdirAll(torrentRoot, 0o755); err != nil {
			t.Fatalf("create torrent directory: %v", err)
		}
		conflictTorrent := filepath.Join(torrentRoot, "coll-000001.torrent")
		if err := os.WriteFile(conflictTorrent, []byte("keep"), 0o644); err != nil {
			t.Fatalf("write conflicting torrent: %v", err)
		}
		options := testOptions(sourceRoot, seedRoot, torrentRoot, "coll")
		if _, err := ingest.Run(ctx, store, options); err == nil {
			t.Fatal("conflicting torrent file accepted")
		}
		entries, err := os.ReadDir(seedRoot)
		if err != nil {
			t.Fatalf("read seed root: %v", err)
		}
		if len(entries) != 0 {
			t.Fatalf("seed root entries = %+v, want none", entries)
		}
		if content, err := os.ReadFile(conflictTorrent); err != nil || string(content) != "keep" {
			t.Fatalf("existing torrent changed: %q, %v", content, err)
		}
	})
}

func TestEnsureOutsideSource(t *testing.T) {
	sourceRoot := t.TempDir()
	for _, output := range []string{
		sourceRoot,
		filepath.Join(sourceRoot, "seed"),
		filepath.Join(sourceRoot, "catalogue.db"),
	} {
		if err := ingest.EnsureOutsideSource(sourceRoot, output); err == nil {
			t.Fatalf("output %s inside source accepted", output)
		}
	}
	outside := filepath.Join(t.TempDir(), "output")
	if err := ingest.EnsureOutsideSource(sourceRoot, outside); err != nil {
		t.Fatalf("outside output rejected: %v", err)
	}

	aliasRoot := t.TempDir()
	alias := filepath.Join(aliasRoot, "alias")
	if err := os.Symlink(sourceRoot, alias); err != nil {
		t.Fatalf("create source alias: %v", err)
	}
	for _, output := range []string{
		filepath.Join(alias, "new", "catalogue.db"),
		filepath.Join(alias, "seed"),
	} {
		if err := ingest.EnsureOutsideSource(sourceRoot, output); err == nil {
			t.Fatalf("symlinked output %s inside source accepted", output)
		}
	}
	sourceAlias := filepath.Join(aliasRoot, "source-alias")
	if err := os.Symlink(sourceRoot, sourceAlias); err != nil {
		t.Fatalf("create source path alias: %v", err)
	}
	if err := ingest.EnsureOutsideSource(sourceAlias, filepath.Join(sourceRoot, "out")); err == nil {
		t.Fatal("output inside symlinked source accepted")
	}
	dangling := filepath.Join(aliasRoot, "dangling.db")
	if err := os.Symlink(filepath.Join(sourceRoot, "catalogue.db"), dangling); err != nil {
		t.Fatalf("create dangling output symlink: %v", err)
	}
	if err := ingest.EnsureOutsideSource(sourceRoot, dangling); err == nil {
		t.Fatal("dangling symlink to source accepted")
	}
}

func TestRunFallsBackWhenReusedSeedMissingOrCorrupt(t *testing.T) {
	ctx := context.Background()
	const content = "shared content"
	for _, testCase := range []struct {
		name   string
		damage func(*testing.T, string)
		check  func(*testing.T, string)
	}{
		{
			name: "missing",
			damage: func(t *testing.T, path string) {
				if err := os.Remove(path); err != nil {
					t.Fatalf("remove reused seed: %v", err)
				}
			},
			check: func(t *testing.T, path string) {
				if _, err := os.Stat(path); !os.IsNotExist(err) {
					t.Fatalf("missing seed was recreated: %v", err)
				}
			},
		},
		{
			name: "corrupt same size",
			damage: func(t *testing.T, path string) {
				if err := os.Remove(path); err != nil {
					t.Fatalf("remove reused seed: %v", err)
				}
				if err := os.WriteFile(path, []byte(strings.Repeat("x", len(content))), 0o644); err != nil {
					t.Fatalf("write corrupt seed: %v", err)
				}
			},
			check: func(t *testing.T, path string) {
				actual, err := os.ReadFile(path)
				if err != nil || string(actual) != strings.Repeat("x", len(content)) {
					t.Fatalf("older seed changed: %q, %v", actual, err)
				}
			},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			sourceRoot := t.TempDir()
			seedRoot := filepath.Join(t.TempDir(), "seed")
			torrentRoot := filepath.Join(t.TempDir(), "torrents")
			store := openStore(t)
			writeFile(t, sourceRoot, "a.txt", content)
			options := testOptions(sourceRoot, seedRoot, torrentRoot, "coll")
			first, err := ingest.Run(ctx, store, options)
			if err != nil {
				t.Fatalf("first ingest: %v", err)
			}
			if len(first.Datasets) != 1 {
				t.Fatalf("first datasets = %+v", first.Datasets)
			}
			hash := contentHash(content)
			firstSeed := seedFilePath(seedRoot, first.Datasets[0].Name, hash)
			testCase.damage(t, firstSeed)

			duplicateSource := writeFile(t, sourceRoot, "b.txt", content)
			second, err := ingest.Run(ctx, store, options)
			if err != nil {
				t.Fatalf("second ingest: %v", err)
			}
			if len(second.Datasets) != 1 || second.Datasets[0].SizeBytes != int64(len(content)+len(manifest.Line(hash, "b.txt"))) {
				t.Fatalf("second datasets = %+v", second.Datasets)
			}
			secondSeed := seedFilePath(seedRoot, second.Datasets[0].Name, hash)
			requireSameInode(t, duplicateSource, secondSeed)
			if actual, err := os.ReadFile(secondSeed); err != nil || string(actual) != content {
				t.Fatalf("new seed = %q, %v; want %q", actual, err, content)
			}
			testCase.check(t, firstSeed)
			recovered := recoverDataset(t, filepath.Join(torrentRoot, second.Datasets[0].Name+".torrent"), filepath.Join(seedRoot, second.Datasets[0].Name))
			if len(recovered) != 1 || string(recovered["b.txt"]) != content {
				t.Fatalf("recovered = %+v", recovered)
			}
		})
	}
}

func TestRunRejectsPathPrefixConflicts(t *testing.T) {
	ctx := context.Background()
	t.Run("existing file blocks new child", func(t *testing.T) {
		sourceRoot := t.TempDir()
		seedRoot := filepath.Join(t.TempDir(), "seed")
		torrentRoot := filepath.Join(t.TempDir(), "torrents")
		store := openStore(t)
		parentPath := writeFile(t, sourceRoot, "parent", "old")
		options := testOptions(sourceRoot, seedRoot, torrentRoot, "coll")
		if _, err := ingest.Run(ctx, store, options); err != nil {
			t.Fatalf("first ingest: %v", err)
		}
		if err := os.Remove(parentPath); err != nil {
			t.Fatalf("remove source file: %v", err)
		}
		writeFile(t, sourceRoot, "parent/child.txt", "new")
		if _, err := ingest.Run(ctx, store, options); err == nil {
			t.Fatal("child path under existing file accepted")
		}
		if entries, err := os.ReadDir(seedRoot); err != nil || len(entries) != 1 {
			t.Fatalf("seed root changed: %+v, %v", entries, err)
		}
	})

	t.Run("existing child blocks new file", func(t *testing.T) {
		sourceRoot := t.TempDir()
		seedRoot := filepath.Join(t.TempDir(), "seed")
		torrentRoot := filepath.Join(t.TempDir(), "torrents")
		store := openStore(t)
		writeFile(t, sourceRoot, "dir/file.txt", "old")
		options := testOptions(sourceRoot, seedRoot, torrentRoot, "coll")
		if _, err := ingest.Run(ctx, store, options); err != nil {
			t.Fatalf("first ingest: %v", err)
		}
		if err := os.RemoveAll(filepath.Join(sourceRoot, "dir")); err != nil {
			t.Fatalf("remove source directory: %v", err)
		}
		writeFile(t, sourceRoot, "dir", "new")
		if _, err := ingest.Run(ctx, store, options); err == nil {
			t.Fatal("file path over existing child accepted")
		}
		if entries, err := os.ReadDir(seedRoot); err != nil || len(entries) != 1 {
			t.Fatalf("seed root changed: %+v, %v", entries, err)
		}
	})
}

func TestRunTorrentTotalLengthAtCap(t *testing.T) {
	ctx := context.Background()
	firstContent := "alpha"
	firstPath := "first.txt"
	secondContent := "beta"
	secondPath := `special\name.txt`
	firstLine := manifest.Line(contentHash(firstContent), firstPath)
	secondLine := manifest.Line(contentHash(secondContent), secondPath)
	total := int64(len(firstContent) + len(secondContent) + len(firstLine) + len(secondLine))

	t.Run("fits at cap", func(t *testing.T) {
		sourceRoot := t.TempDir()
		seedRoot := filepath.Join(t.TempDir(), "seed")
		torrentRoot := filepath.Join(t.TempDir(), "torrents")
		store := openStore(t)
		writeFile(t, sourceRoot, firstPath, firstContent)
		writeFile(t, sourceRoot, secondPath, secondContent)
		options := testOptions(sourceRoot, seedRoot, torrentRoot, "coll")
		options.SizeCap = total
		options.FileCap = 10
		result, err := ingest.Run(ctx, store, options)
		if err != nil {
			t.Fatalf("ingest: %v", err)
		}
		if len(result.Datasets) != 1 || result.Datasets[0].SizeBytes != total {
			t.Fatalf("datasets = %+v, want one dataset of size %d", result.Datasets, total)
		}
		_, info := readTorrentInfo(t, filepath.Join(torrentRoot, result.Datasets[0].Name+".torrent"))
		if info.TotalLength() != total || info.TotalLength() != options.SizeCap {
			t.Fatalf("torrent total length = %d, want %d", info.TotalLength(), total)
		}
	})

	t.Run("splits when manifest exceeds cap", func(t *testing.T) {
		sourceRoot := t.TempDir()
		seedRoot := filepath.Join(t.TempDir(), "seed")
		torrentRoot := filepath.Join(t.TempDir(), "torrents")
		store := openStore(t)
		writeFile(t, sourceRoot, firstPath, firstContent)
		writeFile(t, sourceRoot, secondPath, secondContent)
		options := testOptions(sourceRoot, seedRoot, torrentRoot, "coll")
		options.SizeCap = total - 1
		options.FileCap = 10
		result, err := ingest.Run(ctx, store, options)
		if err != nil {
			t.Fatalf("ingest: %v", err)
		}
		if len(result.Datasets) != 2 {
			t.Fatalf("datasets = %+v, want two datasets", result.Datasets)
		}
		for _, dataset := range result.Datasets {
			if dataset.SizeBytes > options.SizeCap {
				t.Fatalf("dataset size %d exceeds cap %d", dataset.SizeBytes, options.SizeCap)
			}
			_, info := readTorrentInfo(t, filepath.Join(torrentRoot, dataset.Name+".torrent"))
			if info.TotalLength() != dataset.SizeBytes {
				t.Fatalf("torrent total length = %d, want %d", info.TotalLength(), dataset.SizeBytes)
			}
		}
	})

	t.Run("single file including manifest becomes singleton", func(t *testing.T) {
		sourceRoot := t.TempDir()
		seedRoot := filepath.Join(t.TempDir(), "seed")
		torrentRoot := filepath.Join(t.TempDir(), "torrents")
		store := openStore(t)
		writeFile(t, sourceRoot, firstPath, firstContent)
		singleSize := int64(len(firstContent) + len(firstLine))
		options := testOptions(sourceRoot, seedRoot, torrentRoot, "coll")
		options.SizeCap = singleSize - 1
		options.FileCap = 10
		result, err := ingest.Run(ctx, store, options)
		if err != nil {
			t.Fatalf("ingest: %v", err)
		}
		if len(result.Datasets) != 1 || result.Datasets[0].SizeBytes != singleSize {
			t.Fatalf("datasets = %+v, want one singleton of size %d", result.Datasets, singleSize)
		}
		_, info := readTorrentInfo(t, filepath.Join(torrentRoot, result.Datasets[0].Name+".torrent"))
		if info.TotalLength() != singleSize || info.TotalLength() != result.Datasets[0].SizeBytes {
			t.Fatalf("torrent total length = %d, want %d", info.TotalLength(), singleSize)
		}
	})
}

func TestRunMissingSource(t *testing.T) {
	store := openStore(t)
	options := testOptions(
		filepath.Join(t.TempDir(), "missing"),
		filepath.Join(t.TempDir(), "seed"),
		filepath.Join(t.TempDir(), "torrents"),
		"coll",
	)
	if _, err := ingest.Run(context.Background(), store, options); err == nil {
		t.Fatal("missing source accepted")
	}
}
