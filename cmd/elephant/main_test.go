package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestIngestRejectsOutputInsideSource(t *testing.T) {
	sourceRoot := t.TempDir()
	if err := os.WriteFile(filepath.Join(sourceRoot, "file.txt"), []byte("content"), 0o644); err != nil {
		t.Fatalf("write source file: %v", err)
	}
	outputRoot := t.TempDir()
	cases := []struct {
		name      string
		catalogue string
		seed      string
		torrents  string
	}{
		{
			name:      "catalogue",
			catalogue: filepath.Join(sourceRoot, "catalogue.db"),
			seed:      filepath.Join(outputRoot, "seed"),
			torrents:  filepath.Join(outputRoot, "torrents"),
		},
		{
			name:      "seed",
			catalogue: filepath.Join(outputRoot, "catalogue.db"),
			seed:      filepath.Join(sourceRoot, "seed"),
			torrents:  filepath.Join(outputRoot, "torrents"),
		},
		{
			name:      "torrents",
			catalogue: filepath.Join(outputRoot, "catalogue.db"),
			seed:      filepath.Join(outputRoot, "seed"),
			torrents:  filepath.Join(sourceRoot, "torrents"),
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			err := run([]string{
				"ingest",
				"-collection", "coll",
				"-catalogue", testCase.catalogue,
				"-seed", testCase.seed,
				"-torrents", testCase.torrents,
				"-tracker", "https://tracker.example/announce",
				sourceRoot,
			})
			if err == nil {
				t.Fatalf("%s output inside source was accepted", testCase.name)
			}
			if _, err := os.Stat(testCase.catalogue); !os.IsNotExist(err) {
				t.Fatalf("catalogue was created at %s", testCase.catalogue)
			}
			if entries, err := os.ReadDir(sourceRoot); err != nil || len(entries) != 1 {
				t.Fatalf("source directory changed: %+v, %v", entries, err)
			}
		})
	}
}

func TestIngestRejectsSymlinkedOutputInsideSource(t *testing.T) {
	sourceRoot := t.TempDir()
	if err := os.WriteFile(filepath.Join(sourceRoot, "file.txt"), []byte("content"), 0o644); err != nil {
		t.Fatalf("write source file: %v", err)
	}
	outputRoot := t.TempDir()
	alias := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(sourceRoot, alias); err != nil {
		t.Fatalf("create source alias: %v", err)
	}
	cases := []struct {
		name      string
		catalogue string
		seed      string
		torrents  string
	}{
		{
			name:      "catalogue through symlink",
			catalogue: filepath.Join(alias, "new", "catalogue.db"),
			seed:      filepath.Join(outputRoot, "seed"),
			torrents:  filepath.Join(outputRoot, "torrents"),
		},
		{
			name:      "seed through symlink",
			catalogue: filepath.Join(outputRoot, "catalogue.db"),
			seed:      filepath.Join(alias, "new-seed"),
			torrents:  filepath.Join(outputRoot, "torrents"),
		},
		{
			name:      "torrents through symlink",
			catalogue: filepath.Join(outputRoot, "catalogue.db"),
			seed:      filepath.Join(outputRoot, "seed"),
			torrents:  filepath.Join(alias, "new-torrents"),
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			err := run([]string{
				"ingest",
				"-collection", "coll",
				"-catalogue", testCase.catalogue,
				"-seed", testCase.seed,
				"-torrents", testCase.torrents,
				"-tracker", "https://tracker.example/announce",
				sourceRoot,
			})
			if err == nil {
				t.Fatalf("%s accepted", testCase.name)
			}
			if _, err := os.Stat(testCase.catalogue); !os.IsNotExist(err) {
				t.Fatalf("catalogue was created at %s", testCase.catalogue)
			}
			if entries, err := os.ReadDir(sourceRoot); err != nil || len(entries) != 1 {
				t.Fatalf("source directory changed: %+v, %v", entries, err)
			}
		})
	}

	t.Run("dangling database symlink", func(t *testing.T) {
		database := filepath.Join(t.TempDir(), "dangling.db")
		if err := os.Symlink(filepath.Join(sourceRoot, "catalogue.db"), database); err != nil {
			t.Fatalf("create dangling database symlink: %v", err)
		}
		err := run([]string{
			"ingest",
			"-collection", "coll",
			"-catalogue", database,
			"-seed", filepath.Join(outputRoot, "seed"),
			"-torrents", filepath.Join(outputRoot, "torrents"),
			"-tracker", "https://tracker.example/announce",
			sourceRoot,
		})
		if err == nil {
			t.Fatal("dangling database symlink accepted")
		}
		if _, err := os.Stat(filepath.Join(sourceRoot, "catalogue.db")); !os.IsNotExist(err) {
			t.Fatal("database target inside source was created")
		}
		if entries, err := os.ReadDir(sourceRoot); err != nil || len(entries) != 1 {
			t.Fatalf("source directory changed: %+v, %v", entries, err)
		}
	})
}

func TestIngestCommandPublishesDataset(t *testing.T) {
	sourceRoot := t.TempDir()
	if err := os.WriteFile(filepath.Join(sourceRoot, "file.txt"), []byte("content"), 0o644); err != nil {
		t.Fatalf("write source file: %v", err)
	}
	outputRoot := t.TempDir()
	cataloguePath := filepath.Join(outputRoot, "catalogue.db")
	seedRoot := filepath.Join(outputRoot, "seed")
	torrentRoot := filepath.Join(outputRoot, "torrents")
	err := run([]string{
		"ingest",
		"-collection", "coll",
		"-catalogue", cataloguePath,
		"-seed", seedRoot,
		"-torrents", torrentRoot,
		"-tracker", "https://tracker.example/announce",
		sourceRoot,
	})
	if err != nil {
		t.Fatalf("run ingest: %v", err)
	}
	if _, err := os.Stat(filepath.Join(cataloguePath)); err != nil {
		t.Fatalf("catalogue missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(seedRoot, "coll-000001", "manifest")); err != nil {
		t.Fatalf("seed manifest missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(torrentRoot, "coll-000001.torrent")); err != nil {
		t.Fatalf("torrent missing: %v", err)
	}
}
