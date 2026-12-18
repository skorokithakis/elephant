package catalogue_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/skorokithakis/elephant/internal/catalogue"
)

func TestCatalogueStoresIncrementalDatasets(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "catalogue.db")

	catalogueStore, err := catalogue.Open(path)
	if err != nil {
		t.Fatalf("open catalogue: %v", err)
	}

	collection, err := catalogueStore.EnsureCollection(ctx, "gutenberg")
	if err != nil {
		t.Fatalf("ensure collection: %v", err)
	}
	again, err := catalogueStore.EnsureCollection(ctx, "gutenberg")
	if err != nil {
		t.Fatalf("ensure existing collection: %v", err)
	}
	if again.ID != collection.ID {
		t.Fatalf("collection id changed from %d to %d", collection.ID, again.ID)
	}

	sequence, err := catalogueStore.NextDatasetSequence(ctx, collection.ID)
	if err != nil {
		t.Fatalf("next sequence: %v", err)
	}
	if sequence != 1 {
		t.Fatalf("first sequence = %d, want 1", sequence)
	}

	hashA := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	hashB := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	first, err := catalogueStore.CreateDataset(ctx, catalogue.DatasetParams{
		CollectionID: collection.ID,
		Sequence:     1,
		InfoHash:     "info-one",
		Files: []catalogue.DatasetFile{
			{Hash: hashB, Size: 50, Paths: []string{"b.txt"}},
			{Hash: hashA, Size: 100, Paths: []string{"dup/a.txt", "a.txt"}},
		},
	})
	if err != nil {
		t.Fatalf("create first dataset: %v", err)
	}
	if first.Name != "gutenberg-000001" {
		t.Fatalf("dataset name = %q, want gutenberg-000001", first.Name)
	}
	if first.SizeBytes != 370 {
		t.Fatalf("dataset size = %d, want 370", first.SizeBytes)
	}
	if first.InfoHash != "info-one" {
		t.Fatalf("new dataset info hash = %q, want info-one", first.InfoHash)
	}

	datasetWithFile, err := catalogueStore.DatasetWithFile(ctx, hashA)
	if err != nil || datasetWithFile != first {
		t.Fatalf("dataset with hash A = %+v, %v; want %+v", datasetWithFile, err, first)
	}
	if datasetWithFile.SizeBytes != 370 {
		t.Fatalf("dataset with hash A size = %d, want 370", datasetWithFile.SizeBytes)
	}

	sequence, err = catalogueStore.NextDatasetSequence(ctx, collection.ID)
	if err != nil {
		t.Fatalf("next sequence: %v", err)
	}
	if sequence != 2 {
		t.Fatalf("second sequence = %d, want 2", sequence)
	}
	second, err := catalogueStore.CreateDataset(ctx, catalogue.DatasetParams{
		CollectionID: collection.ID,
		Sequence:     2,
		InfoHash:     "info-two",
		Files: []catalogue.DatasetFile{
			{Hash: hashA, Size: 100, Paths: []string{"new-name.txt"}},
		},
	})
	if err != nil {
		t.Fatalf("create second dataset: %v", err)
	}
	if second.SizeBytes != 179 {
		t.Fatalf("second dataset size = %d, want 179", second.SizeBytes)
	}

	paths, err := catalogueStore.CollectionPaths(ctx, collection.ID)
	if err != nil {
		t.Fatalf("collection paths: %v", err)
	}
	expectedPaths := map[string]string{
		"a.txt":        hashA,
		"b.txt":        hashB,
		"dup/a.txt":    hashA,
		"new-name.txt": hashA,
	}
	if len(paths) != len(expectedPaths) {
		t.Fatalf("collection paths = %+v, want %d entries", paths, len(expectedPaths))
	}
	for _, recorded := range paths {
		if expectedPaths[recorded.Path] != recorded.Hash {
			t.Fatalf("path %q has hash %q, want %q", recorded.Path, recorded.Hash, expectedPaths[recorded.Path])
		}
	}

	if second.Name != "gutenberg-000002" || second.InfoHash != "info-two" {
		t.Fatalf("second dataset = %+v", second)
	}

	if err := catalogueStore.Close(); err != nil {
		t.Fatalf("close catalogue: %v", err)
	}
	reopened, err := catalogue.Open(path)
	if err != nil {
		t.Fatalf("reopen catalogue: %v", err)
	}
	defer reopened.Close()
	persisted, err := reopened.DatasetWithFile(ctx, hashA)
	if err != nil {
		t.Fatalf("read persisted dataset: %v", err)
	}
	if persisted != first {
		t.Fatalf("persisted dataset = %+v, want %+v", persisted, first)
	}
	persistedPaths, err := reopened.CollectionPaths(ctx, collection.ID)
	if err != nil {
		t.Fatalf("read persisted paths: %v", err)
	}
	if len(persistedPaths) != len(expectedPaths) {
		t.Fatalf("persisted paths = %+v, want %d entries", persistedPaths, len(expectedPaths))
	}
}

func TestCatalogueRejectsInvalidDatasets(t *testing.T) {
	ctx := context.Background()
	catalogueStore, err := catalogue.Open(":memory:")
	if err != nil {
		t.Fatalf("open catalogue: %v", err)
	}
	defer catalogueStore.Close()

	if _, err := catalogueStore.EnsureCollection(ctx, ""); err == nil {
		t.Fatal("empty collection name accepted")
	}
	if _, err := catalogueStore.NextDatasetSequence(ctx, 99); !errors.Is(err, catalogue.ErrNotFound) {
		t.Fatalf("next sequence for missing collection error = %v, want ErrNotFound", err)
	}

	collection, err := catalogueStore.EnsureCollection(ctx, "gutenberg")
	if err != nil {
		t.Fatalf("ensure collection: %v", err)
	}
	hashA := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	hashB := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

	if _, err := catalogueStore.CreateDataset(ctx, catalogue.DatasetParams{
		CollectionID: 99,
		Sequence:     1,
		Files:        []catalogue.DatasetFile{{Hash: hashA, Size: 10, Paths: []string{"a.txt"}}},
	}); !errors.Is(err, catalogue.ErrNotFound) {
		t.Fatalf("missing collection error = %v, want ErrNotFound", err)
	}

	first, err := catalogueStore.CreateDataset(ctx, catalogue.DatasetParams{
		CollectionID: collection.ID,
		Sequence:     1,
		InfoHash:     "info-one",
		Files:        []catalogue.DatasetFile{{Hash: hashA, Size: 10, Paths: []string{"a.txt", "dir/file.txt"}}},
	})
	if err != nil {
		t.Fatalf("create valid dataset: %v", err)
	}

	failures := []struct {
		name   string
		params catalogue.DatasetParams
	}{
		{
			name: "duplicate sequence",
			params: catalogue.DatasetParams{
				CollectionID: collection.ID,
				Sequence:     1,
				Files:        []catalogue.DatasetFile{{Hash: hashB, Size: 5, Paths: []string{"b.txt"}}},
			},
		},
		{
			name: "file size conflict",
			params: catalogue.DatasetParams{
				CollectionID: collection.ID,
				Sequence:     2,
				Files:        []catalogue.DatasetFile{{Hash: hashA, Size: 11, Paths: []string{"other.txt"}}},
			},
		},
		{
			name: "duplicate path",
			params: catalogue.DatasetParams{
				CollectionID: collection.ID,
				Sequence:     2,
				Files: []catalogue.DatasetFile{
					{Hash: hashA, Size: 10, Paths: []string{"same.txt"}},
					{Hash: hashB, Size: 5, Paths: []string{"same.txt"}},
				},
			},
		},
		{
			name: "existing file as prefix",
			params: catalogue.DatasetParams{
				CollectionID: collection.ID,
				Sequence:     2,
				Files:        []catalogue.DatasetFile{{Hash: hashB, Size: 5, Paths: []string{"a.txt/child.txt"}}},
			},
		},
		{
			name: "new path as prefix of existing path",
			params: catalogue.DatasetParams{
				CollectionID: collection.ID,
				Sequence:     2,
				Files:        []catalogue.DatasetFile{{Hash: hashB, Size: 5, Paths: []string{"dir"}}},
			},
		},
		{
			name: "dataset path prefix conflict",
			params: catalogue.DatasetParams{
				CollectionID: collection.ID,
				Sequence:     2,
				Files: []catalogue.DatasetFile{
					{Hash: hashB, Size: 5, Paths: []string{"new/path.txt"}},
					{Hash: "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", Size: 5, Paths: []string{"new"}},
				},
			},
		},
		{
			name: "duplicate info hash",
			params: catalogue.DatasetParams{
				CollectionID: collection.ID,
				Sequence:     2,
				InfoHash:     "info-one",
				Files:        []catalogue.DatasetFile{{Hash: hashB, Size: 5, Paths: []string{"b.txt"}}},
			},
		},
		{
			name: "empty files",
			params: catalogue.DatasetParams{
				CollectionID: collection.ID,
				Sequence:     2,
			},
		},
	}
	for _, failure := range failures {
		if _, err := catalogueStore.CreateDataset(ctx, failure.params); err == nil {
			t.Fatalf("%s: dataset was accepted", failure.name)
		}
	}

	persisted, err := catalogueStore.DatasetWithFile(ctx, hashA)
	if err != nil || persisted != first {
		t.Fatalf("first dataset after failed creates = %+v, %v; want %+v", persisted, err, first)
	}
	paths, err := catalogueStore.CollectionPaths(ctx, collection.ID)
	if err != nil {
		t.Fatalf("collection paths: %v", err)
	}
	if len(paths) != 2 || paths[0].Path != "a.txt" || paths[0].Hash != hashA ||
		paths[1].Path != "dir/file.txt" || paths[1].Hash != hashA {
		t.Fatalf("collection paths after failed creates = %+v", paths)
	}
}

func TestCatalogueSerializesConcurrentPathCreation(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "catalogue.db")

	first, err := catalogue.Open(path)
	if err != nil {
		t.Fatalf("open first catalogue: %v", err)
	}
	defer first.Close()
	second, err := catalogue.Open(path)
	if err != nil {
		t.Fatalf("open second catalogue: %v", err)
	}
	defer second.Close()

	collection, err := first.EnsureCollection(ctx, "gutenberg")
	if err != nil {
		t.Fatalf("ensure collection: %v", err)
	}
	hashA := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	hashB := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	start := make(chan struct{})
	results := make(chan error, 2)
	go func() {
		<-start
		_, err := first.CreateDataset(ctx, catalogue.DatasetParams{
			CollectionID: collection.ID,
			Sequence:     1,
			InfoHash:     "info-one",
			Files:        []catalogue.DatasetFile{{Hash: hashA, Size: 10, Paths: []string{"same.txt"}}},
		})
		results <- err
	}()
	go func() {
		<-start
		_, err := second.CreateDataset(ctx, catalogue.DatasetParams{
			CollectionID: collection.ID,
			Sequence:     2,
			InfoHash:     "info-two",
			Files:        []catalogue.DatasetFile{{Hash: hashB, Size: 10, Paths: []string{"same.txt"}}},
		})
		results <- err
	}()
	close(start)

	successes := 0
	for range 2 {
		if err := <-results; err == nil {
			successes++
		}
	}
	if successes != 1 {
		t.Fatalf("successful concurrent creates = %d, want 1", successes)
	}
	paths, err := first.CollectionPaths(ctx, collection.ID)
	if err != nil {
		t.Fatalf("collection paths: %v", err)
	}
	if len(paths) != 1 || paths[0].Path != "same.txt" {
		t.Fatalf("collection paths = %+v, want one same.txt path", paths)
	}
}
