package published_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/skorokithakis/elephant/internal/catalogue"
	"github.com/skorokithakis/elephant/internal/published"
)

func openCatalogue(t *testing.T) *catalogue.Catalogue {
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

func createDataset(t *testing.T, store *catalogue.Catalogue, collectionID, sequence int64, infoHash string) catalogue.Dataset {
	t.Helper()
	dataset, err := store.CreateDataset(context.Background(), catalogue.DatasetParams{
		CollectionID: collectionID,
		Sequence:     sequence,
		InfoHash:     infoHash,
		Files: []catalogue.DatasetFile{{
			Hash:  strings.Repeat("a", 64),
			Size:  10,
			Paths: []string{fmt.Sprintf("file-%d.txt", sequence)},
		}},
	})
	if err != nil {
		t.Fatalf("create dataset %d: %v", sequence, err)
	}
	return dataset
}

func TestStoreBuildsDeterministicIndexAndDiscoversNewDatasets(t *testing.T) {
	ctx := context.Background()
	store := openCatalogue(t)
	collection, err := store.EnsureCollection(ctx, "coll")
	if err != nil {
		t.Fatalf("ensure collection: %v", err)
	}
	hashHigh := strings.Repeat("f", 40)
	hashLow := strings.Repeat("0", 40)
	createDataset(t, store, collection.ID, 1, hashHigh)
	lowDataset := createDataset(t, store, collection.ID, 2, hashLow)
	createDataset(t, store, collection.ID, 3, "")

	publishedStore := published.NewStore(store)
	if err := publishedStore.Refresh(ctx); err != nil {
		t.Fatalf("refresh published store: %v", err)
	}
	snapshot := publishedStore.Snapshot()
	if len(snapshot.Datasets()) != 2 {
		t.Fatalf("datasets = %+v, want 2 published datasets", snapshot.Datasets())
	}
	expectedIndex := fmt.Sprintf("%s coll-000002\n%s coll-000001\n", hashLow, hashHigh)
	if string(snapshot.Index()) != expectedIndex {
		t.Fatalf("index = %q, want %q", snapshot.Index(), expectedIndex)
	}
	sum := sha256.Sum256([]byte(expectedIndex))
	if snapshot.IndexHash() != hex.EncodeToString(sum[:]) {
		t.Fatalf("index hash = %q, want %q", snapshot.IndexHash(), hex.EncodeToString(sum[:]))
	}
	if dataset, found := snapshot.Dataset(hashLow); !found || dataset.Name != "coll-000002" || dataset.SizeBytes != lowDataset.SizeBytes {
		t.Fatalf("dataset %s = %+v, %v; want name coll-000002 size %d", hashLow, dataset, found, lowDataset.SizeBytes)
	}
	if _, found := snapshot.Dataset(strings.Repeat("1", 40)); found {
		t.Fatal("unknown dataset found in snapshot")
	}

	hashNew := strings.Repeat("5", 40)
	createDataset(t, store, collection.ID, 4, hashNew)
	if err := publishedStore.Refresh(ctx); err != nil {
		t.Fatalf("refresh after new dataset: %v", err)
	}
	updated := publishedStore.Snapshot()
	if len(updated.Datasets()) != 3 {
		t.Fatalf("updated datasets = %+v, want 3", updated.Datasets())
	}
	expectedUpdatedIndex := fmt.Sprintf("%s coll-000002\n%s coll-000004\n%s coll-000001\n", hashLow, hashNew, hashHigh)
	if string(updated.Index()) != expectedUpdatedIndex {
		t.Fatalf("updated index = %q, want %q", updated.Index(), expectedUpdatedIndex)
	}
	if len(snapshot.Datasets()) != 2 {
		t.Fatalf("old snapshot changed to %+v", snapshot.Datasets())
	}
}

func TestStoreRejectsInvalidDatasetAndKeepsSnapshot(t *testing.T) {
	ctx := context.Background()
	store := openCatalogue(t)
	collection, err := store.EnsureCollection(ctx, "coll")
	if err != nil {
		t.Fatalf("ensure collection: %v", err)
	}
	createDataset(t, store, collection.ID, 1, "not-an-info-hash")

	publishedStore := published.NewStore(store)
	if err := publishedStore.Refresh(ctx); err == nil {
		t.Fatal("invalid info hash was published")
	}
	emptyHash := sha256.Sum256(nil)
	if snapshot := publishedStore.Snapshot(); len(snapshot.Datasets()) != 0 || len(snapshot.Index()) != 0 ||
		snapshot.IndexHash() != hex.EncodeToString(emptyHash[:]) {
		t.Fatalf("snapshot after failed refresh = %+v, hash %q", snapshot.Datasets(), snapshot.IndexHash())
	}
}
