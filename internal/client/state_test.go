package client

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func writeStoreState(t *testing.T, root string, state persistentState) {
	t.Helper()
	encoded, err := encodePersistentState(state)
	if err != nil {
		t.Fatalf("encode state: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, StateFileName), encoded, 0o644); err != nil {
		t.Fatalf("write state: %v", err)
	}
}

func TestDatasetStoreMarksAndEvictsOldestMarkedDatasets(t *testing.T) {
	root := t.TempDir()
	hashA := strings.Repeat("a", 40)
	hashB := strings.Repeat("b", 40)
	hashC := strings.Repeat("c", 40)
	hashD := strings.Repeat("d", 40)
	for _, infoHash := range []string{hashA, hashB, hashC} {
		if err := os.Mkdir(filepath.Join(root, infoHash), 0o755); err != nil {
			t.Fatalf("create dataset dir: %v", err)
		}
	}
	writeStoreState(t, root, persistentState{
		Version:  stateVersion,
		NextMark: 2,
		Datasets: map[string]persistentDatasetState{
			hashA: {SizeBytes: 60},
			hashB: {SizeBytes: 70, UnwantedMark: 1},
			hashC: {SizeBytes: 20, UnwantedMark: 2},
		},
	})
	const totalBytes int64 = 4196
	store, err := newDatasetStore(root, totalBytes)
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	if budget := store.datasetBudget(); budget != 100 {
		t.Fatalf("dataset budget = %d, want 100", budget)
	}
	plan, err := store.PreparePoll(
		[]string{hashA, hashD},
		map[string]int64{hashA: 60, hashD: 40},
		pollMetadataChanges{},
	)
	if err != nil {
		t.Fatalf("prepare poll: %v", err)
	}
	if !reflect.DeepEqual(plan.evictions, []string{hashB, hashC}) {
		t.Fatalf("evictions = %v, want oldest marked B then C", plan.evictions)
	}
	for _, infoHash := range []string{hashB, hashC} {
		if _, deleted := plan.torrentDeletes[infoHash]; !deleted {
			t.Fatalf("evicted dataset %s not marked for torrent cleanup", infoHash)
		}
	}
	if _, kept := plan.state.Datasets[hashA]; !kept {
		t.Fatal("wanted dataset A missing from planned state")
	}
	if _, kept := plan.state.Datasets[hashD]; !kept {
		t.Fatal("new wanted dataset D missing from planned state")
	}
	if _, kept := plan.state.Datasets[hashB]; kept {
		t.Fatal("evicted dataset B remained in planned state")
	}
	if _, err := os.Stat(filepath.Join(root, hashB)); err != nil {
		t.Fatalf("prepare mutated evicted dataset directory: %v", err)
	}

	emptyPlan, err := store.PreparePoll(nil, nil, pollMetadataChanges{})
	if err != nil {
		t.Fatalf("prepare empty wanted list: %v", err)
	}
	if len(emptyPlan.evictions) != 0 {
		t.Fatalf("empty wanted list evicted %v", emptyPlan.evictions)
	}
	if len(emptyPlan.state.Datasets) != 3 {
		t.Fatalf("empty wanted list planned state = %+v", emptyPlan.state)
	}
	for _, infoHash := range []string{hashA, hashB, hashC} {
		if emptyPlan.state.Datasets[infoHash].UnwantedMark == 0 {
			t.Fatalf("empty wanted list did not mark dataset %s unwanted", infoHash)
		}
	}
	evictionPlan, err := store.PreparePoll(
		[]string{hashD},
		map[string]int64{hashD: 100},
		pollMetadataChanges{},
	)
	if err != nil {
		t.Fatalf("prepare direct replacement poll: %v", err)
	}
	if !reflect.DeepEqual(evictionPlan.evictions, []string{hashB, hashC, hashA}) {
		t.Fatalf("newly unwanted eviction order = %v, want B, C, A", evictionPlan.evictions)
	}
}

func TestDatasetStoreReplacesFullStoreWithNewWanted(t *testing.T) {
	root := t.TempDir()
	hashA := strings.Repeat("a", 40)
	hashB := strings.Repeat("b", 40)
	for _, infoHash := range []string{hashA, hashB} {
		if err := os.Mkdir(filepath.Join(root, infoHash), 0o755); err != nil {
			t.Fatalf("create dataset dir: %v", err)
		}
	}
	writeStoreState(t, root, persistentState{
		Version: stateVersion,
		Datasets: map[string]persistentDatasetState{
			hashA: {SizeBytes: 100, Wanted: true},
		},
	})
	const totalBytes int64 = 4196
	store, err := newDatasetStore(root, totalBytes)
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	emptyPlan, err := store.PreparePoll(nil, nil, pollMetadataChanges{})
	if err != nil {
		t.Fatalf("prepare empty wanted: %v", err)
	}
	if len(emptyPlan.evictions) != 0 {
		t.Fatalf("empty wanted evicted %v", emptyPlan.evictions)
	}
	if emptyPlan.state.Datasets[hashA].Wanted || emptyPlan.state.Datasets[hashA].UnwantedMark == 0 {
		t.Fatalf("empty wanted state = %+v", emptyPlan.state.Datasets[hashA])
	}
	plan, err := store.PreparePoll([]string{hashB}, map[string]int64{hashB: 100}, pollMetadataChanges{})
	if err != nil {
		t.Fatalf("prepare direct full-store replacement: %v", err)
	}
	if !reflect.DeepEqual(plan.evictions, []string{hashA}) {
		t.Fatalf("direct replacement evictions = %v, want [%s]", plan.evictions, hashA)
	}
	entryB, found := plan.state.Datasets[hashB]
	if !found || !entryB.Wanted || entryB.UnwantedMark != 0 {
		t.Fatalf("replacement state B = %+v, found=%v", entryB, found)
	}
	if _, found := plan.state.Datasets[hashA]; found {
		t.Fatal("replaced dataset A remains in planned state")
	}
}

func TestDatasetStoreBudgetsMetadataBeforePersistence(t *testing.T) {
	root := t.TempDir()
	hashA := strings.Repeat("a", 40)
	hashD := strings.Repeat("d", 40)
	const totalBytes int64 = 4196
	store, err := newDatasetStore(root, totalBytes)
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	allowance := store.allowance()
	_, err = store.PreparePoll([]string{hashD}, map[string]int64{hashD: 10}, pollMetadataChanges{
		newTorrentSizes: map[string]int64{hashD: allowance + 1},
	})
	if err == nil {
		t.Fatal("oversized metadata addition accepted")
	}
	if _, err := os.Stat(filepath.Join(root, StateFileName)); !os.IsNotExist(err) {
		t.Fatalf("state persisted after metadata budget failure: %v", err)
	}

	torrentsDir := filepath.Join(root, TorrentsDirName)
	if err := os.Mkdir(torrentsDir, 0o755); err != nil {
		t.Fatalf("create torrents dir: %v", err)
	}
	hashStale := strings.Repeat("e", 40)
	if err := os.WriteFile(torrentPath(root, hashStale), make([]byte, 512), 0o644); err != nil {
		t.Fatalf("write stale torrent: %v", err)
	}
	plan, err := store.PreparePoll([]string{hashA}, map[string]int64{hashA: 10}, pollMetadataChanges{
		newTorrentSizes: map[string]int64{hashA: 128},
		staleTorrents:   map[string]struct{}{hashStale: {}},
	})
	if err != nil {
		t.Fatalf("prepare with stale metadata reclaim: %v", err)
	}
	if _, deleted := plan.torrentDeletes[hashStale]; !deleted {
		t.Fatal("stale torrent not marked for deletion")
	}
	if err := store.CommitState(plan); err != nil {
		t.Fatalf("commit state: %v", err)
	}
}

func TestDatasetStoreRejectsMetadataPeakEvenWhenFinalFits(t *testing.T) {
	const totalBytes int64 = 4196
	t.Run("stale cache", func(t *testing.T) {
		root := t.TempDir()
		hashNew := strings.Repeat("b", 40)
		hashStale := strings.Repeat("e", 40)
		store, err := newDatasetStore(root, totalBytes)
		if err != nil {
			t.Fatalf("new store: %v", err)
		}
		allowance := store.allowance()
		torrentsDir := filepath.Join(root, TorrentsDirName)
		if err := os.Mkdir(torrentsDir, 0o755); err != nil {
			t.Fatalf("create torrents dir: %v", err)
		}
		if err := os.WriteFile(torrentPath(root, hashStale), make([]byte, int(allowance)), 0o644); err != nil {
			t.Fatalf("write stale torrent: %v", err)
		}
		_, err = store.PreparePoll([]string{hashNew}, map[string]int64{hashNew: 10}, pollMetadataChanges{
			newTorrentSizes: map[string]int64{hashNew: 128},
			staleTorrents:   map[string]struct{}{hashStale: {}},
		})
		if err == nil {
			t.Fatal("metadata peak with stale cache fit allowance")
		}
		if err := os.Remove(torrentPath(root, hashStale)); err != nil {
			t.Fatalf("remove stale torrent: %v", err)
		}
		if _, err := store.PreparePoll([]string{hashNew}, map[string]int64{hashNew: 10}, pollMetadataChanges{
			newTorrentSizes: map[string]int64{hashNew: 128},
			staleTorrents:   map[string]struct{}{hashStale: {}},
		}); err != nil {
			t.Fatalf("final metadata that fits allowance was rejected: %v", err)
		}
	})
	t.Run("evictee torrent", func(t *testing.T) {
		root := t.TempDir()
		hashA := strings.Repeat("a", 40)
		hashB := strings.Repeat("b", 40)
		if err := os.Mkdir(filepath.Join(root, hashA), 0o755); err != nil {
			t.Fatalf("create dataset A dir: %v", err)
		}
		writeStoreState(t, root, persistentState{
			Version: stateVersion,
			Datasets: map[string]persistentDatasetState{
				hashA: {SizeBytes: 100, Wanted: true},
			},
		})
		stateInfo, err := os.Stat(filepath.Join(root, StateFileName))
		if err != nil {
			t.Fatalf("stat state: %v", err)
		}
		store, err := newDatasetStore(root, totalBytes)
		if err != nil {
			t.Fatalf("new store: %v", err)
		}
		allowance := store.allowance()
		torrentsDir := filepath.Join(root, TorrentsDirName)
		if err := os.Mkdir(torrentsDir, 0o755); err != nil {
			t.Fatalf("create torrents dir: %v", err)
		}
		evicteeSize := allowance - stateInfo.Size()
		if evicteeSize <= 0 {
			t.Fatalf("state file %d leaves no room for evictee torrent", stateInfo.Size())
		}
		if err := os.WriteFile(torrentPath(root, hashA), make([]byte, int(evicteeSize)), 0o644); err != nil {
			t.Fatalf("write evictee torrent: %v", err)
		}
		_, err = store.PreparePoll([]string{hashB}, map[string]int64{hashB: 100}, pollMetadataChanges{
			newTorrentSizes: map[string]int64{hashB: 128},
		})
		if err == nil {
			t.Fatal("metadata peak with evictee torrent fit allowance")
		}
		if err := os.Remove(torrentPath(root, hashA)); err != nil {
			t.Fatalf("remove evictee torrent: %v", err)
		}
		plan, err := store.PreparePoll([]string{hashB}, map[string]int64{hashB: 100}, pollMetadataChanges{
			newTorrentSizes: map[string]int64{hashB: 128},
		})
		if err != nil {
			t.Fatalf("final metadata that fits allowance was rejected: %v", err)
		}
		if len(plan.evictions) != 1 || plan.evictions[0] != hashA {
			t.Fatalf("evictions = %v, want [%s]", plan.evictions, hashA)
		}
	})
}

func TestOwnedDatasetDeletionRefusesUnrelatedSymlinks(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	keepPath := filepath.Join(outside, "keep.txt")
	if err := os.WriteFile(keepPath, []byte("keep"), 0o644); err != nil {
		t.Fatalf("write outside file: %v", err)
	}
	infoHash := strings.Repeat("a", 40)
	if err := os.Symlink(outside, filepath.Join(root, infoHash)); err != nil {
		t.Fatalf("create symlink dataset path: %v", err)
	}
	if ownedDatasetDirectoryExists(root, infoHash) {
		t.Fatal("symlinked dataset path treated as owned directory")
	}
	if err := removeOwnedDatasetDirectory(root, infoHash); err == nil {
		t.Fatal("symlinked dataset path removed")
	}
	if content, err := os.ReadFile(keepPath); err != nil || string(content) != "keep" {
		t.Fatalf("unrelated data changed: %q, %v", content, err)
	}
}
