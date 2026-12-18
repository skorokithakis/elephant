package catalogue_test

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/skorokithakis/elephant/internal/catalogue"
)

func TestProcessPollSerializesAssignmentDecisions(t *testing.T) {
	ctx := context.Background()
	store, err := catalogue.Open(filepath.Join(t.TempDir(), "catalogue.db"))
	if err != nil {
		t.Fatalf("open catalogue: %v", err)
	}
	defer store.Close()
	collection, err := store.EnsureCollection(ctx, "coll")
	if err != nil {
		t.Fatalf("ensure collection: %v", err)
	}
	dataset, err := store.CreateDataset(ctx, catalogue.DatasetParams{
		CollectionID: collection.ID,
		Sequence:     1,
		InfoHash:     strings.Repeat("a", 40),
		Files:        []catalogue.DatasetFile{{Hash: strings.Repeat("b", 64), Size: 10, Paths: []string{"file.txt"}}},
	})
	if err != nil {
		t.Fatalf("create dataset: %v", err)
	}

	var active int32
	var maximumActive int32
	decide := func(catalogue.ProviderPollState) ([]int64, error) {
		current := atomic.AddInt32(&active, 1)
		for {
			maximum := atomic.LoadInt32(&maximumActive)
			if current <= maximum || atomic.CompareAndSwapInt32(&maximumActive, maximum, current) {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
		atomic.AddInt32(&active, -1)
		return []int64{dataset.ID}, nil
	}

	const providerCount = 5
	now := time.Now().Unix()
	var waitGroup sync.WaitGroup
	errors := make(chan error, providerCount)
	for index := 0; index < providerCount; index++ {
		waitGroup.Add(1)
		go func(index int) {
			defer waitGroup.Done()
			_, err := store.ProcessPoll(ctx, catalogue.ProviderPollParams{
				TokenHash:      fmt.Sprintf("%064x", index+1),
				Address:        "192.0.2.1",
				Port:           6881,
				AllocatedBytes: dataset.SizeBytes,
				Now:            now,
				LiveSince:      now - 86400,
			}, decide)
			if err != nil {
				errors <- err
			}
		}(index)
	}
	waitGroup.Wait()
	close(errors)
	for err := range errors {
		t.Fatalf("process poll: %v", err)
	}
	if maximumActive != 1 {
		t.Fatalf("concurrent assignment decisions = %d, want 1", maximumActive)
	}
}
