package server

import "testing"

func equalIDs(left, right []int64) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

func rarestOnlyRandom(limit int) int {
	if limit == assignmentRandomDenominator {
		return 1
	}
	return 0
}

func TestAssignDatasetsPicksRarestWithCountCapAndRandomTies(t *testing.T) {
	datasets := []assignmentDataset{
		{ID: 1, SizeBytes: 10},
		{ID: 2, SizeBytes: 10},
		{ID: 3, SizeBytes: 10},
		{ID: 4, SizeBytes: 10},
	}
	wanted := assignDatasets(assignmentInput{
		Datasets:       datasets,
		AllocatedBytes: 20,
		Counts:         map[int64]int{1: 0, 2: 5, 3: 20, 4: 25},
	}, rarestOnlyRandom)
	if !equalIDs(wanted, []int64{1, 2}) {
		t.Fatalf("wanted = %v, want [1 2]", wanted)
	}

	wanted = assignDatasets(assignmentInput{
		Datasets:       datasets[:3],
		AllocatedBytes: 10,
		Counts:         map[int64]int{1: 21, 2: 20, 3: 25},
	}, rarestOnlyRandom)
	if !equalIDs(wanted, []int64{2}) {
		t.Fatalf("capped tie wanted = %v, want [2]", wanted)
	}

	wanted = assignDatasets(assignmentInput{
		Datasets:       datasets[:2],
		AllocatedBytes: 10,
		Counts:         map[int64]int{1: 0, 2: 5},
	}, func(int) int { return 0 })
	if !equalIDs(wanted, []int64{2}) {
		t.Fatalf("random pick wanted = %v, want [2]", wanted)
	}
}

func TestAssignDatasetsFitsSpaceAndKeepsAssignmentsSticky(t *testing.T) {
	wanted := assignDatasets(assignmentInput{
		Datasets: []assignmentDataset{
			{ID: 1, SizeBytes: 10},
			{ID: 2, SizeBytes: 100},
		},
		AllocatedBytes: 20,
	}, rarestOnlyRandom)
	if !equalIDs(wanted, []int64{1}) {
		t.Fatalf("fitting wanted = %v, want [1]", wanted)
	}

	wanted = assignDatasets(assignmentInput{
		Datasets: []assignmentDataset{
			{ID: 1, SizeBytes: 10},
			{ID: 2, SizeBytes: 10},
		},
		AllocatedBytes: 20,
		Current:        []assignmentRecord{{DatasetID: 1, AssignedAt: 1}},
		Counts:         map[int64]int{1: 10, 2: 0},
	}, rarestOnlyRandom)
	if !equalIDs(wanted, []int64{1, 2}) {
		t.Fatalf("sticky wanted = %v, want [1 2]", wanted)
	}
}

func TestAssignDatasetsRetainsFittingExistingAssignmentsOldestFirst(t *testing.T) {
	wanted := assignDatasets(assignmentInput{
		Datasets: []assignmentDataset{
			{ID: 1, SizeBytes: 60},
			{ID: 2, SizeBytes: 70},
			{ID: 3, SizeBytes: 20},
		},
		AllocatedBytes: 90,
		Current: []assignmentRecord{
			{DatasetID: 3, AssignedAt: 3},
			{DatasetID: 1, AssignedAt: 1},
			{DatasetID: 2, AssignedAt: 2},
		},
	}, func(int) int { panic("random called with no free space") })
	if !equalIDs(wanted, []int64{1, 3}) {
		t.Fatalf("wanted = %v, want [1 3]", wanted)
	}
}

func TestAssignDatasetsExcludesUnavailableFromFillButKeepsExisting(t *testing.T) {
	datasets := []assignmentDataset{
		{ID: 1, SizeBytes: 10},
		{ID: 2, SizeBytes: 10, Unavailable: true},
	}
	wanted := assignDatasets(assignmentInput{
		Datasets:       datasets,
		AllocatedBytes: 10,
		Counts:         map[int64]int{1: 5, 2: 0},
	}, rarestOnlyRandom)
	if !equalIDs(wanted, []int64{1}) {
		t.Fatalf("fill wanted = %v, want [1]", wanted)
	}

	wanted = assignDatasets(assignmentInput{
		Datasets:       datasets,
		AllocatedBytes: 20,
		NewProvider:    true,
		ReportedWanted: []int64{2},
		Counts:         map[int64]int{1: 5, 2: 0},
	}, rarestOnlyRandom)
	if !equalIDs(wanted, []int64{1}) {
		t.Fatalf("new provider claimed unavailable wanted = %v, want [1]", wanted)
	}

	wanted = assignDatasets(assignmentInput{
		Datasets:       datasets,
		AllocatedBytes: 10,
		Current:        []assignmentRecord{{DatasetID: 2, AssignedAt: 1}},
	}, func(int) int { panic("random called with no free space") })
	if !equalIDs(wanted, []int64{2}) {
		t.Fatalf("sticky wanted = %v, want [2]", wanted)
	}

	wanted = assignDatasets(assignmentInput{
		Datasets:       datasets,
		AllocatedBytes: 20,
		Current:        []assignmentRecord{{DatasetID: 2, AssignedAt: 1}},
		Counts:         map[int64]int{1: 5, 2: 0},
	}, rarestOnlyRandom)
	if !equalIDs(wanted, []int64{2, 1}) {
		t.Fatalf("sticky wanted with room for both = %v, want [2 1]", wanted)
	}
}

func TestAssignDatasetsTrimsNewestAssignmentsToReducedQuota(t *testing.T) {
	wanted := assignDatasets(assignmentInput{
		Datasets: []assignmentDataset{
			{ID: 1, SizeBytes: 10},
			{ID: 2, SizeBytes: 10},
			{ID: 3, SizeBytes: 10},
		},
		AllocatedBytes: 15,
		Current: []assignmentRecord{
			{DatasetID: 3, AssignedAt: 3},
			{DatasetID: 1, AssignedAt: 1},
			{DatasetID: 2, AssignedAt: 2},
		},
	}, func(int) int { panic("random called with no free space") })
	if !equalIDs(wanted, []int64{1}) {
		t.Fatalf("trimmed wanted = %v, want [1]", wanted)
	}

	wanted = assignDatasets(assignmentInput{
		Datasets: []assignmentDataset{
			{ID: 1, SizeBytes: 10},
			{ID: 2, SizeBytes: 10},
		},
		AllocatedBytes: 10,
		NewProvider:    true,
		ReportedWanted: []int64{99, 2, 1},
	}, func(int) int { panic("random called with no free space") })
	if !equalIDs(wanted, []int64{2}) {
		t.Fatalf("new provider wanted = %v, want [2]", wanted)
	}
}

func metadataBudget(value int64) *int64 {
	return &value
}

func TestAssignDatasetsFitsMetadataBudgetAndKeepsStickyAssignments(t *testing.T) {
	datasets := []assignmentDataset{
		{ID: 1, SizeBytes: 10, MetadataBytes: 40},
		{ID: 2, SizeBytes: 10, MetadataBytes: 40},
		{ID: 3, SizeBytes: 10, MetadataBytes: 40},
	}
	wanted := assignDatasets(assignmentInput{
		Datasets:         datasets,
		AllocatedBytes:   30,
		MetadataBudget:   metadataBudget(100),
		MetadataOverhead: 20,
		Counts:           map[int64]int{1: 0, 2: 5, 3: 10},
	}, rarestOnlyRandom)
	if !equalIDs(wanted, []int64{1, 2}) {
		t.Fatalf("metadata-fitting wanted = %v, want [1 2]", wanted)
	}

	wanted = assignDatasets(assignmentInput{
		Datasets:       datasets,
		AllocatedBytes: 30,
		Current: []assignmentRecord{
			{DatasetID: 1, AssignedAt: 1},
			{DatasetID: 2, AssignedAt: 2},
		},
		MetadataBudget:   metadataBudget(80),
		MetadataOverhead: 20,
	}, rarestOnlyRandom)
	if !equalIDs(wanted, []int64{1}) {
		t.Fatalf("sticky metadata trimmed wanted = %v, want [1]", wanted)
	}
}

func TestAssignDatasetsChargesExistingCachedDatasetMetadata(t *testing.T) {
	datasets := []assignmentDataset{
		{ID: 1, SizeBytes: 10, MetadataBytes: 60, Unavailable: true},
		{ID: 2, SizeBytes: 10, MetadataBytes: 40},
		{ID: 3, SizeBytes: 10, MetadataBytes: 40},
	}
	wanted := assignDatasets(assignmentInput{
		Datasets:         datasets,
		AllocatedBytes:   30,
		MetadataBudget:   metadataBudget(120),
		MetadataOverhead: 10,
		Counts:           map[int64]int{2: 0, 3: 5},
	}, rarestOnlyRandom)
	if !equalIDs(wanted, []int64{2, 3}) {
		t.Fatalf("uncached wanted = %v, want [2 3]", wanted)
	}

	wanted = assignDatasets(assignmentInput{
		Datasets:         datasets,
		AllocatedBytes:   30,
		MetadataBudget:   metadataBudget(120),
		MetadataOverhead: 10,
		CachedDatasetIDs: []int64{1},
		Counts:           map[int64]int{2: 0, 3: 5},
	}, rarestOnlyRandom)
	if !equalIDs(wanted, []int64{2}) {
		t.Fatalf("cached metadata wanted = %v, want [2]", wanted)
	}
}

func TestAssignDatasetsLegacyPollIgnoresMetadataBudget(t *testing.T) {
	wanted := assignDatasets(assignmentInput{
		Datasets: []assignmentDataset{
			{ID: 1, SizeBytes: 10, MetadataBytes: 1000},
			{ID: 2, SizeBytes: 10, MetadataBytes: 1000},
		},
		AllocatedBytes:   20,
		CachedDatasetIDs: []int64{1},
	}, rarestOnlyRandom)
	if len(wanted) != 2 {
		t.Fatalf("legacy wanted = %v, want both datasets", wanted)
	}
}

func BenchmarkAssignDatasetsFullFill10000(b *testing.B) {
	const datasetCount = 10000
	datasets := make([]assignmentDataset, datasetCount)
	counts := make(map[int64]int, datasetCount)
	for index := range datasets {
		id := int64(index + 1)
		datasets[index] = assignmentDataset{ID: id, SizeBytes: 1}
		counts[id] = index % assignmentCountCap
	}
	input := assignmentInput{
		Datasets:       datasets,
		AllocatedBytes: datasetCount,
		Counts:         counts,
	}
	random := func(limit int) int {
		if limit == assignmentRandomDenominator {
			return 1
		}
		return 0
	}
	b.ReportAllocs()
	b.ResetTimer()
	for iteration := 0; iteration < b.N; iteration++ {
		wanted := assignDatasets(input, random)
		if len(wanted) != datasetCount {
			b.Fatalf("wanted %d datasets, want %d", len(wanted), datasetCount)
		}
	}
}
