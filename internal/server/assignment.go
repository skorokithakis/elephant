package server

import (
	"cmp"
	"slices"
	"sort"
)

const (
	// The cap keeps mass false reports from pushing a dataset permanently to the back of the fill queue.
	assignmentCountCap = 20
	// One pick in ten ignores counts so capped datasets still gain copies when every count reaches the cap.
	assignmentRandomDenominator = 10
)

type assignmentDataset struct {
	ID            int64
	SizeBytes     int64
	MetadataBytes int64
	Unavailable   bool
}

type assignmentRecord struct {
	DatasetID  int64
	AssignedAt int64
}

type assignmentInput struct {
	Datasets         []assignmentDataset
	AllocatedBytes   int64
	Current          []assignmentRecord
	NewProvider      bool
	ReportedWanted   []int64
	Counts           map[int64]int
	MetadataBudget   *int64
	MetadataOverhead int64
	CachedDatasetIDs []int64
}

type assignmentCandidate struct {
	datasetIndex int
	count        int
}

func assignDatasets(input assignmentInput, randomIndex func(int) int) []int64 {
	picked := make([]bool, len(input.Datasets))
	var datasetIndexByID map[int64]int
	if len(input.Current) > 0 || len(input.ReportedWanted) > 0 || len(input.CachedDatasetIDs) > 0 {
		datasetIndexByID = make(map[int64]int, len(input.Datasets))
		for index, dataset := range input.Datasets {
			datasetIndexByID[dataset.ID] = index
		}
	}
	metadataBudgeted := input.MetadataBudget != nil
	var metadataCharged []bool
	remainingMetadata := int64(0)
	if metadataBudgeted {
		metadataCharged = make([]bool, len(input.Datasets))
		remainingMetadata = *input.MetadataBudget
		if input.MetadataOverhead > remainingMetadata {
			remainingMetadata = -1
		} else {
			remainingMetadata -= input.MetadataOverhead
		}
		for _, datasetID := range input.CachedDatasetIDs {
			index, active := datasetIndexByID[datasetID]
			if !active || metadataCharged[index] {
				continue
			}
			cost := input.Datasets[index].MetadataBytes
			if remainingMetadata >= 0 {
				if cost > remainingMetadata {
					remainingMetadata = -1
				} else {
					remainingMetadata -= cost
				}
			}
			metadataCharged[index] = true
		}
	}
	fitsMetadata := func(index int) bool {
		if !metadataBudgeted || metadataCharged[index] {
			return true
		}
		return input.Datasets[index].MetadataBytes <= remainingMetadata
	}
	chargeMetadata := func(index int) {
		if !metadataBudgeted || metadataCharged[index] {
			return
		}
		remainingMetadata -= input.Datasets[index].MetadataBytes
		metadataCharged[index] = true
	}

	wanted := make([]int64, 0, len(input.Datasets))
	var totalBytes int64
	addExisting := func(datasetID int64, allowUnavailable bool) {
		index, active := datasetIndexByID[datasetID]
		if !active || picked[index] {
			return
		}
		dataset := input.Datasets[index]
		if dataset.Unavailable && !allowUnavailable {
			return
		}
		if dataset.SizeBytes > input.AllocatedBytes-totalBytes {
			return
		}
		if !fitsMetadata(index) {
			return
		}
		picked[index] = true
		wanted = append(wanted, dataset.ID)
		totalBytes += dataset.SizeBytes
		chargeMetadata(index)
	}
	if input.NewProvider {
		for _, datasetID := range input.ReportedWanted {
			addExisting(datasetID, false)
		}
	} else {
		ordered := append([]assignmentRecord(nil), input.Current...)
		sort.SliceStable(ordered, func(left, right int) bool {
			if ordered[left].AssignedAt != ordered[right].AssignedAt {
				return ordered[left].AssignedAt < ordered[right].AssignedAt
			}
			return ordered[left].DatasetID < ordered[right].DatasetID
		})
		for _, assignment := range ordered {
			addExisting(assignment.DatasetID, true)
		}
	}

	remaining := input.AllocatedBytes - totalBytes
	rarityOrder := make([]assignmentCandidate, 0, len(input.Datasets))
	for index, dataset := range input.Datasets {
		if picked[index] || dataset.Unavailable || dataset.SizeBytes > remaining || !fitsMetadata(index) {
			continue
		}
		rarityOrder = append(rarityOrder, assignmentCandidate{
			datasetIndex: index,
			count:        cappedAssignmentCount(input.Counts[dataset.ID]),
		})
	}
	shuffle := func(order []assignmentCandidate) {
		for index := len(order) - 1; index > 0; index-- {
			swapIndex := randomIndex(index + 1)
			order[index], order[swapIndex] = order[swapIndex], order[index]
		}
	}
	// Rarity ties and the 1-in-10 random picks each need their own uniform order.
	randomOrder := append([]assignmentCandidate(nil), rarityOrder...)
	shuffle(rarityOrder)
	slices.SortStableFunc(rarityOrder, func(left, right assignmentCandidate) int {
		return cmp.Compare(left.count, right.count)
	})
	shuffle(randomOrder)

	randomPosition := 0
	rarityPosition := 0
	advance := func(order []assignmentCandidate, position int) int {
		for position < len(order) {
			candidate := order[position]
			if picked[candidate.datasetIndex] || input.Datasets[candidate.datasetIndex].SizeBytes > remaining ||
				!fitsMetadata(candidate.datasetIndex) {
				position++
				continue
			}
			break
		}
		return position
	}
	for {
		randomPosition = advance(randomOrder, randomPosition)
		rarityPosition = advance(rarityOrder, rarityPosition)
		if randomPosition >= len(randomOrder) && rarityPosition >= len(rarityOrder) {
			break
		}
		var chosen assignmentCandidate
		if randomIndex(assignmentRandomDenominator) == 0 {
			chosen = randomOrder[randomPosition]
			randomPosition++
		} else {
			chosen = rarityOrder[rarityPosition]
			rarityPosition++
		}
		dataset := input.Datasets[chosen.datasetIndex]
		picked[chosen.datasetIndex] = true
		wanted = append(wanted, dataset.ID)
		remaining -= dataset.SizeBytes
		chargeMetadata(chosen.datasetIndex)
	}
	return wanted
}

func cappedAssignmentCount(count int) int {
	if count > assignmentCountCap {
		return assignmentCountCap
	}
	if count < 0 {
		return 0
	}
	return count
}
