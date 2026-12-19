package catalogue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// ProviderDatasetReport is one dataset in a provider's full-state poll report.
type ProviderDatasetReport struct {
	DatasetID       int64
	DownloadedBytes int64
	Wanted          bool
}

// ProviderPollParams describes a provider poll to record.
type ProviderPollParams struct {
	TokenHash      string
	Address        string
	Port           int
	AllocatedBytes int64
	MetadataBytes  *int64
	Now            int64
	LiveSince      int64
	Report         []ProviderDatasetReport
}

// ProviderAssignment is one dataset the server currently wants a provider to hold.
type ProviderAssignment struct {
	DatasetID  int64
	AssignedAt int64
}

// ProviderPollState is the persisted state an assignment decision runs against.
type ProviderPollState struct {
	ProviderID         int64
	Created            bool
	AllocatedBytes     int64
	MetadataBytes      *int64
	CurrentAssignments []ProviderAssignment
	ReportedWanted     []int64
	AssignmentCounts   map[int64]int
}

// ProviderPollDecision returns the complete wanted dataset IDs for the provider.
type ProviderPollDecision func(ProviderPollState) ([]int64, error)

// ProcessPoll records a provider poll and replaces its wanted list under one serialized transaction.
// The poll mutex holds the transaction open across the decision so concurrent polls cannot read stale counts.
func (c *Catalogue) ProcessPoll(ctx context.Context, params ProviderPollParams, decide ProviderPollDecision) ([]int64, error) {
	if err := validateProviderPoll(params, decide); err != nil {
		return nil, err
	}
	c.pollMutex.Lock()
	defer c.pollMutex.Unlock()

	transaction, err := c.database.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin poll transaction: %w", err)
	}
	defer transaction.Rollback()

	providerID, created, err := upsertProvider(ctx, transaction, params)
	if err != nil {
		return nil, err
	}
	reportedWanted, err := replaceProviderReports(ctx, transaction, providerID, params)
	if err != nil {
		return nil, err
	}
	currentAssignments, err := providerAssignments(ctx, transaction, providerID)
	if err != nil {
		return nil, err
	}
	counts, err := liveAssignmentCounts(ctx, transaction, params.LiveSince)
	if err != nil {
		return nil, err
	}
	var metadataBytes *int64
	if params.MetadataBytes != nil {
		value := *params.MetadataBytes
		metadataBytes = &value
	}
	newWanted, err := decide(ProviderPollState{
		ProviderID:         providerID,
		Created:            created,
		AllocatedBytes:     params.AllocatedBytes,
		MetadataBytes:      metadataBytes,
		CurrentAssignments: currentAssignments,
		ReportedWanted:     reportedWanted,
		AssignmentCounts:   counts,
	})
	if err != nil {
		return nil, fmt.Errorf("decide provider assignments: %w", err)
	}
	if err := replaceAssignments(ctx, transaction, providerID, currentAssignments, newWanted, params.Now); err != nil {
		return nil, err
	}
	if err := transaction.Commit(); err != nil {
		return nil, fmt.Errorf("commit poll: %w", err)
	}
	result := make([]int64, len(newWanted))
	copy(result, newWanted)
	return result, nil
}

func validateProviderPoll(params ProviderPollParams, decide ProviderPollDecision) error {
	if params.TokenHash == "" {
		return errors.New("token hash is empty")
	}
	if params.Address == "" {
		return errors.New("provider address is empty")
	}
	if params.Port <= 0 || params.Port > 65535 {
		return fmt.Errorf("provider port %d is out of range", params.Port)
	}
	if params.AllocatedBytes < 0 {
		return errors.New("provider allocation is negative")
	}
	if params.MetadataBytes != nil && *params.MetadataBytes < 0 {
		return errors.New("provider metadata space is negative")
	}
	if params.Now < 0 {
		return errors.New("poll time is negative")
	}
	if decide == nil {
		return errors.New("poll decision is nil")
	}
	seen := make(map[int64]struct{}, len(params.Report))
	for _, report := range params.Report {
		if report.DatasetID <= 0 {
			return fmt.Errorf("reported dataset id %d is not positive", report.DatasetID)
		}
		if report.DownloadedBytes < 0 {
			return fmt.Errorf("reported progress for dataset %d is negative", report.DatasetID)
		}
		if _, duplicate := seen[report.DatasetID]; duplicate {
			return fmt.Errorf("dataset %d is reported twice", report.DatasetID)
		}
		seen[report.DatasetID] = struct{}{}
	}
	return nil
}

func upsertProvider(ctx context.Context, transaction *sql.Tx, params ProviderPollParams) (int64, bool, error) {
	var providerID int64
	err := transaction.QueryRowContext(ctx,
		`SELECT id FROM providers WHERE token_hash = ?`, params.TokenHash).Scan(&providerID)
	if errors.Is(err, sql.ErrNoRows) {
		result, insertErr := transaction.ExecContext(ctx,
			`INSERT INTO providers (token_hash, address, port, allocated_bytes, last_poll_at, created_at)
			 VALUES (?, ?, ?, ?, ?, ?)`,
			params.TokenHash, params.Address, params.Port, params.AllocatedBytes, params.Now, params.Now)
		if insertErr != nil {
			return 0, false, fmt.Errorf("insert provider: %w", insertErr)
		}
		providerID, insertErr = result.LastInsertId()
		if insertErr != nil {
			return 0, false, fmt.Errorf("read provider id: %w", insertErr)
		}
		return providerID, true, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("read provider: %w", err)
	}
	if _, err := transaction.ExecContext(ctx,
		`UPDATE providers SET address = ?, port = ?, allocated_bytes = ?, last_poll_at = ? WHERE id = ?`,
		params.Address, params.Port, params.AllocatedBytes, params.Now, providerID); err != nil {
		return 0, false, fmt.Errorf("update provider: %w", err)
	}
	return providerID, false, nil
}

func replaceProviderReports(ctx context.Context, transaction *sql.Tx, providerID int64, params ProviderPollParams) ([]int64, error) {
	rows, err := transaction.QueryContext(ctx,
		`SELECT dataset_id, last_copy_test_at FROM provider_datasets WHERE provider_id = ?`, providerID)
	if err != nil {
		return nil, fmt.Errorf("read provider reports: %w", err)
	}
	lastCopyTests := make(map[int64]sql.NullInt64)
	for rows.Next() {
		var datasetID int64
		var lastCopyTest sql.NullInt64
		if err := rows.Scan(&datasetID, &lastCopyTest); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan provider report: %w", err)
		}
		lastCopyTests[datasetID] = lastCopyTest
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("read provider reports: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("close provider reports: %w", err)
	}
	if _, err := transaction.ExecContext(ctx,
		`DELETE FROM provider_datasets WHERE provider_id = ?`, providerID); err != nil {
		return nil, fmt.Errorf("clear provider reports: %w", err)
	}
	var reportedWanted []int64
	for _, report := range params.Report {
		var lastCopyTest any
		if stored, found := lastCopyTests[report.DatasetID]; found && stored.Valid {
			lastCopyTest = stored.Int64
		}
		wanted := 0
		if report.Wanted {
			wanted = 1
			reportedWanted = append(reportedWanted, report.DatasetID)
		}
		if _, err := transaction.ExecContext(ctx,
			`INSERT INTO provider_datasets
			 (provider_id, dataset_id, downloaded_bytes, wanted, last_copy_test_at, reported_at)
			 VALUES (?, ?, ?, ?, ?, ?)`,
			providerID, report.DatasetID, report.DownloadedBytes, wanted, lastCopyTest, params.Now); err != nil {
			return nil, fmt.Errorf("store provider report for dataset %d: %w", report.DatasetID, err)
		}
	}
	return reportedWanted, nil
}

func providerAssignments(ctx context.Context, transaction *sql.Tx, providerID int64) ([]ProviderAssignment, error) {
	rows, err := transaction.QueryContext(ctx,
		`SELECT dataset_id, assigned_at FROM assignments
		 WHERE provider_id = ?
		 ORDER BY assigned_at, dataset_id`, providerID)
	if err != nil {
		return nil, fmt.Errorf("read provider assignments: %w", err)
	}
	defer rows.Close()
	var assignments []ProviderAssignment
	for rows.Next() {
		var assignment ProviderAssignment
		if err := rows.Scan(&assignment.DatasetID, &assignment.AssignedAt); err != nil {
			return nil, fmt.Errorf("scan provider assignment: %w", err)
		}
		assignments = append(assignments, assignment)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read provider assignments: %w", err)
	}
	return assignments, nil
}

func liveAssignmentCounts(ctx context.Context, transaction *sql.Tx, liveSince int64) (map[int64]int, error) {
	rows, err := transaction.QueryContext(ctx,
		`SELECT a.dataset_id, COUNT(*)
		 FROM assignments a
		 JOIN providers p ON p.id = a.provider_id
		 WHERE p.last_poll_at >= ?
		 GROUP BY a.dataset_id`, liveSince)
	if err != nil {
		return nil, fmt.Errorf("count live assignments: %w", err)
	}
	defer rows.Close()
	counts := make(map[int64]int)
	for rows.Next() {
		var datasetID int64
		var count int64
		if err := rows.Scan(&datasetID, &count); err != nil {
			return nil, fmt.Errorf("scan live assignment count: %w", err)
		}
		counts[datasetID] = int(count)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("count live assignments: %w", err)
	}
	return counts, nil
}

func replaceAssignments(ctx context.Context, transaction *sql.Tx, providerID int64, current []ProviderAssignment, wanted []int64, now int64) error {
	wantedSet := make(map[int64]struct{}, len(wanted))
	for _, datasetID := range wanted {
		if datasetID <= 0 {
			return fmt.Errorf("wanted dataset id %d is not positive", datasetID)
		}
		if _, duplicate := wantedSet[datasetID]; duplicate {
			return fmt.Errorf("wanted dataset %d appears twice", datasetID)
		}
		wantedSet[datasetID] = struct{}{}
	}
	existing := make(map[int64]struct{}, len(current))
	for _, assignment := range current {
		existing[assignment.DatasetID] = struct{}{}
		if _, keep := wantedSet[assignment.DatasetID]; keep {
			continue
		}
		if _, err := transaction.ExecContext(ctx,
			`DELETE FROM assignments WHERE provider_id = ? AND dataset_id = ?`,
			providerID, assignment.DatasetID); err != nil {
			return fmt.Errorf("remove assignment for dataset %d: %w", assignment.DatasetID, err)
		}
	}
	for _, datasetID := range wanted {
		if _, present := existing[datasetID]; present {
			continue
		}
		if _, err := transaction.ExecContext(ctx,
			`INSERT INTO assignments (provider_id, dataset_id, assigned_at) VALUES (?, ?, ?)`,
			providerID, datasetID, now); err != nil {
			return fmt.Errorf("insert assignment for dataset %d: %w", datasetID, err)
		}
	}
	return nil
}
