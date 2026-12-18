package catalogue

import (
	"context"
	"strings"
	"testing"
)

func TestSchemaStoresProviderAssignmentsAndReports(t *testing.T) {
	ctx := context.Background()
	store, err := Open(":memory:")
	if err != nil {
		t.Fatalf("open catalogue: %v", err)
	}
	defer store.Close()

	collection, err := store.EnsureCollection(ctx, "gutenberg")
	if err != nil {
		t.Fatalf("ensure collection: %v", err)
	}
	dataset, err := store.CreateDataset(ctx, DatasetParams{
		CollectionID: collection.ID,
		Sequence:     1,
		InfoHash:     "info-one",
		Files:        []DatasetFile{{Hash: strings.Repeat("a", 64), Size: 10, Paths: []string{"a.txt"}}},
	})
	if err != nil {
		t.Fatalf("create dataset: %v", err)
	}

	tokenHash := strings.Repeat("b", 64)
	result, err := store.database.ExecContext(ctx,
		`INSERT INTO providers (token_hash, address, port, allocated_bytes, last_poll_at, created_at)
		 VALUES (?, ?, ?, ?, ?, ?)`,
		tokenHash, "192.0.2.1", 6881, 1000, 100, 50)
	if err != nil {
		t.Fatalf("insert provider: %v", err)
	}
	providerID, err := result.LastInsertId()
	if err != nil {
		t.Fatalf("read provider id: %v", err)
	}
	if _, err := store.database.ExecContext(ctx,
		`INSERT INTO assignments (provider_id, dataset_id, assigned_at) VALUES (?, ?, ?)`,
		providerID, dataset.ID, 110); err != nil {
		t.Fatalf("insert assignment: %v", err)
	}
	if _, err := store.database.ExecContext(ctx,
		`INSERT INTO provider_datasets
		 (provider_id, dataset_id, downloaded_bytes, wanted, last_copy_test_at, reported_at)
		 VALUES (?, ?, ?, ?, ?, ?)`,
		providerID, dataset.ID, 5, 1, 120, 130); err != nil {
		t.Fatalf("insert reported state: %v", err)
	}
	var downloaded int64
	var wanted int
	var lastCopyTest int64
	err = store.database.QueryRowContext(ctx,
		`SELECT downloaded_bytes, wanted, last_copy_test_at
		 FROM provider_datasets WHERE provider_id = ? AND dataset_id = ?`,
		providerID, dataset.ID).Scan(&downloaded, &wanted, &lastCopyTest)
	if err != nil {
		t.Fatalf("read reported state: %v", err)
	}
	if downloaded != 5 || wanted != 1 || lastCopyTest != 120 {
		t.Fatalf("reported state = downloaded %d wanted %d tested %d", downloaded, wanted, lastCopyTest)
	}

	invalidStatements := []struct {
		name string
		sql  string
		args []any
	}{
		{
			name: "duplicate token hash",
			sql: `INSERT INTO providers (token_hash, address, port, allocated_bytes, last_poll_at, created_at)
			      VALUES (?, '192.0.2.2', 6881, 1000, 100, 50)`,
			args: []any{tokenHash},
		},
		{
			name: "port zero",
			sql: `INSERT INTO providers (token_hash, address, port, allocated_bytes, last_poll_at, created_at)
			      VALUES (?, '192.0.2.2', 0, 1000, 100, 50)`,
			args: []any{strings.Repeat("c", 64)},
		},
		{
			name: "negative allocation",
			sql: `INSERT INTO providers (token_hash, address, port, allocated_bytes, last_poll_at, created_at)
			      VALUES (?, '192.0.2.2', 6881, -1, 100, 50)`,
			args: []any{strings.Repeat("d", 64)},
		},
		{
			name: "assignment for missing provider",
			sql:  `INSERT INTO assignments (provider_id, dataset_id, assigned_at) VALUES (999, ?, 110)`,
			args: []any{dataset.ID},
		},
		{
			name: "report for missing dataset",
			sql: `INSERT INTO provider_datasets
			      (provider_id, dataset_id, downloaded_bytes, wanted, reported_at)
			      VALUES (?, 999, 0, 1, 130)`,
			args: []any{providerID},
		},
		{
			name: "invalid wanted flag",
			sql:  `UPDATE provider_datasets SET wanted = 2 WHERE provider_id = ? AND dataset_id = ?`,
			args: []any{providerID, dataset.ID},
		},
		{
			name: "negative progress",
			sql:  `UPDATE provider_datasets SET downloaded_bytes = -1 WHERE provider_id = ? AND dataset_id = ?`,
			args: []any{providerID, dataset.ID},
		},
	}
	for _, statement := range invalidStatements {
		if _, err := store.database.ExecContext(ctx, statement.sql, statement.args...); err == nil {
			t.Fatalf("%s accepted", statement.name)
		}
	}

	if _, err := store.database.ExecContext(ctx, `DELETE FROM providers WHERE id = ?`, providerID); err != nil {
		t.Fatalf("delete provider: %v", err)
	}
	for _, table := range []string{"assignments", "provider_datasets"} {
		var count int
		err := store.database.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+table).Scan(&count)
		if err != nil {
			t.Fatalf("count %s: %v", table, err)
		}
		if count != 0 {
			t.Fatalf("%s has %d rows after provider deletion, want 0", table, count)
		}
	}
}
