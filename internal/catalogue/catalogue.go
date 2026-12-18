// Package catalogue stores collections, immutable datasets, files, and paths in SQLite.
package catalogue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"sort"
	"sync"

	_ "modernc.org/sqlite"

	"github.com/skorokithakis/elephant/internal/manifest"
)

var ErrNotFound = errors.New("not found")

const schema = `
CREATE TABLE IF NOT EXISTS collections (
	id INTEGER PRIMARY KEY,
	name TEXT NOT NULL UNIQUE CHECK (length(name) > 0)
);

CREATE TABLE IF NOT EXISTS datasets (
	id INTEGER PRIMARY KEY,
	collection_id INTEGER NOT NULL REFERENCES collections(id),
	sequence INTEGER NOT NULL CHECK (sequence > 0),
	name TEXT NOT NULL UNIQUE CHECK (length(name) > 0),
	info_hash TEXT UNIQUE CHECK (info_hash IS NULL OR length(info_hash) > 0),
	size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
	UNIQUE (collection_id, sequence)
);

CREATE TABLE IF NOT EXISTS files (
	hash TEXT PRIMARY KEY CHECK (length(hash) > 0),
	size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0)
);

CREATE TABLE IF NOT EXISTS dataset_files (
	dataset_id INTEGER NOT NULL REFERENCES datasets(id),
	file_hash TEXT NOT NULL REFERENCES files(hash),
	PRIMARY KEY (dataset_id, file_hash)
);

CREATE TABLE IF NOT EXISTS paths (
	dataset_id INTEGER NOT NULL,
	path TEXT NOT NULL CHECK (length(path) > 0),
	file_hash TEXT NOT NULL,
	PRIMARY KEY (dataset_id, path),
	FOREIGN KEY (dataset_id, file_hash)
		REFERENCES dataset_files (dataset_id, file_hash)
);

-- Timestamps are Unix seconds. token_hash stores a SHA-256 digest of the provider's
-- secret token so the database never holds the bearer secret itself.
CREATE TABLE IF NOT EXISTS providers (
	id INTEGER PRIMARY KEY,
	token_hash TEXT NOT NULL UNIQUE CHECK (length(token_hash) > 0),
	address TEXT NOT NULL CHECK (length(address) > 0),
	port INTEGER NOT NULL CHECK (port > 0 AND port <= 65535),
	allocated_bytes INTEGER NOT NULL CHECK (allocated_bytes >= 0),
	last_poll_at INTEGER NOT NULL CHECK (last_poll_at >= 0),
	created_at INTEGER NOT NULL CHECK (created_at >= 0)
);

CREATE TABLE IF NOT EXISTS assignments (
	provider_id INTEGER NOT NULL REFERENCES providers(id) ON DELETE CASCADE,
	dataset_id INTEGER NOT NULL REFERENCES datasets(id),
	assigned_at INTEGER NOT NULL CHECK (assigned_at >= 0),
	PRIMARY KEY (provider_id, dataset_id)
);

CREATE TABLE IF NOT EXISTS provider_datasets (
	provider_id INTEGER NOT NULL REFERENCES providers(id) ON DELETE CASCADE,
	dataset_id INTEGER NOT NULL REFERENCES datasets(id),
	downloaded_bytes INTEGER NOT NULL CHECK (downloaded_bytes >= 0),
	wanted INTEGER NOT NULL CHECK (wanted IN (0, 1)),
	last_copy_test_at INTEGER CHECK (last_copy_test_at IS NULL OR last_copy_test_at >= 0),
	reported_at INTEGER NOT NULL CHECK (reported_at >= 0),
	PRIMARY KEY (provider_id, dataset_id)
);
`

// Collection is a named group of files that the operator preserves.
type Collection struct {
	ID   int64
	Name string
}

// Dataset is a set of files published as one torrent. Its content never changes.
// InfoHash is empty until the torrent has been built.
type Dataset struct {
	ID           int64
	CollectionID int64
	Sequence     int64
	Name         string
	InfoHash     string
	SizeBytes    int64
}

// DatasetFile is one content file in a dataset, with every original path that names it.
type DatasetFile struct {
	Hash  string
	Size  int64
	Paths []string
}

// DatasetName returns the torrent name for a collection and sequence number.
func DatasetName(collectionName string, sequence int64) string {
	return fmt.Sprintf("%s-%06d", collectionName, sequence)
}

// DatasetParams describes a complete dataset to store in one transaction.
type DatasetParams struct {
	CollectionID int64
	Sequence     int64
	InfoHash     string
	Files        []DatasetFile
}

// Path maps one original collection path to its content hash in a dataset.
type Path struct {
	Path string
	Hash string
}

// Catalogue is a SQLite database of collections, datasets, files, and paths.
type Catalogue struct {
	database  *sql.DB
	pollMutex sync.Mutex
}

// Open opens or creates the catalogue at path and applies the schema.
func Open(path string) (*Catalogue, error) {
	dataSource, err := dataSourceName(path)
	if err != nil {
		return nil, err
	}
	database, err := sql.Open("sqlite", dataSource)
	if err != nil {
		return nil, fmt.Errorf("open catalogue: %w", err)
	}
	database.SetMaxOpenConns(1)
	if err := database.Ping(); err != nil {
		database.Close()
		return nil, fmt.Errorf("connect to catalogue: %w", err)
	}
	if _, err := database.Exec(schema); err != nil {
		database.Close()
		return nil, fmt.Errorf("apply catalogue schema: %w", err)
	}
	return &Catalogue{database: database}, nil
}

func dataSourceName(path string) (string, error) {
	if path == ":memory:" {
		return "file::memory:?_txlock=immediate&_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)", nil
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("resolve catalogue path: %w", err)
	}
	uri := url.URL{Scheme: "file", Path: filepath.ToSlash(absolute)}
	query := uri.Query()
	query.Add("_txlock", "immediate")
	query.Add("_pragma", "foreign_keys(1)")
	query.Add("_pragma", "busy_timeout(5000)")
	uri.RawQuery = query.Encode()
	return uri.String(), nil
}

// Close closes the database.
func (c *Catalogue) Close() error {
	return c.database.Close()
}

// EnsureCollection returns the named collection, creating it when absent.
func (c *Catalogue) EnsureCollection(ctx context.Context, name string) (Collection, error) {
	if name == "" {
		return Collection{}, errors.New("collection name is empty")
	}
	_, err := c.database.ExecContext(ctx,
		`INSERT INTO collections (name) VALUES (?) ON CONFLICT (name) DO NOTHING`, name)
	if err != nil {
		return Collection{}, fmt.Errorf("insert collection: %w", err)
	}
	var collection Collection
	err = c.database.QueryRowContext(ctx,
		`SELECT id, name FROM collections WHERE name = ?`, name).Scan(&collection.ID, &collection.Name)
	if err != nil {
		return Collection{}, fmt.Errorf("read collection: %w", err)
	}
	return collection, nil
}

// NextDatasetSequence returns the next sequence number for a collection.
func (c *Catalogue) NextDatasetSequence(ctx context.Context, collectionID int64) (int64, error) {
	var exists int
	err := c.database.QueryRowContext(ctx,
		`SELECT 1 FROM collections WHERE id = ?`, collectionID).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, fmt.Errorf("collection %d: %w", collectionID, ErrNotFound)
	}
	if err != nil {
		return 0, fmt.Errorf("check collection: %w", err)
	}
	var sequence int64
	err = c.database.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(sequence), 0) + 1 FROM datasets WHERE collection_id = ?`,
		collectionID).Scan(&sequence)
	if err != nil {
		return 0, fmt.Errorf("read next dataset sequence: %w", err)
	}
	return sequence, nil
}

// CreateDataset stores a complete dataset, its files, and its paths in one transaction.
func (c *Catalogue) CreateDataset(ctx context.Context, params DatasetParams) (Dataset, error) {
	files, sizeBytes, err := validateDataset(params)
	if err != nil {
		return Dataset{}, err
	}

	transaction, err := c.database.BeginTx(ctx, nil)
	if err != nil {
		return Dataset{}, fmt.Errorf("begin dataset transaction: %w", err)
	}
	defer transaction.Rollback()

	var collectionName string
	err = transaction.QueryRowContext(ctx,
		`SELECT name FROM collections WHERE id = ?`, params.CollectionID).Scan(&collectionName)
	if errors.Is(err, sql.ErrNoRows) {
		return Dataset{}, fmt.Errorf("collection %d: %w", params.CollectionID, ErrNotFound)
	}
	if err != nil {
		return Dataset{}, fmt.Errorf("read collection: %w", err)
	}

	rows, err := transaction.QueryContext(ctx,
		`SELECT p.path
		 FROM paths p
		 JOIN datasets d ON d.id = p.dataset_id
		 WHERE d.collection_id = ?`,
		params.CollectionID)
	if err != nil {
		return Dataset{}, fmt.Errorf("query collection paths: %w", err)
	}
	var existingPaths []string
	for rows.Next() {
		var path string
		if err := rows.Scan(&path); err != nil {
			rows.Close()
			return Dataset{}, fmt.Errorf("scan collection path: %w", err)
		}
		existingPaths = append(existingPaths, path)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return Dataset{}, fmt.Errorf("read collection paths: %w", err)
	}
	if err := rows.Close(); err != nil {
		return Dataset{}, fmt.Errorf("close collection paths: %w", err)
	}
	var incomingPaths []string
	for _, file := range files {
		incomingPaths = append(incomingPaths, file.Paths...)
	}
	if err := validatePathConflicts(incomingPaths, existingPaths); err != nil {
		return Dataset{}, err
	}

	name := DatasetName(collectionName, params.Sequence)
	var infoHash any
	if params.InfoHash != "" {
		infoHash = params.InfoHash
	}
	result, err := transaction.ExecContext(ctx,
		`INSERT INTO datasets (collection_id, sequence, name, info_hash, size_bytes) VALUES (?, ?, ?, ?, ?)`,
		params.CollectionID, params.Sequence, name, infoHash, sizeBytes)
	if err != nil {
		return Dataset{}, fmt.Errorf("insert dataset: %w", err)
	}
	datasetID, err := result.LastInsertId()
	if err != nil {
		return Dataset{}, fmt.Errorf("read dataset id: %w", err)
	}

	for _, file := range files {
		if err := storeFile(ctx, transaction, file); err != nil {
			return Dataset{}, err
		}
		if _, err := transaction.ExecContext(ctx,
			`INSERT INTO dataset_files (dataset_id, file_hash) VALUES (?, ?)`,
			datasetID, file.Hash); err != nil {
			return Dataset{}, fmt.Errorf("insert dataset file: %w", err)
		}
		for _, path := range file.Paths {
			if _, err := transaction.ExecContext(ctx,
				`INSERT INTO paths (dataset_id, path, file_hash) VALUES (?, ?, ?)`,
				datasetID, path, file.Hash); err != nil {
				return Dataset{}, fmt.Errorf("insert path: %w", err)
			}
		}
	}

	if err := transaction.Commit(); err != nil {
		return Dataset{}, fmt.Errorf("commit dataset: %w", err)
	}
	return Dataset{
		ID:           datasetID,
		CollectionID: params.CollectionID,
		Sequence:     params.Sequence,
		Name:         name,
		InfoHash:     params.InfoHash,
		SizeBytes:    sizeBytes,
	}, nil
}

func validateDataset(params DatasetParams) ([]DatasetFile, int64, error) {
	if params.CollectionID <= 0 {
		return nil, 0, errors.New("collection id must be positive")
	}
	if params.Sequence <= 0 {
		return nil, 0, errors.New("dataset sequence must be positive")
	}
	if len(params.Files) == 0 {
		return nil, 0, errors.New("dataset has no files")
	}
	files := make([]DatasetFile, len(params.Files))
	seenHashes := make(map[string]struct{}, len(params.Files))
	var allPaths []string
	var sizeBytes int64
	for index, input := range params.Files {
		if input.Hash == "" {
			return nil, 0, fmt.Errorf("file %d has an empty hash", index)
		}
		if input.Size < 0 {
			return nil, 0, fmt.Errorf("file %s has negative size", input.Hash)
		}
		if len(input.Paths) == 0 {
			return nil, 0, fmt.Errorf("file %s has no paths", input.Hash)
		}
		if _, duplicate := seenHashes[input.Hash]; duplicate {
			return nil, 0, fmt.Errorf("file %s appears twice", input.Hash)
		}
		seenHashes[input.Hash] = struct{}{}
		paths := make([]string, len(input.Paths))
		sizeBytes += input.Size
		for pathIndex, path := range input.Paths {
			if path == "" {
				return nil, 0, fmt.Errorf("file %s has an empty path", input.Hash)
			}
			allPaths = append(allPaths, path)
			sizeBytes += int64(len(manifest.Line(input.Hash, path)))
			paths[pathIndex] = path
		}
		sort.Strings(paths)
		files[index] = DatasetFile{Hash: input.Hash, Size: input.Size, Paths: paths}
	}
	if err := validatePathConflicts(allPaths, nil); err != nil {
		return nil, 0, err
	}
	sort.Slice(files, func(left, right int) bool {
		return files[left].Hash < files[right].Hash
	})
	return files, sizeBytes, nil
}

func validatePathConflicts(paths []string, existingPaths []string) error {
	newFiles := make(map[string]struct{}, len(paths))
	newDirectories := make(map[string]struct{})
	for _, path := range paths {
		if _, duplicate := newFiles[path]; duplicate {
			return fmt.Errorf("path %q appears twice", path)
		}
		newFiles[path] = struct{}{}
		for _, ancestor := range pathAncestors(path) {
			newDirectories[ancestor] = struct{}{}
		}
	}
	existingFiles := make(map[string]struct{}, len(existingPaths))
	existingDirectories := make(map[string]struct{})
	for _, path := range existingPaths {
		existingFiles[path] = struct{}{}
		for _, ancestor := range pathAncestors(path) {
			existingDirectories[ancestor] = struct{}{}
		}
	}
	for _, path := range paths {
		if _, found := existingFiles[path]; found {
			return fmt.Errorf("path %q already exists in the collection", path)
		}
		for _, ancestor := range pathAncestors(path) {
			if _, found := existingFiles[ancestor]; found {
				return fmt.Errorf("path %q conflicts with existing path %q", path, ancestor)
			}
			if _, found := newFiles[ancestor]; found {
				return fmt.Errorf("path %q conflicts with path %q", path, ancestor)
			}
		}
		if _, found := existingDirectories[path]; found {
			return fmt.Errorf("path %q conflicts with an existing subpath", path)
		}
		if _, found := newDirectories[path]; found {
			return fmt.Errorf("path %q conflicts with a subpath", path)
		}
	}
	return nil
}

func pathAncestors(path string) []string {
	var ancestors []string
	for index := 1; index < len(path); index++ {
		if path[index] == '/' {
			ancestors = append(ancestors, path[:index])
		}
	}
	return ancestors
}

func storeFile(ctx context.Context, transaction *sql.Tx, file DatasetFile) error {
	var storedSize int64
	err := transaction.QueryRowContext(ctx,
		`SELECT size_bytes FROM files WHERE hash = ?`, file.Hash).Scan(&storedSize)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		if _, err := transaction.ExecContext(ctx,
			`INSERT INTO files (hash, size_bytes) VALUES (?, ?)`, file.Hash, file.Size); err != nil {
			return fmt.Errorf("insert file %s: %w", file.Hash, err)
		}
		return nil
	case err != nil:
		return fmt.Errorf("read file %s: %w", file.Hash, err)
	case storedSize != file.Size:
		return fmt.Errorf("file %s: size %d conflicts with stored size %d", file.Hash, file.Size, storedSize)
	default:
		return nil
	}
}

func scanDataset(row interface{ Scan(...any) error }) (Dataset, error) {
	var dataset Dataset
	var infoHash sql.NullString
	err := row.Scan(&dataset.ID, &dataset.CollectionID, &dataset.Sequence,
		&dataset.Name, &infoHash, &dataset.SizeBytes)
	if errors.Is(err, sql.ErrNoRows) {
		return Dataset{}, ErrNotFound
	}
	if err != nil {
		return Dataset{}, err
	}
	dataset.InfoHash = infoHash.String
	return dataset, nil
}

// ActiveDatasets returns published datasets, ordered by info hash.
func (c *Catalogue) ActiveDatasets(ctx context.Context) ([]Dataset, error) {
	rows, err := c.database.QueryContext(ctx,
		`SELECT id, collection_id, sequence, name, info_hash, size_bytes
		 FROM datasets
		 WHERE info_hash IS NOT NULL
		 ORDER BY info_hash`)
	if err != nil {
		return nil, fmt.Errorf("query active datasets: %w", err)
	}
	defer rows.Close()

	var datasets []Dataset
	for rows.Next() {
		dataset, err := scanDataset(rows)
		if err != nil {
			return nil, fmt.Errorf("scan active dataset: %w", err)
		}
		datasets = append(datasets, dataset)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read active datasets: %w", err)
	}
	return datasets, nil
}

// DatasetWithFile returns the first dataset that holds a file with the given hash.
func (c *Catalogue) DatasetWithFile(ctx context.Context, hash string) (Dataset, error) {
	row := c.database.QueryRowContext(ctx,
		`SELECT d.id, d.collection_id, d.sequence, d.name, d.info_hash, d.size_bytes
		 FROM datasets d
		 JOIN dataset_files df ON df.dataset_id = d.id
		 WHERE df.file_hash = ?
		 ORDER BY d.id
		 LIMIT 1`,
		hash)
	dataset, err := scanDataset(row)
	if errors.Is(err, ErrNotFound) {
		return Dataset{}, fmt.Errorf("file %s: %w", hash, ErrNotFound)
	}
	if err != nil {
		return Dataset{}, fmt.Errorf("read dataset for file: %w", err)
	}
	return dataset, nil
}

// CollectionPaths returns every path recorded by a collection's datasets.
func (c *Catalogue) CollectionPaths(ctx context.Context, collectionID int64) ([]Path, error) {
	rows, err := c.database.QueryContext(ctx,
		`SELECT p.path, p.file_hash
		 FROM paths p
		 JOIN datasets d ON d.id = p.dataset_id
		 WHERE d.collection_id = ?
		 ORDER BY d.sequence, p.path`,
		collectionID)
	if err != nil {
		return nil, fmt.Errorf("query collection paths: %w", err)
	}
	defer rows.Close()

	var paths []Path
	for rows.Next() {
		var path Path
		if err := rows.Scan(&path.Path, &path.Hash); err != nil {
			return nil, fmt.Errorf("scan collection path: %w", err)
		}
		paths = append(paths, path)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read collection paths: %w", err)
	}
	return paths, nil
}
