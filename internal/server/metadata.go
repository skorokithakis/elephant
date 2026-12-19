package server

import "github.com/skorokithakis/elephant/internal/published"

const (
	// The marker and pinned operator key are written by the client and are not visible to the
	// server, so their allowance is a fixed reserve with room for a normal server URL.
	metadataFixedOverheadBytes int64 = 512
	// Atomic metadata replacement keeps the old index and state alongside the new copies until
	// commit, and a new assignment adds its torrent before the old files are removed.
	metadataStagingCopies int64 = 2
)

const stateRootMetadataBytes = int64(len(`{"version":1,"next_mark":18446744073709551615,"datasets":{}}`) + 1)

func datasetMetadataBytes(dataset published.Dataset) int64 {
	return dataset.TorrentSizeBytes + metadataStagingCopies*stateEntryMetadataBytes(dataset.InfoHash, dataset.SizeBytes)
}

func metadataOverheadBytes(snapshot *published.Snapshot, indexCopies int64) int64 {
	indexPeak := indexCopies * int64(len(snapshot.Index()))
	stateRootPeak := metadataStagingCopies * stateRootMetadataBytes
	return metadataFixedOverheadBytes + indexPeak + stateRootPeak
}

func stateEntryMetadataBytes(infoHash string, sizeBytes int64) int64 {
	digits := int64(1)
	for remaining := sizeBytes; remaining >= 10; remaining /= 10 {
		digits++
	}
	keyBytes := int64(len(infoHash)) + int64(len(`"":`))
	sizeField := int64(len(`{"size_bytes":`)) + digits
	markField := sizeField + int64(len(`,"unwanted_mark":18446744073709551615}`))
	wantedField := sizeField + int64(len(`,"wanted":true}`))
	entryBytes := max(markField, wantedField)
	return keyBytes + entryBytes + 1
}
