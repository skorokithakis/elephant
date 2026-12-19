package server

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	mathrand "math/rand/v2"
	"mime"
	"net"
	"net/http"
	"sort"
	"time"
	"unicode/utf8"

	"github.com/skorokithakis/elephant/internal/catalogue"
	"github.com/skorokithakis/elephant/internal/operator"
	"github.com/skorokithakis/elephant/internal/published"
)

const (
	maxPollRequestBytes = 4 << 20
	maxPollTokenBytes   = 512
	pollLivenessSeconds = 24 * 60 * 60
)

type pollRequest struct {
	Token          *string                `json:"token"`
	AllocatedBytes *int64                 `json:"allocated_bytes"`
	MetadataBytes  json.RawMessage        `json:"metadata_bytes"`
	IndexHash      json.RawMessage        `json:"index_hash"`
	Port           *int                   `json:"port"`
	Datasets       *[]pollReportedDataset `json:"datasets"`
}

type pollReportedDataset struct {
	InfoHash        *string `json:"info_hash"`
	DownloadedBytes *int64  `json:"downloaded_bytes"`
	Wanted          *bool   `json:"wanted"`
}

type deletionOrder struct {
	InfoHash  string `json:"info_hash"`
	Signature string `json:"signature"`
}

type pollResponse struct {
	Wanted              []string        `json:"wanted"`
	PollIntervalSeconds int64           `json:"poll_interval_seconds"`
	PublicKey           string          `json:"public_key"`
	IndexHash           string          `json:"index_hash"`
	DeletionOrders      []deletionOrder `json:"deletion_orders"`
}

type validatedPollRequest struct {
	Token          string
	AllocatedBytes int64
	MetadataBytes  *int64
	IndexHash      *string
	Port           int
	Report         []catalogue.ProviderDatasetReport
	ReportedWanted []int64
}

type pollHTTPError struct {
	status  int
	message string
}

func (s *Server) handlePoll(writer http.ResponseWriter, request *http.Request) {
	mediaType, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		http.Error(writer, "content type must be application/json", http.StatusUnsupportedMediaType)
		return
	}
	payload, err := decodePollRequest(writer, request)
	if err != nil {
		var maxBytesError *http.MaxBytesError
		if errors.As(err, &maxBytesError) {
			http.Error(writer, "poll request too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(writer, "invalid poll request", http.StatusBadRequest)
		return
	}
	response, responseErr := s.processPoll(request, payload)
	if responseErr != nil {
		http.Error(writer, responseErr.message, responseErr.status)
		return
	}
	encoded, err := json.Marshal(response)
	if err != nil {
		http.Error(writer, "poll response unavailable", http.StatusInternalServerError)
		return
	}
	writer.Header().Set("Cache-Control", "no-store")
	writer.Header().Set("Content-Type", "application/json")
	writer.Write(encoded)
}

func (s *Server) processPoll(request *http.Request, payload pollRequest) (pollResponse, *pollHTTPError) {
	s.stateMutex.RLock()
	defer s.stateMutex.RUnlock()
	snapshot := s.published.Snapshot()
	validated, err := validatePollRequest(payload, snapshot)
	if err != nil {
		return pollResponse{}, &pollHTTPError{status: http.StatusBadRequest, message: "invalid poll request"}
	}
	address, err := requestAddress(request)
	if err != nil {
		return pollResponse{}, &pollHTTPError{status: http.StatusBadRequest, message: "invalid request address"}
	}

	now := time.Now().UTC().Unix()
	assignments := assignmentDatasetsFromSnapshot(snapshot, s.seeder.FailedInfoHashes())
	randomIntN := s.options.RandomIntN
	if randomIntN == nil {
		randomIntN = mathrand.IntN
	}
	tokenHash := sha256.Sum256([]byte(validated.Token))
	tokenHashText := hex.EncodeToString(tokenHash[:])
	indexHash := snapshot.IndexHash()
	indexCopies := metadataStagingCopies
	if validated.MetadataBytes != nil && validated.IndexHash != nil && *validated.IndexHash == indexHash {
		indexCopies = 1
	}
	if s.beforePollTransaction != nil {
		s.beforePollTransaction()
	}
	cachedDatasetIDs := make([]int64, len(validated.Report))
	for index, report := range validated.Report {
		cachedDatasetIDs[index] = report.DatasetID
	}
	wantedIDs, err := s.catalogue.ProcessPoll(request.Context(), catalogue.ProviderPollParams{
		TokenHash:      tokenHashText,
		Address:        address,
		Port:           validated.Port,
		AllocatedBytes: validated.AllocatedBytes,
		MetadataBytes:  validated.MetadataBytes,
		Now:            now,
		LiveSince:      now - pollLivenessSeconds,
		Report:         validated.Report,
	}, func(state catalogue.ProviderPollState) ([]int64, error) {
		current := make([]assignmentRecord, len(state.CurrentAssignments))
		for index, assignment := range state.CurrentAssignments {
			current[index] = assignmentRecord{
				DatasetID:  assignment.DatasetID,
				AssignedAt: assignment.AssignedAt,
			}
		}
		return assignDatasets(assignmentInput{
			Datasets:         assignments,
			AllocatedBytes:   state.AllocatedBytes,
			Current:          current,
			NewProvider:      state.Created,
			ReportedWanted:   state.ReportedWanted,
			Counts:           state.AssignmentCounts,
			MetadataBudget:   state.MetadataBytes,
			MetadataOverhead: metadataOverheadBytes(snapshot, indexCopies),
			CachedDatasetIDs: cachedDatasetIDs,
		}, randomIntN), nil
	})
	if err != nil {
		return pollResponse{}, &pollHTTPError{status: http.StatusInternalServerError, message: "poll failed"}
	}

	wantedByID := make(map[int64]string, len(snapshot.Datasets()))
	for _, dataset := range snapshot.Datasets() {
		wantedByID[dataset.ID] = dataset.InfoHash
	}
	wanted := make([]string, 0, len(wantedIDs))
	for _, datasetID := range wantedIDs {
		infoHash, active := wantedByID[datasetID]
		if active {
			wanted = append(wanted, infoHash)
		}
	}
	sort.Strings(wanted)
	return pollResponse{
		Wanted:              wanted,
		PollIntervalSeconds: pollIntervalSeconds(s.options.PollInterval),
		PublicKey:           operator.EncodePublicKey(s.options.PublicKey),
		IndexHash:           snapshot.IndexHash(),
		DeletionOrders:      make([]deletionOrder, 0),
	}, nil
}

func decodePollRequest(writer http.ResponseWriter, request *http.Request) (pollRequest, error) {
	var payload pollRequest
	decoder := json.NewDecoder(http.MaxBytesReader(writer, request.Body, maxPollRequestBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&payload); err != nil {
		return pollRequest{}, err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			return pollRequest{}, errors.New("poll request has trailing data")
		}
		return pollRequest{}, err
	}
	return payload, nil
}

func validatePollRequest(payload pollRequest, snapshot *published.Snapshot) (validatedPollRequest, error) {
	if payload.Token == nil || payload.AllocatedBytes == nil || payload.Port == nil || payload.Datasets == nil {
		return validatedPollRequest{}, errors.New("poll request is missing a required field")
	}
	token := *payload.Token
	allocatedBytes := *payload.AllocatedBytes
	port := *payload.Port
	if len(token) == 0 || len(token) > maxPollTokenBytes || !utf8.ValidString(token) {
		return validatedPollRequest{}, errors.New("token is invalid")
	}
	if allocatedBytes < 0 {
		return validatedPollRequest{}, errors.New("allocated bytes is negative")
	}
	var metadataBytes *int64
	if len(payload.MetadataBytes) > 0 {
		if string(payload.MetadataBytes) == "null" {
			return validatedPollRequest{}, errors.New("metadata bytes is null")
		}
		var value int64
		if err := json.Unmarshal(payload.MetadataBytes, &value); err != nil {
			return validatedPollRequest{}, errors.New("metadata bytes is invalid")
		}
		if value < 0 {
			return validatedPollRequest{}, errors.New("metadata bytes is negative")
		}
		metadataBytes = &value
	}
	var indexHash *string
	if len(payload.IndexHash) > 0 {
		if string(payload.IndexHash) == "null" {
			return validatedPollRequest{}, errors.New("index hash is null")
		}
		var value string
		if err := json.Unmarshal(payload.IndexHash, &value); err != nil {
			return validatedPollRequest{}, errors.New("index hash is invalid")
		}
		if value != "" && !validIndexHash(value) {
			return validatedPollRequest{}, errors.New("index hash is invalid")
		}
		indexHash = &value
	}
	if port <= 0 || port > 65535 {
		return validatedPollRequest{}, errors.New("port is out of range")
	}
	datasets := *payload.Datasets
	report := make([]catalogue.ProviderDatasetReport, 0, len(datasets))
	var reportedWanted []int64
	seen := make(map[string]struct{}, len(datasets))
	for _, reported := range datasets {
		if reported.InfoHash == nil || reported.DownloadedBytes == nil || reported.Wanted == nil {
			return validatedPollRequest{}, errors.New("reported dataset is missing a required field")
		}
		infoHash := *reported.InfoHash
		downloadedBytes := *reported.DownloadedBytes
		wanted := *reported.Wanted
		if _, duplicate := seen[infoHash]; duplicate {
			return validatedPollRequest{}, errors.New("dataset is reported twice")
		}
		seen[infoHash] = struct{}{}
		dataset, active := snapshot.Dataset(infoHash)
		if !active {
			return validatedPollRequest{}, errors.New("reported dataset is unknown")
		}
		if downloadedBytes < 0 || downloadedBytes > dataset.SizeBytes {
			return validatedPollRequest{}, errors.New("reported progress is out of range")
		}
		report = append(report, catalogue.ProviderDatasetReport{
			DatasetID:       dataset.ID,
			DownloadedBytes: downloadedBytes,
			Wanted:          wanted,
		})
		if wanted {
			reportedWanted = append(reportedWanted, dataset.ID)
		}
	}
	return validatedPollRequest{
		Token:          token,
		AllocatedBytes: allocatedBytes,
		MetadataBytes:  metadataBytes,
		IndexHash:      indexHash,
		Port:           port,
		Report:         report,
		ReportedWanted: reportedWanted,
	}, nil
}

func assignmentDatasetsFromSnapshot(snapshot *published.Snapshot, failedInfoHashes ...map[string]struct{}) []assignmentDataset {
	var failed map[string]struct{}
	if len(failedInfoHashes) > 0 {
		failed = failedInfoHashes[0]
	}
	datasets := make([]assignmentDataset, len(snapshot.Datasets()))
	for index, dataset := range snapshot.Datasets() {
		_, unavailable := failed[dataset.InfoHash]
		datasets[index] = assignmentDataset{
			ID:            dataset.ID,
			SizeBytes:     dataset.SizeBytes,
			MetadataBytes: datasetMetadataBytes(dataset),
			Unavailable:   unavailable || !dataset.TorrentAvailable,
		}
	}
	return datasets
}

// requestAddress uses the transport peer address and ignores forwarding headers, because copy
// tests must connect directly to the provider rather than to a spoofable proxy claim.
func requestAddress(request *http.Request) (string, error) {
	host, _, err := net.SplitHostPort(request.RemoteAddr)
	if err != nil {
		return "", fmt.Errorf("parse remote address: %w", err)
	}
	address := net.ParseIP(host)
	if address == nil {
		return "", fmt.Errorf("invalid remote address %q", host)
	}
	return address.String(), nil
}

func validIndexHash(value string) bool {
	if len(value) != 64 {
		return false
	}
	for index := 0; index < len(value); index++ {
		character := value[index]
		if (character < '0' || character > '9') && (character < 'a' || character > 'f') {
			return false
		}
	}
	return true
}

func pollIntervalSeconds(interval time.Duration) int64 {
	seconds := int64(interval / time.Second)
	if interval%time.Second != 0 {
		seconds++
	}
	if seconds < 1 {
		return 1
	}
	return seconds
}
