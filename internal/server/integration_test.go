package server_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/skorokithakis/elephant/internal/server"
)

func skipAssignmentRandom(limit int) int {
	if limit == 10 {
		return 1 // Skip the one-in-ten random pick.
	}
	return 0
}

func startDetachedServer(t *testing.T, options server.Options) (string, func()) {
	t.Helper()
	instance, err := server.New(options)
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	listener, err := net.Listen("tcp", options.HTTPListenAddress)
	if err != nil {
		instance.Close()
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	serveResult := make(chan error, 1)
	go func() {
		serveResult <- instance.Serve(ctx, listener)
	}()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-serveResult:
				if err != nil {
					t.Errorf("serve returned error after cancellation: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Error("server did not shut down after context cancellation")
			}
			if err := instance.Close(); err != nil {
				t.Errorf("close server: %v", err)
			}
		})
	}
	t.Cleanup(stop)
	return "http://" + listener.Addr().String(), stop
}

func TestServerHandlesConcurrentPolls(t *testing.T) {
	options, result, _ := newIngestedServer(t, 1, "a.txt", "b.txt")
	if len(result.Datasets) != 2 {
		t.Fatalf("datasets = %+v, want 2", result.Datasets)
	}
	allocation := result.Datasets[0].SizeBytes
	if result.Datasets[1].SizeBytes > allocation {
		allocation = result.Datasets[1].SizeBytes
	}
	baseURL := startServer(t, options)
	const providerCount = 8
	payloads := make([][]byte, providerCount)
	for index := range payloads {
		payloads[index] = pollPayload(t, pollTestRequest{
			Token:          fmt.Sprintf("provider-%d", index),
			AllocatedBytes: allocation,
			Port:           6881,
		})
	}
	type outcome struct {
		response pollTestResponse
		err      error
	}
	outcomes := make(chan outcome, providerCount)
	var waitGroup sync.WaitGroup
	for index := range payloads {
		waitGroup.Add(1)
		go func(body []byte) {
			defer waitGroup.Done()
			request, err := http.NewRequest(http.MethodPost, baseURL+"/poll", bytes.NewReader(body))
			if err != nil {
				outcomes <- outcome{err: err}
				return
			}
			request.Header.Set("Content-Type", "application/json")
			client := &http.Client{Timeout: 10 * time.Second}
			response, err := client.Do(request)
			if err != nil {
				outcomes <- outcome{err: err}
				return
			}
			defer response.Body.Close()
			responseBody, err := io.ReadAll(response.Body)
			if err != nil {
				outcomes <- outcome{err: err}
				return
			}
			if response.StatusCode != http.StatusOK {
				outcomes <- outcome{err: fmt.Errorf("status %d: %s", response.StatusCode, responseBody)}
				return
			}
			var parsed pollTestResponse
			if err := json.Unmarshal(responseBody, &parsed); err != nil {
				outcomes <- outcome{err: err}
				return
			}
			outcomes <- outcome{response: parsed}
		}(payloads[index])
	}
	waitGroup.Wait()
	close(outcomes)
	expectedHash := expectedPollIndexHash(result.Datasets)
	activeHashes := map[string]struct{}{
		result.Datasets[0].InfoHash: {},
		result.Datasets[1].InfoHash: {},
	}
	for outcome := range outcomes {
		if outcome.err != nil {
			t.Fatalf("concurrent poll: %v", outcome.err)
		}
		if len(outcome.response.Wanted) != 1 {
			t.Fatalf("wanted = %v, want one dataset", outcome.response.Wanted)
		}
		if _, active := activeHashes[outcome.response.Wanted[0]]; !active {
			t.Fatalf("wanted unknown dataset %q", outcome.response.Wanted[0])
		}
		if outcome.response.IndexHash != expectedHash {
			t.Fatalf("index hash = %q, want %q", outcome.response.IndexHash, expectedHash)
		}
	}
	db, err := sql.Open("sqlite", options.CataloguePath)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	defer db.Close()
	var storedProviders int
	if err := db.QueryRow(`SELECT COUNT(*) FROM providers`).Scan(&storedProviders); err != nil {
		t.Fatalf("count providers: %v", err)
	}
	if storedProviders != providerCount {
		t.Fatalf("provider count = %d, want %d", storedProviders, providerCount)
	}
}

func TestServerRestartPersistsProviderState(t *testing.T) {
	options, result, _ := newIngestedServer(t, 1, "a.txt", "b.txt")
	if len(result.Datasets) != 2 {
		t.Fatalf("datasets = %+v, want 2", result.Datasets)
	}
	options.RandomIntN = skipAssignmentRandom
	allocation := result.Datasets[0].SizeBytes
	if result.Datasets[1].SizeBytes > allocation {
		allocation = result.Datasets[1].SizeBytes
	}
	firstURL, stopFirst := startDetachedServer(t, options)
	_, firstResponse := postPoll(t, firstURL, pollTestRequest{
		Token:          "persistent-provider",
		AllocatedBytes: allocation,
		Port:           6881,
	})
	if len(firstResponse.Wanted) != 1 {
		t.Fatalf("first wanted = %v, want one dataset", firstResponse.Wanted)
	}
	stopFirst()

	secondURL, stopSecond := startDetachedServer(t, options)
	_, secondResponse := postPoll(t, secondURL, pollTestRequest{
		Token:          "persistent-provider",
		AllocatedBytes: allocation,
		Port:           6881,
	})
	if len(secondResponse.Wanted) != 1 || secondResponse.Wanted[0] != firstResponse.Wanted[0] {
		t.Fatalf("wanted after restart = %v, want %v", secondResponse.Wanted, firstResponse.Wanted)
	}
	if secondResponse.IndexHash != firstResponse.IndexHash {
		t.Fatalf("index hash after restart = %q, want %q", secondResponse.IndexHash, firstResponse.IndexHash)
	}
	stopSecond()

	db, err := sql.Open("sqlite", options.CataloguePath)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	defer db.Close()
	var providerCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM providers`).Scan(&providerCount); err != nil {
		t.Fatalf("count providers: %v", err)
	}
	if providerCount != 1 {
		t.Fatalf("provider count after restart = %d, want 1", providerCount)
	}
}

func TestPollIgnoresForwardedHeaders(t *testing.T) {
	options, _, _ := newIngestedServer(t, 10, "a.txt")
	baseURL := startServer(t, options)
	body := pollPayload(t, pollTestRequest{
		Token:          "forwarded-token",
		AllocatedBytes: 1 << 20,
		Port:           6881,
	})
	request, err := http.NewRequest(http.MethodPost, baseURL+"/poll", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("create poll request: %v", err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Forwarded-For", "198.51.100.7")
	request.Header.Set("Forwarded", "for=198.51.100.8")
	response, err := (&http.Client{Timeout: 5 * time.Second}).Do(request)
	if err != nil {
		t.Fatalf("poll: %v", err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("poll status = %d, want %d", response.StatusCode, http.StatusOK)
	}

	db, err := sql.Open("sqlite", options.CataloguePath)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	defer db.Close()
	var address string
	if err := db.QueryRow(`SELECT address FROM providers`).Scan(&address); err != nil {
		t.Fatalf("read provider address: %v", err)
	}
	if address != "127.0.0.1" {
		t.Fatalf("provider address = %q, want transport address 127.0.0.1", address)
	}
}
