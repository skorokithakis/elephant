package server_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/skorokithakis/elephant/internal/server"
)

func TestServerBackgroundRefreshDiscoversNewDataset(t *testing.T) {
	options, first, sourceDir := newIngestedServer(t, 10, "a.txt")
	if len(first.Datasets) != 1 {
		t.Fatalf("first datasets = %+v, want 1", first.Datasets)
	}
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
	result := make(chan error, 1)
	go func() {
		result <- instance.Serve(ctx, listener)
	}()
	defer func() {
		cancel()
		select {
		case err := <-result:
			if err != nil {
				t.Errorf("serve returned error after cancellation: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("server did not shut down after context cancellation")
		}
		if err := instance.Close(); err != nil {
			t.Errorf("close server: %v", err)
		}
	}()

	writeSourceFile(t, sourceDir, "b.txt", "content of b.txt")
	second := runIngest(t, options, sourceDir, "coll", 10)
	if len(second.Datasets) != 1 {
		t.Fatalf("second datasets = %+v, want 1", second.Datasets)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		snapshot := instance.Published().Snapshot()
		if len(snapshot.Datasets()) == 2 {
			if _, found := snapshot.Dataset(second.Datasets[0].InfoHash); !found {
				t.Fatalf("new dataset %s missing from snapshot", second.Datasets[0].InfoHash)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("published datasets = %+v, want 2 after background refresh", snapshot.Datasets())
		}
		time.Sleep(20 * time.Millisecond)
	}
}
