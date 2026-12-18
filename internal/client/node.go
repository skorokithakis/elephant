package client

import (
	"context"
	"errors"
	"time"
)

// NodeOptions controls one server runtime, including test network toggles.
type NodeOptions struct {
	Poll                  PollOptions
	DisableDHT            bool
	DisableTrackers       bool
	DisablePortForwarding bool
	// VerifyInterval overrides the background piece check period; zero uses 30 days.
	VerifyInterval time.Duration
}

// Node owns the BitTorrent engine and poller for one configured server.
type Node struct {
	engine *torrentEngine
	poller *Poller
}

// NewNode starts the server's BitTorrent engine and prepares its poller.
func NewNode(server ServerConfig, storage *Storage, options NodeOptions) (*Node, error) {
	if storage == nil {
		return nil, errors.New("storage is required")
	}
	stateStore, err := newDatasetStoreWithStorage(storage, server.AllocatedBytes)
	if err != nil {
		return nil, err
	}
	engine, err := newTorrentEngine(server, storage, torrentEngineOptions{
		DisableDHT:            options.DisableDHT,
		DisableTrackers:       options.DisableTrackers,
		DisablePortForwarding: options.DisablePortForwarding,
		VerifyInterval:        options.VerifyInterval,
		stateStore:            stateStore,
	})
	if err != nil {
		return nil, err
	}
	pollOptions := options.Poll
	pollOptions.Port = engine.LocalPort()
	pollOptions.Report = engine.Report
	pollOptions.HandleResult = func(ctx context.Context, result PollResult) error {
		return engine.SyncWanted(ctx, result.Wanted)
	}
	pollOptions.store = stateStore
	pollOptions.evict = engine.EvictDatasets
	poller, err := NewPoller(server, storage, pollOptions)
	if err != nil {
		engine.Close()
		return nil, err
	}
	return &Node{engine: engine, poller: poller}, nil
}

// Run polls the server until ctx is cancelled while the engine downloads and seeds wanted datasets.
func (n *Node) Run(ctx context.Context) error {
	return n.poller.Run(ctx)
}

// Close stops polling and the BitTorrent engine.
func (n *Node) Close() error {
	n.poller.Close()
	return n.engine.Close()
}
