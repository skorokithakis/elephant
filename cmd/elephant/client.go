package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/skorokithakis/elephant/internal/client"
)

func runClient(args []string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runClientContext(ctx, args)
}

func runClientContext(ctx context.Context, args []string) error {
	return runClientWithOptions(ctx, args, client.NodeOptions{})
}

func runClientWithOptions(ctx context.Context, args []string, nodeOptions client.NodeOptions) error {
	flags := flag.NewFlagSet("client", flag.ContinueOnError)
	configPath := flags.String("config", "", "provider configuration file")
	flags.Usage = func() {
		fmt.Fprintln(flags.Output(), "Usage: elephant client -config PATH")
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("client takes no positional arguments")
	}
	if *configPath == "" {
		return errors.New("configuration path is required")
	}
	config, err := client.LoadConfig(*configPath)
	if err != nil {
		return err
	}
	storages := make([]*client.Storage, 0, len(config.Servers))
	nodes := make([]*client.Node, 0, len(config.Servers))
	closeAll := func() error {
		var closeErrors []error
		for _, node := range nodes {
			closeErrors = append(closeErrors, node.Close())
		}
		for _, storage := range storages {
			closeErrors = append(closeErrors, storage.Close())
		}
		return errors.Join(closeErrors...)
	}
	for _, server := range config.Servers {
		storage, err := client.OpenStorage(server)
		if err != nil {
			return errors.Join(err, closeAll())
		}
		storages = append(storages, storage)
		node, err := client.NewNode(server, storage, nodeOptions)
		if err != nil {
			return errors.Join(err, closeAll())
		}
		nodes = append(nodes, node)
	}
	var waitGroup sync.WaitGroup
	for _, node := range nodes {
		waitGroup.Add(1)
		go func(node *client.Node) {
			defer waitGroup.Done()
			node.Run(ctx)
		}(node)
	}
	waitGroup.Wait()
	return closeAll()
}
